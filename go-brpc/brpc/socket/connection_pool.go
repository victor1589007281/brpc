// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package socket

import (
	"container/list"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// ConnectionPoolOptions contains options for the connection pool
type ConnectionPoolOptions struct {
	MaxConns          int           // Maximum connections per host
	MaxIdleConns      int           // Maximum idle connections per host
	MaxIdleTime       time.Duration // Maximum idle time before connection is closed
	ConnectTimeout    time.Duration // Connection timeout
	HealthCheckPeriod time.Duration // Health check interval
}

// DefaultConnectionPoolOptions returns default pool options
func DefaultConnectionPoolOptions() *ConnectionPoolOptions {
	return &ConnectionPoolOptions{
		MaxConns:          100,
		MaxIdleConns:      10,
		MaxIdleTime:       time.Minute * 5,
		ConnectTimeout:    time.Second * 3,
		HealthCheckPeriod: time.Second * 30,
	}
}

// ConnectionPool manages a pool of connections to multiple hosts
type ConnectionPool struct {
	mu            sync.RWMutex
	pools         map[string]*hostPool
	options       *ConnectionPoolOptions
	closed        bool
	closeChan     chan struct{}
	
	// Statistics
	totalCreated  uint64
	totalReused   uint64
	totalFailed   uint64
}

// hostPool manages connections to a single host
type hostPool struct {
	mu            sync.Mutex
	address       string
	conns         *list.List  // list of *pooledConnection
	numActive     int32
	options       *ConnectionPoolOptions
	socketOptions *SocketOptions
}

// pooledConnection wraps a Socket with pool metadata
type pooledConnection struct {
	socket    *Socket
	createdAt time.Time
	lastUsed  time.Time
	inUse     bool
}

// NewConnectionPool creates a new connection pool
func NewConnectionPool(opts *ConnectionPoolOptions) *ConnectionPool {
	if opts == nil {
		opts = DefaultConnectionPoolOptions()
	}
	
	pool := &ConnectionPool{
		pools:     make(map[string]*hostPool),
		options:   opts,
		closeChan: make(chan struct{}),
	}
	
	// Start background health checker
	go pool.healthChecker()
	
	return pool
}

// Get retrieves or creates a connection to the specified address
func (p *ConnectionPool) Get(address string) (*Socket, error) {
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		return nil, errors.New("pool is closed")
	}
	
	hp, ok := p.pools[address]
	p.mu.RUnlock()
	
	if !ok {
		p.mu.Lock()
		hp, ok = p.pools[address]
		if !ok {
			hp = &hostPool{
				address: address,
				conns:   list.New(),
				options: p.options,
				socketOptions: &SocketOptions{
					RemoteAddr:       address,
					ConnectTimeoutMs: int32(p.options.ConnectTimeout.Milliseconds()),
				},
			}
			p.pools[address] = hp
		}
		p.mu.Unlock()
	}
	
	return hp.get(p)
}

// Put returns a connection to the pool
func (p *ConnectionPool) Put(socket *Socket) {
	if socket == nil {
		return
	}
	
	addr := socket.RemoteAddr()
	if addr == nil {
		socket.Close()
		return
	}
	
	p.mu.RLock()
	if p.closed {
		p.mu.RUnlock()
		socket.Close()
		return
	}
	
	hp, ok := p.pools[addr.String()]
	p.mu.RUnlock()
	
	if !ok || socket.IsFailed() {
		socket.Close()
		return
	}
	
	hp.put(socket)
}

// Remove removes and closes a connection
func (p *ConnectionPool) Remove(socket *Socket) {
	if socket == nil {
		return
	}
	
	addr := socket.RemoteAddr()
	if addr == nil {
		socket.Close()
		return
	}
	
	p.mu.RLock()
	hp, ok := p.pools[addr.String()]
	p.mu.RUnlock()
	
	if ok {
		hp.remove(socket)
	}
	socket.Close()
}

// Close closes the pool and all connections
func (p *ConnectionPool) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.closeChan)
	
	for _, hp := range p.pools {
		hp.closeAll()
	}
	p.pools = make(map[string]*hostPool)
	p.mu.Unlock()
}

// Stats returns pool statistics
func (p *ConnectionPool) Stats() (created, reused, failed uint64) {
	return atomic.LoadUint64(&p.totalCreated),
		atomic.LoadUint64(&p.totalReused),
		atomic.LoadUint64(&p.totalFailed)
}

// NumActive returns the number of active connections across all hosts
func (p *ConnectionPool) NumActive() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	
	var total int
	for _, hp := range p.pools {
		total += int(atomic.LoadInt32(&hp.numActive))
	}
	return total
}

// NumIdle returns the number of idle connections across all hosts
func (p *ConnectionPool) NumIdle() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	
	var total int
	for _, hp := range p.pools {
		hp.mu.Lock()
		total += hp.conns.Len()
		hp.mu.Unlock()
	}
	return total
}

func (p *ConnectionPool) healthChecker() {
	ticker := time.NewTicker(p.options.HealthCheckPeriod)
	defer ticker.Stop()
	
	for {
		select {
		case <-p.closeChan:
			return
		case <-ticker.C:
			p.cleanupIdleConnections()
		}
	}
}

func (p *ConnectionPool) cleanupIdleConnections() {
	p.mu.RLock()
	pools := make([]*hostPool, 0, len(p.pools))
	for _, hp := range p.pools {
		pools = append(pools, hp)
	}
	p.mu.RUnlock()
	
	for _, hp := range pools {
		hp.cleanup(p.options.MaxIdleTime)
	}
}

// hostPool methods

func (hp *hostPool) get(pool *ConnectionPool) (*Socket, error) {
	hp.mu.Lock()
	
	// Try to get an idle connection
	for hp.conns.Len() > 0 {
		elem := hp.conns.Front()
		hp.conns.Remove(elem)
		
		pc := elem.Value.(*pooledConnection)
		if time.Since(pc.lastUsed) > hp.options.MaxIdleTime {
			pc.socket.Close()
			continue
		}
		
		pc.inUse = true
		atomic.AddInt32(&hp.numActive, 1)
		hp.mu.Unlock()
		
		atomic.AddUint64(&pool.totalReused, 1)
		return pc.socket, nil
	}
	
	// Check if we can create a new connection
	if int(atomic.LoadInt32(&hp.numActive)) >= hp.options.MaxConns {
		hp.mu.Unlock()
		return nil, errors.New("max connections reached")
	}
	
	atomic.AddInt32(&hp.numActive, 1)
	hp.mu.Unlock()
	
	// Create new connection
	socket := NewSocket(hp.socketOptions)
	err := socket.Connect(hp.address)
	if err != nil {
		atomic.AddInt32(&hp.numActive, -1)
		atomic.AddUint64(&pool.totalFailed, 1)
		return nil, err
	}
	
	atomic.AddUint64(&pool.totalCreated, 1)
	return socket, nil
}

func (hp *hostPool) put(socket *Socket) {
	hp.mu.Lock()
	defer hp.mu.Unlock()
	
	atomic.AddInt32(&hp.numActive, -1)
	
	// Don't keep more than MaxIdleConns
	if hp.conns.Len() >= hp.options.MaxIdleConns {
		socket.Close()
		return
	}
	
	pc := &pooledConnection{
		socket:    socket,
		createdAt: socket.CreatedAt(),
		lastUsed:  time.Now(),
		inUse:     false,
	}
	hp.conns.PushBack(pc)
}

func (hp *hostPool) remove(socket *Socket) {
	hp.mu.Lock()
	defer hp.mu.Unlock()
	
	for elem := hp.conns.Front(); elem != nil; elem = elem.Next() {
		pc := elem.Value.(*pooledConnection)
		if pc.socket.ID() == socket.ID() {
			hp.conns.Remove(elem)
			return
		}
	}
	
	// If not in idle list, it might be in use
	atomic.AddInt32(&hp.numActive, -1)
}

func (hp *hostPool) cleanup(maxIdleTime time.Duration) {
	hp.mu.Lock()
	defer hp.mu.Unlock()
	
	now := time.Now()
	var next *list.Element
	for elem := hp.conns.Front(); elem != nil; elem = next {
		next = elem.Next()
		pc := elem.Value.(*pooledConnection)
		
		if now.Sub(pc.lastUsed) > maxIdleTime {
			hp.conns.Remove(elem)
			pc.socket.Close()
		}
	}
}

func (hp *hostPool) closeAll() {
	hp.mu.Lock()
	defer hp.mu.Unlock()
	
	for elem := hp.conns.Front(); elem != nil; elem = elem.Next() {
		pc := elem.Value.(*pooledConnection)
		pc.socket.Close()
	}
	hp.conns.Init()
}

// SingleConnectionManager manages single (persistent) connections
type SingleConnectionManager struct {
	mu      sync.Mutex
	socket  *Socket
	address string
	options *SocketOptions
}

// NewSingleConnectionManager creates a new single connection manager
func NewSingleConnectionManager(address string, opts *SocketOptions) *SingleConnectionManager {
	if opts == nil {
		opts = DefaultSocketOptions()
	}
	return &SingleConnectionManager{
		address: address,
		options: opts,
	}
}

// Get returns the single connection, creating if necessary
func (m *SingleConnectionManager) Get() (*Socket, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.socket != nil && !m.socket.IsFailed() {
		return m.socket, nil
	}
	
	if m.socket != nil {
		m.socket.Close()
	}
	
	socket := NewSocket(m.options)
	if err := socket.Connect(m.address); err != nil {
		return nil, err
	}
	
	m.socket = socket
	return socket, nil
}

// Close closes the connection
func (m *SingleConnectionManager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if m.socket != nil {
		err := m.socket.Close()
		m.socket = nil
		return err
	}
	return nil
}

// ShortConnectionManager creates new connections for each request
type ShortConnectionManager struct {
	address string
	options *SocketOptions
}

// NewShortConnectionManager creates a new short connection manager
func NewShortConnectionManager(address string, opts *SocketOptions) *ShortConnectionManager {
	if opts == nil {
		opts = DefaultSocketOptions()
	}
	return &ShortConnectionManager{
		address: address,
		options: opts,
	}
}

// Get creates a new connection
func (m *ShortConnectionManager) Get() (*Socket, error) {
	socket := NewSocket(m.options)
	if err := socket.Connect(m.address); err != nil {
		return nil, err
	}
	return socket, nil
}

// Release closes the connection immediately
func (m *ShortConnectionManager) Release(socket *Socket) {
	if socket != nil {
		socket.Close()
	}
}
