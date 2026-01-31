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
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// AcceptorStatus represents the status of an Acceptor
type AcceptorStatus int

const (
	AcceptorUninitialized AcceptorStatus = iota
	AcceptorReady
	AcceptorRunning
	AcceptorStopping
)

// AcceptorOptions contains options for the Acceptor
type AcceptorOptions struct {
	IdleTimeoutSec int           // Close connections idle for this many seconds
	MaxConnections int           // Maximum concurrent connections (0 = unlimited)
	TLSConfig      *tls.Config   // TLS configuration (nil for plain TCP)
	ForceSSL       bool          // Require SSL/TLS
}

// DefaultAcceptorOptions returns default acceptor options
func DefaultAcceptorOptions() *AcceptorOptions {
	return &AcceptorOptions{
		IdleTimeoutSec: 0,  // No idle timeout
		MaxConnections: 0,  // Unlimited
	}
}

// ConnectionHandler handles incoming connections
type ConnectionHandler interface {
	// OnNewConnection is called when a new connection is accepted
	OnNewConnection(socket *Socket)
	
	// OnConnectionClosed is called when a connection is closed
	OnConnectionClosed(socket *Socket)
}

// Acceptor accepts connections and manages them
type Acceptor struct {
	mu              sync.RWMutex
	status          AcceptorStatus
	listener        net.Listener
	options         *AcceptorOptions
	
	socketMap       *SocketMap
	handler         ConnectionHandler
	
	stopChan        chan struct{}
	doneChan        chan struct{}
	
	// Statistics
	totalAccepted   uint64
	totalRejected   uint64
}

// NewAcceptor creates a new Acceptor
func NewAcceptor(handler ConnectionHandler, opts *AcceptorOptions) *Acceptor {
	if opts == nil {
		opts = DefaultAcceptorOptions()
	}
	return &Acceptor{
		status:    AcceptorUninitialized,
		options:   opts,
		socketMap: NewSocketMap(),
		handler:   handler,
		stopChan:  make(chan struct{}),
		doneChan:  make(chan struct{}),
	}
}

// StartAccept starts accepting connections on the given listener
func (a *Acceptor) StartAccept(listener net.Listener) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	
	if a.status != AcceptorUninitialized && a.status != AcceptorReady {
		return errors.New("acceptor already running")
	}
	
	a.listener = listener
	a.status = AcceptorRunning
	a.stopChan = make(chan struct{})
	a.doneChan = make(chan struct{})
	
	// Start accepting in a goroutine
	go a.acceptLoop()
	
	// Start idle connection cleaner if needed
	if a.options.IdleTimeoutSec > 0 {
		go a.idleConnectionCleaner()
	}
	
	return nil
}

// StartAcceptAddr starts accepting connections on the given address
func (a *Acceptor) StartAcceptAddr(address string) error {
	var listener net.Listener
	var err error
	
	if a.options.TLSConfig != nil {
		listener, err = tls.Listen("tcp", address, a.options.TLSConfig)
	} else {
		listener, err = net.Listen("tcp", address)
	}
	
	if err != nil {
		return err
	}
	
	return a.StartAccept(listener)
}

// StopAccept stops accepting new connections
func (a *Acceptor) StopAccept() {
	a.mu.Lock()
	if a.status != AcceptorRunning {
		a.mu.Unlock()
		return
	}
	a.status = AcceptorStopping
	close(a.stopChan)
	
	if a.listener != nil {
		a.listener.Close()
	}
	a.mu.Unlock()
}

// Join waits for all connections to be closed
func (a *Acceptor) Join() {
	<-a.doneChan
	
	// Wait for all connections to be cleaned up
	a.mu.Lock()
	a.status = AcceptorReady
	a.mu.Unlock()
}

// Status returns the current status
func (a *Acceptor) Status() AcceptorStatus {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.status
}

// ConnectionCount returns the number of active connections
func (a *Acceptor) ConnectionCount() int {
	return a.socketMap.Size()
}

// ListConnections returns all active connection IDs
func (a *Acceptor) ListConnections() []SocketId {
	sockets := a.socketMap.All()
	ids := make([]SocketId, len(sockets))
	for i, s := range sockets {
		ids[i] = s.ID()
	}
	return ids
}

// CloseConnection closes a specific connection
func (a *Acceptor) CloseConnection(id SocketId) {
	socket := a.socketMap.Remove(id)
	if socket != nil {
		socket.Close()
		if a.handler != nil {
			a.handler.OnConnectionClosed(socket)
		}
	}
}

// Statistics returns acceptor statistics
func (a *Acceptor) Statistics() (accepted, rejected uint64) {
	return atomic.LoadUint64(&a.totalAccepted), atomic.LoadUint64(&a.totalRejected)
}

func (a *Acceptor) acceptLoop() {
	defer close(a.doneChan)
	
	for {
		select {
		case <-a.stopChan:
			return
		default:
		}
		
		// Set accept timeout to allow checking stop channel
		if tcpListener, ok := a.listener.(*net.TCPListener); ok {
			tcpListener.SetDeadline(time.Now().Add(time.Second))
		}
		
		conn, err := a.listener.Accept()
		if err != nil {
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				continue
			}
			
			select {
			case <-a.stopChan:
				return
			default:
				// Log error and continue
				continue
			}
		}
		
		// Check max connections
		if a.options.MaxConnections > 0 && a.socketMap.Size() >= a.options.MaxConnections {
			atomic.AddUint64(&a.totalRejected, 1)
			conn.Close()
			continue
		}
		
		// Force SSL check
		if a.options.ForceSSL {
			if _, ok := conn.(*tls.Conn); !ok {
				atomic.AddUint64(&a.totalRejected, 1)
				conn.Close()
				continue
			}
		}
		
		atomic.AddUint64(&a.totalAccepted, 1)
		
		// Create socket and add to map
		socket := NewSocket(nil)
		socket.SetConnection(conn)
		socket.SetOnRecycle(func(s *Socket) {
			a.socketMap.Remove(s.ID())
			if a.handler != nil {
				a.handler.OnConnectionClosed(s)
			}
		})
		
		a.socketMap.Add(socket)
		
		// Notify handler
		if a.handler != nil {
			go a.handler.OnNewConnection(socket)
		}
	}
}

func (a *Acceptor) idleConnectionCleaner() {
	ticker := time.NewTicker(time.Second * 10)
	defer ticker.Stop()
	
	idleTimeout := time.Duration(a.options.IdleTimeoutSec) * time.Second
	
	for {
		select {
		case <-a.stopChan:
			return
		case <-ticker.C:
			sockets := a.socketMap.All()
			for _, socket := range sockets {
				if socket.IdleDuration() > idleTimeout {
					a.CloseConnection(socket.ID())
				}
			}
		}
	}
}

// HealthChecker performs health checks on servers
type HealthChecker struct {
	mu            sync.Mutex
	healthyAddrs  map[string]time.Time
	checkInterval time.Duration
	checkTimeout  time.Duration
	checkPath     string
	stopChan      chan struct{}
}

// HealthCheckOption contains health check options
type HealthCheckOption struct {
	HealthCheckPath      string
	HealthCheckTimeoutMs int32
}

// NewHealthChecker creates a new health checker
func NewHealthChecker(checkInterval time.Duration, opts *HealthCheckOption) *HealthChecker {
	hc := &HealthChecker{
		healthyAddrs:  make(map[string]time.Time),
		checkInterval: checkInterval,
		checkTimeout:  time.Millisecond * 500,
		stopChan:      make(chan struct{}),
	}
	
	if opts != nil {
		if opts.HealthCheckPath != "" {
			hc.checkPath = opts.HealthCheckPath
		}
		if opts.HealthCheckTimeoutMs > 0 {
			hc.checkTimeout = time.Duration(opts.HealthCheckTimeoutMs) * time.Millisecond
		}
	}
	
	return hc
}

// Start starts the health checker for the given addresses
func (hc *HealthChecker) Start(addresses []string) {
	go hc.checkLoop(addresses)
}

// Stop stops the health checker
func (hc *HealthChecker) Stop() {
	close(hc.stopChan)
}

// IsHealthy returns whether an address is healthy
func (hc *HealthChecker) IsHealthy(address string) bool {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	
	_, ok := hc.healthyAddrs[address]
	return ok
}

// GetHealthyAddresses returns all healthy addresses
func (hc *HealthChecker) GetHealthyAddresses() []string {
	hc.mu.Lock()
	defer hc.mu.Unlock()
	
	result := make([]string, 0, len(hc.healthyAddrs))
	for addr := range hc.healthyAddrs {
		result = append(result, addr)
	}
	return result
}

func (hc *HealthChecker) checkLoop(addresses []string) {
	ticker := time.NewTicker(hc.checkInterval)
	defer ticker.Stop()
	
	// Initial check
	hc.checkAll(addresses)
	
	for {
		select {
		case <-hc.stopChan:
			return
		case <-ticker.C:
			hc.checkAll(addresses)
		}
	}
}

func (hc *HealthChecker) checkAll(addresses []string) {
	var wg sync.WaitGroup
	results := make(chan struct {
		addr    string
		healthy bool
	}, len(addresses))
	
	for _, addr := range addresses {
		wg.Add(1)
		go func(address string) {
			defer wg.Done()
			healthy := hc.checkOne(address)
			results <- struct {
				addr    string
				healthy bool
			}{address, healthy}
		}(addr)
	}
	
	go func() {
		wg.Wait()
		close(results)
	}()
	
	hc.mu.Lock()
	defer hc.mu.Unlock()
	
	for result := range results {
		if result.healthy {
			hc.healthyAddrs[result.addr] = time.Now()
		} else {
			delete(hc.healthyAddrs, result.addr)
		}
	}
}

func (hc *HealthChecker) checkOne(address string) bool {
	conn, err := net.DialTimeout("tcp", address, hc.checkTimeout)
	if err != nil {
		return false
	}
	defer conn.Close()
	
	// If there's a health check path, we would send HTTP request
	// For now, just check TCP connectivity
	return true
}
