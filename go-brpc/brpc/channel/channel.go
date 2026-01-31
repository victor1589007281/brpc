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

// Package channel provides the RPC client channel implementation
package channel

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/brpc/go-brpc/brpc/controller"
	"github.com/apache/brpc/go-brpc/brpc/errno"
	"github.com/apache/brpc/go-brpc/brpc/loadbalancer"
	"github.com/apache/brpc/go-brpc/brpc/naming"
	"github.com/apache/brpc/go-brpc/brpc/options"
	"github.com/apache/brpc/go-brpc/brpc/protocol"
)

// ChannelBase is the interface for all channel types
type ChannelBase interface {
	// CallMethod calls a method on the remote server
	CallMethod(ctx context.Context, cntl *controller.Controller, method string, request, response interface{}) error
	// CheckHealth checks the health of the channel
	CheckHealth() error
}

// Channel represents a communication line to one or more servers
type Channel struct {
	mu sync.RWMutex

	// Options
	opts *options.ChannelOptions

	// Single server mode
	singleServer bool
	serverAddr   string
	serverID     int64

	// Multi-server mode
	lb            loadbalancer.LoadBalancer
	namingService naming.NamingService

	// Protocol
	proto protocol.Protocol

	// Connection pool
	connPool *ConnectionPool

	// State
	initialized bool

	// Correlation ID counter
	correlationID uint64

	// Circuit breaker (optional)
	circuitBreaker *CircuitBreaker
}

// New creates a new Channel
func New() *Channel {
	return &Channel{
		opts: options.NewChannelOptions(),
	}
}

// Init initializes the channel with a single server
func (c *Channel) Init(serverAddr string, opts *options.ChannelOptions) error {
	return c.InitWithLB(serverAddr, "", opts)
}

// InitWithLB initializes the channel with load balancer
func (c *Channel) InitWithLB(namingServiceURL string, lbName string, opts *options.ChannelOptions) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.initialized {
		return errors.New("channel already initialized")
	}

	if opts != nil {
		c.opts = opts
	}

	// Parse naming service URL
	nsType, serviceName, err := naming.ParseURL(namingServiceURL)
	if err != nil {
		// Try as direct address
		c.singleServer = true
		c.serverAddr = namingServiceURL
	} else {
		// Create naming service
		c.namingService, err = naming.Create(nsType)
		if err != nil {
			return fmt.Errorf("failed to create naming service: %w", err)
		}

		// Get servers from naming service
		servers, err := c.namingService.GetServers(serviceName)
		if err != nil {
			if !c.opts.SucceedWithoutServer {
				return fmt.Errorf("failed to get servers: %w", err)
			}
		}

		// Create load balancer if multiple servers
		if len(servers) > 0 || lbName != "" {
			lbType := options.ParseLoadBalancerType(lbName)
			c.lb, err = loadbalancer.Create(lbType)
			if err != nil {
				return fmt.Errorf("failed to create load balancer: %w", err)
			}

			// Add servers to load balancer
			for _, server := range servers {
				c.lb.AddServer(server)
			}

			c.singleServer = false
		} else if len(servers) == 1 {
			c.singleServer = true
			c.serverAddr = servers[0].Address
		}
	}

	// Create protocol
	c.proto = c.createProtocol(c.opts.Protocol)

	// Create connection pool
	c.connPool = NewConnectionPool(c.opts)

	// Create circuit breaker if enabled
	if c.opts.EnableCircuitBreaker {
		c.circuitBreaker = NewCircuitBreaker()
	}

	c.initialized = true
	return nil
}

// CallMethod calls a method on the remote server
func (c *Channel) CallMethod(ctx context.Context, serviceName, methodName string, cntl *controller.Controller, request, response interface{}) error {
	c.mu.RLock()
	if !c.initialized {
		c.mu.RUnlock()
		return errors.New("channel not initialized")
	}
	c.mu.RUnlock()

	// Apply controller settings
	c.applyControllerDefaults(cntl)

	// Start timing
	beginTime := time.Now().UnixMicro()
	cntl.OnRPCBegin(beginTime)

	// Set deadline
	var cancel context.CancelFunc
	if cntl.TimeoutMs() > 0 {
		ctx, cancel = context.WithTimeout(ctx, time.Duration(cntl.TimeoutMs())*time.Millisecond)
		defer cancel()
	}
	cntl.SetContext(ctx)

	// Serialize request
	requestBytes, err := c.proto.SerializeRequest(cntl, request)
	if err != nil {
		cntl.SetFailed(errno.EREQUEST, "failed to serialize request: %v", err)
		return errno.New(errno.EREQUEST, err.Error())
	}

	// Get correlation ID
	correlationID := atomic.AddUint64(&c.correlationID, 1)

	// Try with retries
	maxRetry := c.opts.MaxRetry
	if cntl.MaxRetry() >= 0 {
		maxRetry = cntl.MaxRetry()
	}

	var lastErr error
	for retry := 0; retry <= maxRetry; retry++ {
		if retry > 0 {
			cntl.IncrementRetry()
		}

		// Check context
		select {
		case <-ctx.Done():
			cntl.SetFailed(errno.ERPCTIMEDOUT, "context canceled: %v", ctx.Err())
			return errno.New(errno.ERPCTIMEDOUT, ctx.Err().Error())
		default:
		}

		// Select server
		serverAddr, err := c.selectServer(cntl)
		if err != nil {
			lastErr = err
			continue
		}

		// Check circuit breaker
		if c.circuitBreaker != nil && !c.circuitBreaker.Allow(serverAddr) {
			lastErr = errno.Newf(errno.ECIRCUITBREAKER, "circuit breaker open for %s", serverAddr)
			continue
		}

		// Get connection
		conn, err := c.connPool.Get(ctx, serverAddr, c.opts)
		if err != nil {
			lastErr = errno.Newf(errno.EFAILEDSOCKET, "failed to connect: %v", err)
			c.reportFailure(serverAddr)
			continue
		}

		// Pack request
		packet, err := c.proto.PackRequest(cntl, correlationID, serviceName, methodName, requestBytes)
		if err != nil {
			c.connPool.Put(conn, false)
			cntl.SetFailed(errno.EREQUEST, "failed to pack request: %v", err)
			return errno.New(errno.EREQUEST, err.Error())
		}

		// Send request
		if cntl.TimeoutMs() > 0 {
			conn.SetDeadline(time.Now().Add(time.Duration(cntl.TimeoutMs()) * time.Millisecond))
		}

		_, err = conn.Write(packet)
		if err != nil {
			c.connPool.Put(conn, false)
			lastErr = errno.Newf(errno.EFAILEDSOCKET, "failed to send: %v", err)
			c.reportFailure(serverAddr)
			continue
		}

		// Read response
		respBuf := make([]byte, 64*1024) // 64KB initial buffer
		n, err := conn.Read(respBuf)
		if err != nil {
			c.connPool.Put(conn, false)
			lastErr = errno.Newf(errno.EFAILEDSOCKET, "failed to read response: %v", err)
			c.reportFailure(serverAddr)
			continue
		}

		// Return connection to pool
		c.connPool.Put(conn, true)

		// Parse response
		err = c.proto.ParseResponse(respBuf[:n], cntl, response)
		if err != nil {
			if errno.IsRetryable(cntl.ErrorCode()) && retry < maxRetry {
				lastErr = err
				c.reportFailure(serverAddr)
				continue
			}
			cntl.OnRPCEnd(time.Now().UnixMicro())
			return err
		}

		// Success
		c.reportSuccess(serverAddr)
		cntl.OnRPCEnd(time.Now().UnixMicro())
		return nil
	}

	// All retries failed
	if lastErr != nil {
		cntl.SetFailedError(lastErr)
	}
	cntl.OnRPCEnd(time.Now().UnixMicro())
	return lastErr
}

// CallMethodAsync calls a method asynchronously
func (c *Channel) CallMethodAsync(ctx context.Context, serviceName, methodName string, cntl *controller.Controller, request, response interface{}, done func()) {
	go func() {
		c.CallMethod(ctx, serviceName, methodName, cntl, request, response)
		if done != nil {
			done()
		}
	}()
}

// Options returns the channel options
func (c *Channel) Options() *options.ChannelOptions {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.opts
}

// Weight returns the total weight of servers
func (c *Channel) Weight() int {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.lb != nil {
		return c.lb.Weight()
	}
	return 1
}

// CheckHealth checks the health of the channel
func (c *Channel) CheckHealth() error {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if !c.initialized {
		return errors.New("channel not initialized")
	}

	if c.singleServer {
		conn, err := net.DialTimeout("tcp", c.serverAddr, time.Duration(c.opts.ConnectTimeoutMs)*time.Millisecond)
		if err != nil {
			return err
		}
		conn.Close()
		return nil
	}

	// Check at least one server is available
	if c.lb != nil && c.lb.Weight() == 0 {
		return errors.New("no available servers")
	}

	return nil
}

// Close closes the channel
func (c *Channel) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.initialized {
		return nil
	}

	if c.connPool != nil {
		c.connPool.Close()
	}

	if c.namingService != nil {
		c.namingService.Destroy()
	}

	c.initialized = false
	return nil
}

// Private methods

func (c *Channel) createProtocol(protoType options.ProtocolType) protocol.Protocol {
	switch protoType {
	case options.ProtocolHTTP:
		return protocol.NewHTTPProtocol()
	case options.ProtocolHTTP2:
		return protocol.NewHTTP2Protocol()
	default:
		return protocol.NewBaiduStdProtocol()
	}
}

func (c *Channel) applyControllerDefaults(cntl *controller.Controller) {
	if cntl.TimeoutMs() < 0 {
		cntl.SetTimeoutMs(c.opts.TimeoutMs)
	}
	if cntl.BackupRequestMs() < 0 {
		cntl.SetBackupRequestMs(c.opts.BackupRequestMs)
	}
	if cntl.MaxRetry() < 0 {
		cntl.SetMaxRetry(c.opts.MaxRetry)
	}
	if cntl.ConnectionType() == options.ConnectionTypeUnknown {
		cntl.SetConnectionType(c.opts.ConnectionType)
	}
	if c.opts.EnableCircuitBreaker {
		cntl.EnableCircuitBreaker()
	}
}

func (c *Channel) selectServer(cntl *controller.Controller) (string, error) {
	if c.singleServer {
		return c.serverAddr, nil
	}

	if c.lb == nil {
		return "", errno.New(errno.ENOLOADBALANCER, "no load balancer configured")
	}

	server, err := c.lb.SelectServer(cntl)
	if err != nil {
		return "", errno.Newf(errno.ELOADBALANCER, "failed to select server: %v", err)
	}

	cntl.SetRemoteAddr(&net.TCPAddr{IP: net.ParseIP(server.Host()), Port: server.Port()})
	return server.Address, nil
}

func (c *Channel) reportSuccess(addr string) {
	if c.lb != nil {
		c.lb.Feedback(addr, true)
	}
	if c.circuitBreaker != nil {
		c.circuitBreaker.RecordSuccess(addr)
	}
}

func (c *Channel) reportFailure(addr string) {
	if c.lb != nil {
		c.lb.Feedback(addr, false)
	}
	if c.circuitBreaker != nil {
		c.circuitBreaker.RecordFailure(addr)
	}
}

// ConnectionPool manages connections to servers
type ConnectionPool struct {
	mu    sync.RWMutex
	pools map[string]*serverPool
	opts  *options.ChannelOptions
}

type serverPool struct {
	mu       sync.Mutex
	conns    []net.Conn
	maxConns int
}

// NewConnectionPool creates a new ConnectionPool
func NewConnectionPool(opts *options.ChannelOptions) *ConnectionPool {
	return &ConnectionPool{
		pools: make(map[string]*serverPool),
		opts:  opts,
	}
}

// Get gets a connection from the pool
func (p *ConnectionPool) Get(ctx context.Context, addr string, opts *options.ChannelOptions) (net.Conn, error) {
	// For short connections, always create new
	if opts.ConnectionType == options.ConnectionTypeShort {
		return p.dial(ctx, addr, opts)
	}

	// Try to get from pool
	p.mu.RLock()
	pool, exists := p.pools[addr]
	p.mu.RUnlock()

	if exists {
		pool.mu.Lock()
		if len(pool.conns) > 0 {
			conn := pool.conns[len(pool.conns)-1]
			pool.conns = pool.conns[:len(pool.conns)-1]
			pool.mu.Unlock()
			return conn, nil
		}
		pool.mu.Unlock()
	}

	// Create new connection
	return p.dial(ctx, addr, opts)
}

// Put returns a connection to the pool
func (p *ConnectionPool) Put(conn net.Conn, reusable bool) {
	if !reusable {
		conn.Close()
		return
	}

	addr := conn.RemoteAddr().String()

	p.mu.Lock()
	pool, exists := p.pools[addr]
	if !exists {
		maxConns := 10
		if p.opts.ConnectionType == options.ConnectionTypeSingle {
			maxConns = 1
		}
		pool = &serverPool{maxConns: maxConns}
		p.pools[addr] = pool
	}
	p.mu.Unlock()

	pool.mu.Lock()
	defer pool.mu.Unlock()

	if len(pool.conns) < pool.maxConns {
		pool.conns = append(pool.conns, conn)
	} else {
		conn.Close()
	}
}

// Close closes all connections
func (p *ConnectionPool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, pool := range p.pools {
		pool.mu.Lock()
		for _, conn := range pool.conns {
			conn.Close()
		}
		pool.conns = nil
		pool.mu.Unlock()
	}
	p.pools = make(map[string]*serverPool)
}

func (p *ConnectionPool) dial(ctx context.Context, addr string, opts *options.ChannelOptions) (net.Conn, error) {
	dialer := net.Dialer{
		Timeout: time.Duration(opts.ConnectTimeoutMs) * time.Millisecond,
	}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// CircuitBreaker implements circuit breaker pattern
type CircuitBreaker struct {
	mu      sync.RWMutex
	states  map[string]*circuitState
	config  CircuitBreakerConfig
}

type circuitState struct {
	failures    int
	successes   int
	state       int // 0: closed, 1: open, 2: half-open
	lastFailure time.Time
}

// CircuitBreakerConfig contains circuit breaker configuration
type CircuitBreakerConfig struct {
	FailureThreshold int
	SuccessThreshold int
	Timeout          time.Duration
}

// NewCircuitBreaker creates a new CircuitBreaker
func NewCircuitBreaker() *CircuitBreaker {
	return &CircuitBreaker{
		states: make(map[string]*circuitState),
		config: CircuitBreakerConfig{
			FailureThreshold: 5,
			SuccessThreshold: 3,
			Timeout:          30 * time.Second,
		},
	}
}

// Allow checks if request is allowed
func (cb *CircuitBreaker) Allow(addr string) bool {
	cb.mu.RLock()
	state, exists := cb.states[addr]
	cb.mu.RUnlock()

	if !exists {
		return true
	}

	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch state.state {
	case 0: // closed
		return true
	case 1: // open
		if time.Since(state.lastFailure) > cb.config.Timeout {
			state.state = 2 // half-open
			return true
		}
		return false
	case 2: // half-open
		return true
	}
	return true
}

// RecordSuccess records a successful request
func (cb *CircuitBreaker) RecordSuccess(addr string) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	state, exists := cb.states[addr]
	if !exists {
		return
	}

	state.successes++
	state.failures = 0

	if state.state == 2 && state.successes >= cb.config.SuccessThreshold {
		state.state = 0 // closed
		state.successes = 0
	}
}

// RecordFailure records a failed request
func (cb *CircuitBreaker) RecordFailure(addr string) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	state, exists := cb.states[addr]
	if !exists {
		state = &circuitState{}
		cb.states[addr] = state
	}

	state.failures++
	state.successes = 0
	state.lastFailure = time.Now()

	if state.failures >= cb.config.FailureThreshold {
		state.state = 1 // open
	}
}
