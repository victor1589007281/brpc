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

// Package server provides the RPC server implementation
package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/apache/brpc/go-brpc/brpc/controller"
	"github.com/apache/brpc/go-brpc/brpc/errno"
	"github.com/apache/brpc/go-brpc/brpc/options"
	"github.com/apache/brpc/go-brpc/brpc/protocol"
)

// Status represents server status
type Status int

const (
	StatusUninitialized Status = iota
	StatusReady
	StatusRunning
	StatusStopping
)

// String returns the string representation of status
func (s Status) String() string {
	switch s {
	case StatusUninitialized:
		return "UNINITIALIZED"
	case StatusReady:
		return "READY"
	case StatusRunning:
		return "RUNNING"
	case StatusStopping:
		return "STOPPING"
	default:
		return "UNKNOWN"
	}
}

// Server dispatches requests from clients to registered services
type Server struct {
	mu sync.RWMutex

	status Status

	// Listener
	listener    net.Listener
	internalLis net.Listener

	// Options
	opts *options.ServerOptions

	// Services
	services     map[string]Service
	firstService Service

	// Concurrency control
	concurrency      int32
	maxConcurrency   int32
	concurrencyLimit *ConcurrencyLimiter

	// Statistics
	connectionCount int64
	requestCount    int64
	errorCount      int64

	// Protocols
	protocols map[options.ProtocolType]protocol.Protocol

	// TLS config
	tlsConfig *tls.Config

	// Context for graceful shutdown
	ctx        context.Context
	cancelFunc context.CancelFunc

	// Version
	version string

	// Start time
	lastStartTime time.Time

	// Workers
	workerPool *WorkerPool

	// Builtin services
	builtinServices map[string]Service

	// Shutdown channel
	shutdownCh chan struct{}
	doneCh     chan struct{}
}

// Service is the interface for RPC services
type Service interface {
	// ServiceName returns the service name
	ServiceName() string
	// MethodNames returns all method names
	MethodNames() []string
	// CallMethod calls the specified method
	CallMethod(ctx context.Context, methodName string, cntl *controller.Controller, request, response interface{}) error
}

// New creates a new Server
func New() *Server {
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		status:          StatusUninitialized,
		opts:            options.NewServerOptions(),
		services:        make(map[string]Service),
		protocols:       make(map[options.ProtocolType]protocol.Protocol),
		builtinServices: make(map[string]Service),
		ctx:             ctx,
		cancelFunc:      cancel,
		shutdownCh:      make(chan struct{}),
		doneCh:          make(chan struct{}),
	}

	// Register default protocols
	s.registerDefaultProtocols()

	return s
}

// Start starts the server
func (s *Server) Start(opts *options.ServerOptions) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.status == StatusRunning {
		return errors.New("server is already running")
	}

	if opts != nil {
		s.opts = opts
	}

	// Validate options
	if err := s.validateOptions(); err != nil {
		return err
	}

	// Initialize worker pool
	numWorkers := s.opts.NumThreads
	if numWorkers <= 0 {
		numWorkers = runtime.NumCPU()
	}
	s.workerPool = NewWorkerPool(numWorkers)

	// Create listener
	addr := fmt.Sprintf("%s:%d", s.opts.Address, s.opts.Port)
	var err error
	if s.opts.SSLOptions != nil {
		s.tlsConfig, err = s.createTLSConfig()
		if err != nil {
			return fmt.Errorf("failed to create TLS config: %w", err)
		}
		s.listener, err = tls.Listen("tcp", addr, s.tlsConfig)
	} else {
		s.listener, err = net.Listen("tcp", addr)
	}
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", addr, err)
	}

	// Create internal listener if needed
	if s.opts.InternalPort > 0 && s.opts.HasBuiltinServices {
		internalAddr := fmt.Sprintf("%s:%d", s.opts.Address, s.opts.InternalPort)
		s.internalLis, err = net.Listen("tcp", internalAddr)
		if err != nil {
			s.listener.Close()
			return fmt.Errorf("failed to listen on internal port %s: %w", internalAddr, err)
		}
	}

	// Initialize concurrency limiter
	if s.opts.MaxConcurrency > 0 {
		s.maxConcurrency = int32(s.opts.MaxConcurrency)
		s.concurrencyLimit = NewConcurrencyLimiter(s.opts.MaxConcurrency)
	}

	// Write PID file
	if s.opts.PidFile != "" {
		if err := s.writePidFile(); err != nil {
			log.Printf("Warning: failed to write PID file: %v", err)
		}
	}

	s.status = StatusReady
	s.lastStartTime = time.Now()

	// Start accepting connections
	go s.acceptLoop()
	if s.internalLis != nil {
		go s.acceptInternalLoop()
	}

	s.status = StatusRunning
	log.Printf("Server started on %s", addr)

	return nil
}

// StartOnPort starts the server on the specified port
func (s *Server) StartOnPort(port int, opts *options.ServerOptions) error {
	if opts == nil {
		opts = options.NewServerOptions()
	}
	opts.Port = port
	return s.Start(opts)
}

// Stop stops accepting new connections and waits for existing requests to finish
func (s *Server) Stop() error {
	s.mu.Lock()
	if s.status != StatusRunning {
		s.mu.Unlock()
		return errors.New("server is not running")
	}
	s.status = StatusStopping
	s.mu.Unlock()

	// Close listeners to stop accepting new connections
	if s.listener != nil {
		s.listener.Close()
	}
	if s.internalLis != nil {
		s.internalLis.Close()
	}

	// Cancel context to signal all handlers
	s.cancelFunc()

	// Signal shutdown
	close(s.shutdownCh)

	return nil
}

// Join waits for the server to stop
func (s *Server) Join() error {
	<-s.doneCh
	return nil
}

// RunUntilAskedToQuit runs the server until Ctrl-C is pressed
func (s *Server) RunUntilAskedToQuit() {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	<-sigCh
	log.Println("Received shutdown signal, stopping server...")

	s.Stop()
	s.Join()
}

// AddService adds a service to the server
func (s *Server) AddService(service Service) error {
	return s.AddServiceWithOptions(service, options.NewServiceOptions())
}

// AddServiceWithOptions adds a service with options
func (s *Server) AddServiceWithOptions(service Service, opts *options.ServiceOptions) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.status == StatusRunning {
		return errors.New("cannot add service while server is running")
	}

	name := service.ServiceName()
	if _, exists := s.services[name]; exists {
		return fmt.Errorf("service %s already registered", name)
	}

	s.services[name] = service

	if s.firstService == nil {
		s.firstService = service
	}

	return nil
}

// RemoveService removes a service from the server
func (s *Server) RemoveService(service Service) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.status == StatusRunning {
		return errors.New("cannot remove service while server is running")
	}

	name := service.ServiceName()
	if _, exists := s.services[name]; !exists {
		return fmt.Errorf("service %s not found", name)
	}

	delete(s.services, name)

	if s.firstService == service {
		s.firstService = nil
		for _, svc := range s.services {
			s.firstService = svc
			break
		}
	}

	return nil
}

// ClearServices removes all services
func (s *Server) ClearServices() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.status == StatusRunning {
		log.Println("Warning: clearing services while server is running")
	}

	s.services = make(map[string]Service)
	s.firstService = nil
}

// FindServiceByName finds a service by name
func (s *Server) FindServiceByName(name string) Service {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.services[name]
}

// ListServices returns all registered services
func (s *Server) ListServices() []Service {
	s.mu.RLock()
	defer s.mu.RUnlock()

	services := make([]Service, 0, len(s.services))
	for _, svc := range s.services {
		services = append(services, svc)
	}
	return services
}

// Status returns the server status
func (s *Server) Status() Status {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.status
}

// IsRunning returns true if the server is running
func (s *Server) IsRunning() bool {
	return s.Status() == StatusRunning
}

// Options returns the server options
func (s *Server) Options() *options.ServerOptions {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.opts
}

// ListenAddr returns the listen address
func (s *Server) ListenAddr() net.Addr {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.listener != nil {
		return s.listener.Addr()
	}
	return nil
}

// SetVersion sets the server version
func (s *Server) SetVersion(version string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.version = version
}

// Version returns the server version
func (s *Server) Version() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.version
}

// LastStartTime returns the last start time
func (s *Server) LastStartTime() time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastStartTime
}

// Concurrency returns the current concurrency
func (s *Server) Concurrency() int32 {
	return atomic.LoadInt32(&s.concurrency)
}

// ConnectionCount returns the connection count
func (s *Server) ConnectionCount() int64 {
	return atomic.LoadInt64(&s.connectionCount)
}

// RequestCount returns the request count
func (s *Server) RequestCount() int64 {
	return atomic.LoadInt64(&s.requestCount)
}

// ErrorCount returns the error count
func (s *Server) ErrorCount() int64 {
	return atomic.LoadInt64(&s.errorCount)
}

// Statistics returns server statistics
type Statistics struct {
	ConnectionCount int64
	RequestCount    int64
	ErrorCount      int64
	Concurrency     int32
	ServiceCount    int
}

// GetStatistics returns server statistics
func (s *Server) GetStatistics() Statistics {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return Statistics{
		ConnectionCount: atomic.LoadInt64(&s.connectionCount),
		RequestCount:    atomic.LoadInt64(&s.requestCount),
		ErrorCount:      atomic.LoadInt64(&s.errorCount),
		Concurrency:     atomic.LoadInt32(&s.concurrency),
		ServiceCount:    len(s.services),
	}
}

// AcceptRequest checks if the server can accept a new request
func (s *Server) AcceptRequest(cntl *controller.Controller) bool {
	if s.concurrencyLimit == nil {
		return true
	}

	if !s.concurrencyLimit.Acquire() {
		if !cntl.IsIgnoreEovercrowded() {
			cntl.SetFailed(errno.ELIMIT, "server reaches maximum concurrency")
			return false
		}
	}

	atomic.AddInt32(&s.concurrency, 1)
	return true
}

// ReleaseRequest releases a request slot
func (s *Server) ReleaseRequest() {
	if s.concurrencyLimit != nil {
		s.concurrencyLimit.Release()
	}
	atomic.AddInt32(&s.concurrency, -1)
}

// Private methods

func (s *Server) validateOptions() error {
	if s.opts.Port <= 0 {
		return errors.New("invalid port")
	}
	return nil
}

func (s *Server) createTLSConfig() (*tls.Config, error) {
	sslOpts := s.opts.SSLOptions
	if sslOpts == nil {
		return nil, nil
	}

	cert, err := tls.LoadX509KeyPair(sslOpts.CertFile, sslOpts.KeyFile)
	if err != nil {
		return nil, err
	}

	config := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}

	return config, nil
}

func (s *Server) writePidFile() error {
	return os.WriteFile(s.opts.PidFile, []byte(fmt.Sprintf("%d", os.Getpid())), 0644)
}

func (s *Server) acceptLoop() {
	defer close(s.doneCh)

	for {
		conn, err := s.listener.Accept()
		if err != nil {
			select {
			case <-s.shutdownCh:
				return
			default:
				log.Printf("Accept error: %v", err)
				continue
			}
		}

		atomic.AddInt64(&s.connectionCount, 1)
		go s.handleConnection(conn, false)
	}
}

func (s *Server) acceptInternalLoop() {
	for {
		conn, err := s.internalLis.Accept()
		if err != nil {
			select {
			case <-s.shutdownCh:
				return
			default:
				log.Printf("Internal accept error: %v", err)
				continue
			}
		}

		atomic.AddInt64(&s.connectionCount, 1)
		go s.handleConnection(conn, true)
	}
}

func (s *Server) handleConnection(conn net.Conn, isInternal bool) {
	defer conn.Close()
	defer atomic.AddInt64(&s.connectionCount, -1)

	// Set idle timeout
	if s.opts.IdleTimeoutSec > 0 {
		conn.SetDeadline(time.Now().Add(time.Duration(s.opts.IdleTimeoutSec) * time.Second))
	}

	// Read and process requests
	for {
		select {
		case <-s.ctx.Done():
			return
		default:
		}

		// Parse protocol and dispatch to appropriate handler
		if err := s.processRequest(conn, isInternal); err != nil {
			if err != errConnectionClosed {
				atomic.AddInt64(&s.errorCount, 1)
			}
			return
		}

		atomic.AddInt64(&s.requestCount, 1)

		// Reset idle timeout
		if s.opts.IdleTimeoutSec > 0 {
			conn.SetDeadline(time.Now().Add(time.Duration(s.opts.IdleTimeoutSec) * time.Second))
		}
	}
}

var errConnectionClosed = errors.New("connection closed")

func (s *Server) processRequest(conn net.Conn, isInternal bool) error {
	// Read protocol header
	header := make([]byte, 4)
	_, err := conn.Read(header)
	if err != nil {
		return errConnectionClosed
	}

	// Detect protocol based on header
	proto := s.detectProtocol(header)
	if proto == nil {
		return fmt.Errorf("unknown protocol")
	}

	// Create controller
	cntl := controller.New()
	cntl.SetRemoteAddr(conn.RemoteAddr())
	cntl.SetLocalAddr(conn.LocalAddr())

	if isInternal {
		cntl.SetSecurityMode(false)
	} else {
		cntl.SetSecurityMode(s.opts.HasBuiltinServices && s.opts.InternalPort > 0)
	}

	// Process the request through the protocol handler
	return proto.ProcessRequest(conn, header, cntl, s.dispatchRequest)
}

func (s *Server) detectProtocol(header []byte) protocol.Protocol {
	for _, proto := range s.protocols {
		if proto.Detect(header) {
			return proto
		}
	}
	return nil
}

func (s *Server) dispatchRequest(cntl *controller.Controller, serviceName, methodName string, request interface{}, response interface{}) error {
	// Check concurrency limit
	if !s.AcceptRequest(cntl) {
		return errno.New(errno.ELIMIT, "server reaches maximum concurrency")
	}
	defer s.ReleaseRequest()

	// Find service
	service := s.FindServiceByName(serviceName)
	if service == nil {
		return errno.New(errno.ENOSERVICE, fmt.Sprintf("service %s not found", serviceName))
	}

	// Call method
	return service.CallMethod(s.ctx, methodName, cntl, request, response)
}

func (s *Server) registerDefaultProtocols() {
	// Register default protocols
	s.protocols[options.ProtocolBaiduStd] = protocol.NewBaiduStdProtocol()
	s.protocols[options.ProtocolHTTP] = protocol.NewHTTPProtocol()
	s.protocols[options.ProtocolHTTP2] = protocol.NewHTTP2Protocol()
}

// ConcurrencyLimiter limits the number of concurrent requests
type ConcurrencyLimiter struct {
	max     int
	current int32
	sem     chan struct{}
}

// NewConcurrencyLimiter creates a new ConcurrencyLimiter
func NewConcurrencyLimiter(max int) *ConcurrencyLimiter {
	return &ConcurrencyLimiter{
		max: max,
		sem: make(chan struct{}, max),
	}
}

// Acquire acquires a slot
func (l *ConcurrencyLimiter) Acquire() bool {
	select {
	case l.sem <- struct{}{}:
		atomic.AddInt32(&l.current, 1)
		return true
	default:
		return false
	}
}

// Release releases a slot
func (l *ConcurrencyLimiter) Release() {
	select {
	case <-l.sem:
		atomic.AddInt32(&l.current, -1)
	default:
	}
}

// Current returns the current count
func (l *ConcurrencyLimiter) Current() int32 {
	return atomic.LoadInt32(&l.current)
}

// WorkerPool manages a pool of worker goroutines
type WorkerPool struct {
	size    int
	taskCh  chan func()
	closeCh chan struct{}
}

// NewWorkerPool creates a new WorkerPool
func NewWorkerPool(size int) *WorkerPool {
	p := &WorkerPool{
		size:    size,
		taskCh:  make(chan func(), size*10),
		closeCh: make(chan struct{}),
	}

	for i := 0; i < size; i++ {
		go p.worker()
	}

	return p
}

func (p *WorkerPool) worker() {
	for {
		select {
		case task := <-p.taskCh:
			task()
		case <-p.closeCh:
			return
		}
	}
}

// Submit submits a task to the pool
func (p *WorkerPool) Submit(task func()) {
	select {
	case p.taskCh <- task:
	default:
		// Pool is full, run in new goroutine
		go task()
	}
}

// Close closes the worker pool
func (p *WorkerPool) Close() {
	close(p.closeCh)
}
