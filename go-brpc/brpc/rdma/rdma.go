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

// Package rdma provides RDMA (Remote Direct Memory Access) transport support
package rdma

import (
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrRDMANotSupported is returned when RDMA is not available
	ErrRDMANotSupported = errors.New("RDMA not supported on this platform")

	// ErrRDMADisabled is returned when RDMA is disabled
	ErrRDMADisabled = errors.New("RDMA is disabled")

	// ErrConnectionClosed is returned when connection is closed
	ErrConnectionClosed = errors.New("connection closed")

	// Global RDMA configuration
	rdmaEnabled atomic.Bool
	rdmaPolling atomic.Bool
)

// Config holds RDMA configuration
type Config struct {
	// Enable RDMA transport
	Enabled bool

	// UsePolling uses polling mode instead of event-driven mode
	UsePolling bool

	// PollerNum is the number of poller threads
	PollerNum int

	// SendQueueSize is the size of the send queue
	SendQueueSize int

	// RecvQueueSize is the size of the receive queue
	RecvQueueSize int

	// MaxSendWR is the maximum send work requests
	MaxSendWR int

	// MaxRecvWR is the maximum receive work requests
	MaxRecvWR int

	// MaxSendSGE is the maximum send scatter/gather elements
	MaxSendSGE int

	// MaxRecvSGE is the maximum receive scatter/gather elements
	MaxRecvSGE int

	// BlockSize is the memory block size for RDMA operations
	BlockSize int
}

// DefaultConfig returns the default RDMA configuration
func DefaultConfig() *Config {
	return &Config{
		Enabled:       false,
		UsePolling:    false,
		PollerNum:     2,
		SendQueueSize: 128,
		RecvQueueSize: 128,
		MaxSendWR:     128,
		MaxRecvWR:     128,
		MaxSendSGE:    4,
		MaxRecvSGE:    4,
		BlockSize:     8192,
	}
}

// Endpoint represents an RDMA endpoint
type Endpoint interface {
	// Read reads data from the RDMA connection
	Read(b []byte) (n int, err error)

	// Write writes data to the RDMA connection
	Write(b []byte) (n int, err error)

	// Close closes the RDMA endpoint
	Close() error

	// LocalAddr returns the local address
	LocalAddr() net.Addr

	// RemoteAddr returns the remote address
	RemoteAddr() net.Addr

	// SetDeadline sets read and write deadlines
	SetDeadline(t time.Time) error

	// SetReadDeadline sets the read deadline
	SetReadDeadline(t time.Time) error

	// SetWriteDeadline sets the write deadline
	SetWriteDeadline(t time.Time) error

	// IsWritable returns whether the endpoint can send more data
	IsWritable() bool
}

// Listener represents an RDMA listener
type Listener interface {
	// Accept accepts a new RDMA connection
	Accept() (Endpoint, error)

	// Close closes the listener
	Close() error

	// Addr returns the listener's address
	Addr() net.Addr
}

// Dialer creates RDMA connections
type Dialer interface {
	// Dial connects to an RDMA server
	Dial(network, address string) (Endpoint, error)

	// DialTimeout connects with a timeout
	DialTimeout(network, address string, timeout time.Duration) (Endpoint, error)
}

// BlockPool manages memory blocks for RDMA operations
type BlockPool struct {
	mu        sync.Mutex
	blockSize int
	blocks    [][]byte
	free      chan []byte
}

// NewBlockPool creates a new block pool
func NewBlockPool(blockSize, poolSize int) *BlockPool {
	bp := &BlockPool{
		blockSize: blockSize,
		blocks:    make([][]byte, 0, poolSize),
		free:      make(chan []byte, poolSize),
	}

	// Pre-allocate blocks
	for i := 0; i < poolSize; i++ {
		block := make([]byte, blockSize)
		bp.blocks = append(bp.blocks, block)
		bp.free <- block
	}

	return bp
}

// Get gets a block from the pool
func (bp *BlockPool) Get() []byte {
	select {
	case block := <-bp.free:
		return block
	default:
		// Pool exhausted, allocate new block
		return make([]byte, bp.blockSize)
	}
}

// Put returns a block to the pool
func (bp *BlockPool) Put(block []byte) {
	if len(block) != bp.blockSize {
		return // Wrong size, don't return to pool
	}

	select {
	case bp.free <- block:
	default:
		// Pool full, discard block
	}
}

// BlockSize returns the block size
func (bp *BlockPool) BlockSize() int {
	return bp.blockSize
}

// FallbackEndpoint wraps a TCP connection as an RDMA endpoint (fallback mode)
type FallbackEndpoint struct {
	conn net.Conn
}

// NewFallbackEndpoint creates a fallback endpoint from a TCP connection
func NewFallbackEndpoint(conn net.Conn) *FallbackEndpoint {
	return &FallbackEndpoint{conn: conn}
}

// Read implements Endpoint
func (e *FallbackEndpoint) Read(b []byte) (int, error) {
	return e.conn.Read(b)
}

// Write implements Endpoint
func (e *FallbackEndpoint) Write(b []byte) (int, error) {
	return e.conn.Write(b)
}

// Close implements Endpoint
func (e *FallbackEndpoint) Close() error {
	return e.conn.Close()
}

// LocalAddr implements Endpoint
func (e *FallbackEndpoint) LocalAddr() net.Addr {
	return e.conn.LocalAddr()
}

// RemoteAddr implements Endpoint
func (e *FallbackEndpoint) RemoteAddr() net.Addr {
	return e.conn.RemoteAddr()
}

// SetDeadline implements Endpoint
func (e *FallbackEndpoint) SetDeadline(t time.Time) error {
	return e.conn.SetDeadline(t)
}

// SetReadDeadline implements Endpoint
func (e *FallbackEndpoint) SetReadDeadline(t time.Time) error {
	return e.conn.SetReadDeadline(t)
}

// SetWriteDeadline implements Endpoint
func (e *FallbackEndpoint) SetWriteDeadline(t time.Time) error {
	return e.conn.SetWriteDeadline(t)
}

// IsWritable implements Endpoint
func (e *FallbackEndpoint) IsWritable() bool {
	return true
}

// FallbackListener wraps a TCP listener as an RDMA listener
type FallbackListener struct {
	listener net.Listener
}

// NewFallbackListener creates a fallback listener
func NewFallbackListener(listener net.Listener) *FallbackListener {
	return &FallbackListener{listener: listener}
}

// Accept implements Listener
func (l *FallbackListener) Accept() (Endpoint, error) {
	conn, err := l.listener.Accept()
	if err != nil {
		return nil, err
	}
	return NewFallbackEndpoint(conn), nil
}

// Close implements Listener
func (l *FallbackListener) Close() error {
	return l.listener.Close()
}

// Addr implements Listener
func (l *FallbackListener) Addr() net.Addr {
	return l.listener.Addr()
}

// FallbackDialer creates fallback connections (TCP)
type FallbackDialer struct {
	dialer *net.Dialer
}

// NewFallbackDialer creates a fallback dialer
func NewFallbackDialer() *FallbackDialer {
	return &FallbackDialer{
		dialer: &net.Dialer{},
	}
}

// Dial implements Dialer
func (d *FallbackDialer) Dial(network, address string) (Endpoint, error) {
	conn, err := d.dialer.Dial(network, address)
	if err != nil {
		return nil, err
	}
	return NewFallbackEndpoint(conn), nil
}

// DialTimeout implements Dialer
func (d *FallbackDialer) DialTimeout(network, address string, timeout time.Duration) (Endpoint, error) {
	conn, err := net.DialTimeout(network, address, timeout)
	if err != nil {
		return nil, err
	}
	return NewFallbackEndpoint(conn), nil
}

// Provider provides RDMA functionality
type Provider interface {
	// IsAvailable returns whether RDMA is available
	IsAvailable() bool

	// NewListener creates a new RDMA listener
	NewListener(network, address string) (Listener, error)

	// NewDialer creates a new RDMA dialer
	NewDialer() Dialer

	// Initialize initializes RDMA resources
	Initialize(config *Config) error

	// Release releases RDMA resources
	Release()
}

// FallbackProvider provides TCP fallback when RDMA is not available
type FallbackProvider struct{}

// IsAvailable implements Provider
func (p *FallbackProvider) IsAvailable() bool {
	return false // RDMA not actually available
}

// NewListener implements Provider
func (p *FallbackProvider) NewListener(network, address string) (Listener, error) {
	listener, err := net.Listen(network, address)
	if err != nil {
		return nil, err
	}
	return NewFallbackListener(listener), nil
}

// NewDialer implements Provider
func (p *FallbackProvider) NewDialer() Dialer {
	return NewFallbackDialer()
}

// Initialize implements Provider
func (p *FallbackProvider) Initialize(config *Config) error {
	return nil
}

// Release implements Provider
func (p *FallbackProvider) Release() {}

var (
	// DefaultProvider is the default RDMA provider
	DefaultProvider Provider = &FallbackProvider{}

	providerMu sync.RWMutex
)

// SetProvider sets the RDMA provider
func SetProvider(provider Provider) {
	providerMu.Lock()
	defer providerMu.Unlock()
	DefaultProvider = provider
}

// GetProvider returns the current RDMA provider
func GetProvider() Provider {
	providerMu.RLock()
	defer providerMu.RUnlock()
	return DefaultProvider
}

// IsAvailable checks if RDMA is available
func IsAvailable() bool {
	return GetProvider().IsAvailable()
}

// Initialize initializes RDMA with the given configuration
func Initialize(config *Config) error {
	if config == nil {
		config = DefaultConfig()
	}

	if !config.Enabled {
		rdmaEnabled.Store(false)
		return nil
	}

	rdmaEnabled.Store(true)
	rdmaPolling.Store(config.UsePolling)

	return GetProvider().Initialize(config)
}

// Release releases RDMA resources
func Release() {
	GetProvider().Release()
	rdmaEnabled.Store(false)
}

// IsEnabled returns whether RDMA is enabled
func IsEnabled() bool {
	return rdmaEnabled.Load()
}

// Listen creates an RDMA listener
func Listen(network, address string) (Listener, error) {
	if !IsEnabled() {
		return nil, ErrRDMADisabled
	}
	return GetProvider().NewListener(network, address)
}

// Dial creates an RDMA connection
func Dial(network, address string) (Endpoint, error) {
	if !IsEnabled() {
		return nil, ErrRDMADisabled
	}
	return GetProvider().NewDialer().Dial(network, address)
}

// DialTimeout creates an RDMA connection with timeout
func DialTimeout(network, address string, timeout time.Duration) (Endpoint, error) {
	if !IsEnabled() {
		return nil, ErrRDMADisabled
	}
	return GetProvider().NewDialer().DialTimeout(network, address, timeout)
}

// Buffer provides a zero-copy buffer for RDMA operations
type Buffer struct {
	data   []byte
	offset int
	pool   *BlockPool
}

// NewBuffer creates a new buffer from a block pool
func NewBuffer(pool *BlockPool) *Buffer {
	return &Buffer{
		data: pool.Get(),
		pool: pool,
	}
}

// Write implements io.Writer
func (b *Buffer) Write(p []byte) (int, error) {
	if b.offset+len(p) > len(b.data) {
		return 0, io.ErrShortBuffer
	}
	n := copy(b.data[b.offset:], p)
	b.offset += n
	return n, nil
}

// Read implements io.Reader
func (b *Buffer) Read(p []byte) (int, error) {
	if b.offset == 0 {
		return 0, io.EOF
	}
	n := copy(p, b.data[:b.offset])
	return n, nil
}

// Bytes returns the buffer data
func (b *Buffer) Bytes() []byte {
	return b.data[:b.offset]
}

// Reset resets the buffer
func (b *Buffer) Reset() {
	b.offset = 0
}

// Release releases the buffer back to the pool
func (b *Buffer) Release() {
	if b.pool != nil {
		b.pool.Put(b.data)
	}
	b.data = nil
	b.offset = 0
}

// Len returns the length of data in the buffer
func (b *Buffer) Len() int {
	return b.offset
}

// Cap returns the capacity of the buffer
func (b *Buffer) Cap() int {
	return len(b.data)
}
