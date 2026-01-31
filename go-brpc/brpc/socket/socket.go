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

// Package socket provides socket management for RPC
package socket

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/brpc/go-brpc/brpc/iobuf"
)

// SocketId is a unique identifier for a socket
type SocketId uint64

// InvalidSocketId represents an invalid socket ID
const InvalidSocketId SocketId = 0

// SocketOptions contains options for creating a socket
type SocketOptions struct {
	RemoteAddr       string
	ConnectTimeoutMs int32
	WriteTimeoutMs   int32
	ReadTimeoutMs    int32
	TLSConfig        *tls.Config
	KeepAliveSec     int
	NoDelay          bool
}

// DefaultSocketOptions returns default socket options
func DefaultSocketOptions() *SocketOptions {
	return &SocketOptions{
		ConnectTimeoutMs: 3000,
		WriteTimeoutMs:   0, // No timeout
		ReadTimeoutMs:    0, // No timeout
		KeepAliveSec:     60,
		NoDelay:          true,
	}
}

// SocketStat contains per-second and per-minute statistics
type SocketStat struct {
	InSizePerSec        uint32
	OutSizePerSec       uint32
	InNumMessagesPerSec uint32
	OutNumMessagesPerSec uint32
	InSizePerMin        uint64
	OutSizePerMin       uint64
	InNumMessagesPerMin uint32
	OutNumMessagesPerMin uint32
}

// Socket represents a network connection
type Socket struct {
	mu            sync.RWMutex
	id            SocketId
	conn          net.Conn
	remoteAddr    net.Addr
	localAddr     net.Addr
	correlationId uint64
	
	// State
	failed        bool
	failedReason  error
	healthChecking bool
	
	// Options
	options       *SocketOptions
	
	// Statistics
	createdAt     time.Time
	lastReadAt    time.Time
	lastWriteAt   time.Time
	totalBytesIn  uint64
	totalBytesOut uint64
	totalMsgIn    uint64
	totalMsgOut   uint64
	
	// Buffers
	readBuf       *iobuf.IOBuf
	writeBuf      *iobuf.IOBuf
	
	// User data
	userData      interface{}
	
	// Callbacks
	onRecycle     func(*Socket)
}

// SocketUser is notified before socket recycling
type SocketUser interface {
	// BeforeRecycle is called when socket is about to be recycled
	BeforeRecycle(s *Socket)
	
	// CheckHealth is called periodically to check health
	// Returns 0 on healthy, error code otherwise
	CheckHealth(s *Socket) int
	
	// AfterRevived is called after socket is revived from failure
	AfterRevived(s *Socket)
}

// SocketConnection handles connection lifecycle
type SocketConnection interface {
	// BeforeRecycle is called before recycling
	BeforeRecycle(s *Socket)
	
	// Connect establishes a connection
	Connect(s *Socket, deadline *time.Time, onConnect func(int, int, interface{}), data interface{}) error
	
	// CutMessageIntoFileDescriptor writes IOBufs to connection
	CutMessageIntoFileDescriptor(conn net.Conn, bufs []*iobuf.IOBuf) (int64, error)
}

var (
	nextSocketId uint64
	socketPool   = &sync.Pool{
		New: func() interface{} {
			return &Socket{}
		},
	}
)

// NewSocket creates a new socket
func NewSocket(opts *SocketOptions) *Socket {
	if opts == nil {
		opts = DefaultSocketOptions()
	}
	
	s := socketPool.Get().(*Socket)
	s.reset()
	s.id = SocketId(atomic.AddUint64(&nextSocketId, 1))
	s.options = opts
	s.createdAt = time.Now()
	s.readBuf = iobuf.New()
	s.writeBuf = iobuf.New()
	
	return s
}

func (s *Socket) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	s.conn = nil
	s.remoteAddr = nil
	s.localAddr = nil
	s.correlationId = 0
	s.failed = false
	s.failedReason = nil
	s.healthChecking = false
	s.totalBytesIn = 0
	s.totalBytesOut = 0
	s.totalMsgIn = 0
	s.totalMsgOut = 0
	s.userData = nil
	s.onRecycle = nil
}

// ID returns the socket ID
func (s *Socket) ID() SocketId {
	return s.id
}

// Connect establishes a connection
func (s *Socket) Connect(addr string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	if s.conn != nil {
		return errors.New("already connected")
	}
	
	timeout := time.Duration(s.options.ConnectTimeoutMs) * time.Millisecond
	
	var conn net.Conn
	var err error
	
	if s.options.TLSConfig != nil {
		dialer := &net.Dialer{Timeout: timeout}
		conn, err = tls.DialWithDialer(dialer, "tcp", addr, s.options.TLSConfig)
	} else {
		conn, err = net.DialTimeout("tcp", addr, timeout)
	}
	
	if err != nil {
		return err
	}
	
	// Set TCP options
	if tcpConn, ok := conn.(*net.TCPConn); ok {
		if s.options.NoDelay {
			tcpConn.SetNoDelay(true)
		}
		if s.options.KeepAliveSec > 0 {
			tcpConn.SetKeepAlive(true)
			tcpConn.SetKeepAlivePeriod(time.Duration(s.options.KeepAliveSec) * time.Second)
		}
	}
	
	s.conn = conn
	s.remoteAddr = conn.RemoteAddr()
	s.localAddr = conn.LocalAddr()
	
	return nil
}

// SetConnection sets the underlying connection
func (s *Socket) SetConnection(conn net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	s.conn = conn
	if conn != nil {
		s.remoteAddr = conn.RemoteAddr()
		s.localAddr = conn.LocalAddr()
	}
}

// Connection returns the underlying connection
func (s *Socket) Connection() net.Conn {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.conn
}

// RemoteAddr returns the remote address
func (s *Socket) RemoteAddr() net.Addr {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.remoteAddr
}

// LocalAddr returns the local address
func (s *Socket) LocalAddr() net.Addr {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.localAddr
}

// Write writes data to the socket
func (s *Socket) Write(data []byte) (int, error) {
	s.mu.Lock()
	conn := s.conn
	s.mu.Unlock()
	
	if conn == nil {
		return 0, errors.New("not connected")
	}
	
	if s.options.WriteTimeoutMs > 0 {
		deadline := time.Now().Add(time.Duration(s.options.WriteTimeoutMs) * time.Millisecond)
		conn.SetWriteDeadline(deadline)
	}
	
	n, err := conn.Write(data)
	if n > 0 {
		atomic.AddUint64(&s.totalBytesOut, uint64(n))
		s.mu.Lock()
		s.lastWriteAt = time.Now()
		s.mu.Unlock()
	}
	
	return n, err
}

// WriteIOBuf writes an IOBuf to the socket
func (s *Socket) WriteIOBuf(buf *iobuf.IOBuf) (int, error) {
	if buf == nil || buf.Length() == 0 {
		return 0, nil
	}
	return s.Write(buf.Bytes())
}

// Read reads data from the socket
func (s *Socket) Read(data []byte) (int, error) {
	s.mu.Lock()
	conn := s.conn
	s.mu.Unlock()
	
	if conn == nil {
		return 0, errors.New("not connected")
	}
	
	if s.options.ReadTimeoutMs > 0 {
		deadline := time.Now().Add(time.Duration(s.options.ReadTimeoutMs) * time.Millisecond)
		conn.SetReadDeadline(deadline)
	}
	
	n, err := conn.Read(data)
	if n > 0 {
		atomic.AddUint64(&s.totalBytesIn, uint64(n))
		s.mu.Lock()
		s.lastReadAt = time.Now()
		s.mu.Unlock()
	}
	
	return n, err
}

// ReadFull reads exactly len(data) bytes
func (s *Socket) ReadFull(data []byte) (int, error) {
	s.mu.Lock()
	conn := s.conn
	s.mu.Unlock()
	
	if conn == nil {
		return 0, errors.New("not connected")
	}
	
	n, err := io.ReadFull(conn, data)
	if n > 0 {
		atomic.AddUint64(&s.totalBytesIn, uint64(n))
		s.mu.Lock()
		s.lastReadAt = time.Now()
		s.mu.Unlock()
	}
	
	return n, err
}

// Close closes the socket
func (s *Socket) Close() error {
	s.mu.Lock()
	conn := s.conn
	s.conn = nil
	onRecycle := s.onRecycle
	s.mu.Unlock()
	
	if onRecycle != nil {
		onRecycle(s)
	}
	
	if conn != nil {
		return conn.Close()
	}
	return nil
}

// SetFailed marks the socket as failed
func (s *Socket) SetFailed(reason error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	s.failed = true
	s.failedReason = reason
}

// IsFailed returns whether the socket has failed
func (s *Socket) IsFailed() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.failed
}

// FailedReason returns the reason for failure
func (s *Socket) FailedReason() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.failedReason
}

// Revive marks the socket as healthy again
func (s *Socket) Revive() {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	s.failed = false
	s.failedReason = nil
	s.healthChecking = false
}

// SetCorrelationId sets the correlation ID for this socket
func (s *Socket) SetCorrelationId(id uint64) {
	atomic.StoreUint64(&s.correlationId, id)
}

// CorrelationId returns the correlation ID
func (s *Socket) CorrelationId() uint64 {
	return atomic.LoadUint64(&s.correlationId)
}

// SetUserData sets user-defined data
func (s *Socket) SetUserData(data interface{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.userData = data
}

// UserData returns user-defined data
func (s *Socket) UserData() interface{} {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.userData
}

// SetOnRecycle sets the callback for when socket is recycled
func (s *Socket) SetOnRecycle(callback func(*Socket)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onRecycle = callback
}

// Stats returns socket statistics
func (s *Socket) Stats() SocketStat {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	return SocketStat{
		InSizePerMin:  atomic.LoadUint64(&s.totalBytesIn),
		OutSizePerMin: atomic.LoadUint64(&s.totalBytesOut),
	}
}

// CreatedAt returns when the socket was created
func (s *Socket) CreatedAt() time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.createdAt
}

// LastReadAt returns when the last read occurred
func (s *Socket) LastReadAt() time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastReadAt
}

// LastWriteAt returns when the last write occurred
func (s *Socket) LastWriteAt() time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastWriteAt
}

// IdleDuration returns how long the socket has been idle
func (s *Socket) IdleDuration() time.Duration {
	s.mu.RLock()
	lastRead := s.lastReadAt
	lastWrite := s.lastWriteAt
	s.mu.RUnlock()
	
	lastActive := lastRead
	if lastWrite.After(lastActive) {
		lastActive = lastWrite
	}
	
	if lastActive.IsZero() {
		return time.Since(s.createdAt)
	}
	return time.Since(lastActive)
}

// Recycle returns the socket to the pool
func (s *Socket) Recycle() {
	s.Close()
	s.reset()
	socketPool.Put(s)
}

// SocketMap manages a collection of sockets
type SocketMap struct {
	mu      sync.RWMutex
	sockets map[SocketId]*Socket
}

// NewSocketMap creates a new SocketMap
func NewSocketMap() *SocketMap {
	return &SocketMap{
		sockets: make(map[SocketId]*Socket),
	}
}

// Add adds a socket to the map
func (m *SocketMap) Add(s *Socket) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sockets[s.ID()] = s
}

// Remove removes a socket from the map
func (m *SocketMap) Remove(id SocketId) *Socket {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	s, ok := m.sockets[id]
	if ok {
		delete(m.sockets, id)
		return s
	}
	return nil
}

// Get returns a socket by ID
func (m *SocketMap) Get(id SocketId) *Socket {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sockets[id]
}

// Size returns the number of sockets
func (m *SocketMap) Size() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.sockets)
}

// All returns all sockets
func (m *SocketMap) All() []*Socket {
	m.mu.RLock()
	defer m.mu.RUnlock()
	
	result := make([]*Socket, 0, len(m.sockets))
	for _, s := range m.sockets {
		result = append(result, s)
	}
	return result
}

// Clear removes all sockets
func (m *SocketMap) Clear() {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	for _, s := range m.sockets {
		s.Close()
	}
	m.sockets = make(map[SocketId]*Socket)
}
