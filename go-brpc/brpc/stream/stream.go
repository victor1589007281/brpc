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

// Package stream provides streaming RPC support
package stream

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// StreamID represents a stream identifier
type StreamID uint64

// StreamState represents the state of a stream
type StreamState int

const (
	StreamStateIdle StreamState = iota
	StreamStateOpen
	StreamStateHalfClosedLocal
	StreamStateHalfClosedRemote
	StreamStateClosed
)

// String returns the string representation of StreamState
func (s StreamState) String() string {
	switch s {
	case StreamStateIdle:
		return "IDLE"
	case StreamStateOpen:
		return "OPEN"
	case StreamStateHalfClosedLocal:
		return "HALF_CLOSED_LOCAL"
	case StreamStateHalfClosedRemote:
		return "HALF_CLOSED_REMOTE"
	case StreamStateClosed:
		return "CLOSED"
	default:
		return "UNKNOWN"
	}
}

// StreamOptions contains options for creating streams
type StreamOptions struct {
	// Maximum message size
	MaxMessageSize int
	// Handler for received messages
	Handler StreamHandler
	// Handler for stream close
	OnClose func(StreamID)
	// Idle timeout
	IdleTimeout time.Duration
}

// DefaultStreamOptions returns default stream options
func DefaultStreamOptions() *StreamOptions {
	return &StreamOptions{
		MaxMessageSize: 64 * 1024 * 1024, // 64MB
		IdleTimeout:    time.Minute * 5,
	}
}

// StreamHandler handles incoming stream messages
type StreamHandler interface {
	// OnReceive is called when a message is received
	OnReceive(streamID StreamID, data []byte) error
	// OnFinish is called when the stream finishes
	OnFinish(streamID StreamID, err error)
}

// Stream represents a bidirectional stream
type Stream struct {
	mu sync.RWMutex

	id       StreamID
	state    StreamState
	opts     *StreamOptions
	ctx      context.Context
	cancel   context.CancelFunc

	// Send channel
	sendCh chan []byte
	// Receive channel
	recvCh chan []byte

	// Error
	err error

	// Connection
	conn io.ReadWriteCloser

	// Closed flag
	closed int32
}

// NewStream creates a new stream
func NewStream(id StreamID, conn io.ReadWriteCloser, opts *StreamOptions) *Stream {
	if opts == nil {
		opts = DefaultStreamOptions()
	}

	ctx, cancel := context.WithCancel(context.Background())

	s := &Stream{
		id:     id,
		state:  StreamStateIdle,
		opts:   opts,
		ctx:    ctx,
		cancel: cancel,
		sendCh: make(chan []byte, 100),
		recvCh: make(chan []byte, 100),
		conn:   conn,
	}

	return s
}

// ID returns the stream ID
func (s *Stream) ID() StreamID {
	return s.id
}

// State returns the stream state
func (s *Stream) State() StreamState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.state
}

// Open opens the stream
func (s *Stream) Open() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.state != StreamStateIdle {
		return errors.New("stream already opened")
	}

	s.state = StreamStateOpen

	// Start reader and writer goroutines
	go s.readLoop()
	go s.writeLoop()

	return nil
}

// Send sends data on the stream
func (s *Stream) Send(data []byte) error {
	if atomic.LoadInt32(&s.closed) != 0 {
		return errors.New("stream closed")
	}

	s.mu.RLock()
	if s.state == StreamStateHalfClosedLocal || s.state == StreamStateClosed {
		s.mu.RUnlock()
		return errors.New("cannot send on closed stream")
	}
	s.mu.RUnlock()

	select {
	case s.sendCh <- data:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	default:
		return errors.New("send buffer full")
	}
}

// Receive receives data from the stream
func (s *Stream) Receive() ([]byte, error) {
	if atomic.LoadInt32(&s.closed) != 0 {
		return nil, io.EOF
	}

	select {
	case data, ok := <-s.recvCh:
		if !ok {
			return nil, io.EOF
		}
		return data, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

// ReceiveWithTimeout receives with timeout
func (s *Stream) ReceiveWithTimeout(timeout time.Duration) ([]byte, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case data, ok := <-s.recvCh:
		if !ok {
			return nil, io.EOF
		}
		return data, nil
	case <-timer.C:
		return nil, errors.New("receive timeout")
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

// CloseSend closes the send side of the stream
func (s *Stream) CloseSend() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch s.state {
	case StreamStateOpen:
		s.state = StreamStateHalfClosedLocal
	case StreamStateHalfClosedRemote:
		s.state = StreamStateClosed
	default:
		return errors.New("invalid state for closing send")
	}

	close(s.sendCh)
	return nil
}

// Close closes the stream
func (s *Stream) Close() error {
	if !atomic.CompareAndSwapInt32(&s.closed, 0, 1) {
		return nil
	}

	s.mu.Lock()
	s.state = StreamStateClosed
	s.mu.Unlock()

	s.cancel()

	if s.conn != nil {
		s.conn.Close()
	}

	if s.opts.OnClose != nil {
		s.opts.OnClose(s.id)
	}

	return nil
}

// Error returns the stream error
func (s *Stream) Error() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.err
}

func (s *Stream) readLoop() {
	defer close(s.recvCh)

	for {
		select {
		case <-s.ctx.Done():
			return
		default:
		}

		// Read from connection
		buf := make([]byte, s.opts.MaxMessageSize)
		n, err := s.conn.Read(buf)
		if err != nil {
			s.mu.Lock()
			s.err = err
			if s.state == StreamStateOpen {
				s.state = StreamStateHalfClosedRemote
			} else if s.state == StreamStateHalfClosedLocal {
				s.state = StreamStateClosed
			}
			s.mu.Unlock()

			if s.opts.Handler != nil {
				s.opts.Handler.OnFinish(s.id, err)
			}
			return
		}

		data := buf[:n]

		// Call handler if set
		if s.opts.Handler != nil {
			if err := s.opts.Handler.OnReceive(s.id, data); err != nil {
				continue
			}
		}

		// Send to receive channel
		select {
		case s.recvCh <- data:
		case <-s.ctx.Done():
			return
		default:
			// Buffer full, drop message
		}
	}
}

func (s *Stream) writeLoop() {
	for {
		select {
		case <-s.ctx.Done():
			return
		case data, ok := <-s.sendCh:
			if !ok {
				return
			}

			if _, err := s.conn.Write(data); err != nil {
				s.mu.Lock()
				s.err = err
				s.mu.Unlock()
				return
			}
		}
	}
}

// StreamManager manages multiple streams
type StreamManager struct {
	mu      sync.RWMutex
	streams map[StreamID]*Stream
	nextID  uint64
}

// NewStreamManager creates a new StreamManager
func NewStreamManager() *StreamManager {
	return &StreamManager{
		streams: make(map[StreamID]*Stream),
	}
}

// Create creates a new stream
func (m *StreamManager) Create(conn io.ReadWriteCloser, opts *StreamOptions) (*Stream, error) {
	id := StreamID(atomic.AddUint64(&m.nextID, 1))

	if opts == nil {
		opts = DefaultStreamOptions()
	}

	// Wrap OnClose to remove from manager
	originalOnClose := opts.OnClose
	opts.OnClose = func(streamID StreamID) {
		m.mu.Lock()
		delete(m.streams, streamID)
		m.mu.Unlock()

		if originalOnClose != nil {
			originalOnClose(streamID)
		}
	}

	stream := NewStream(id, conn, opts)

	m.mu.Lock()
	m.streams[id] = stream
	m.mu.Unlock()

	return stream, nil
}

// Get gets a stream by ID
func (m *StreamManager) Get(id StreamID) *Stream {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.streams[id]
}

// Close closes all streams
func (m *StreamManager) Close() {
	m.mu.Lock()
	streams := make([]*Stream, 0, len(m.streams))
	for _, s := range m.streams {
		streams = append(streams, s)
	}
	m.mu.Unlock()

	for _, s := range streams {
		s.Close()
	}
}

// Count returns the number of active streams
func (m *StreamManager) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.streams)
}

// ClientStream represents a client-side stream
type ClientStream struct {
	*Stream
	response chan interface{}
}

// NewClientStream creates a new client stream
func NewClientStream(id StreamID, conn io.ReadWriteCloser, opts *StreamOptions) *ClientStream {
	return &ClientStream{
		Stream:   NewStream(id, conn, opts),
		response: make(chan interface{}, 1),
	}
}

// SendMsg sends a message
func (cs *ClientStream) SendMsg(msg interface{}) error {
	data, ok := msg.([]byte)
	if !ok {
		return errors.New("message must be []byte")
	}
	return cs.Send(data)
}

// RecvMsg receives a message
func (cs *ClientStream) RecvMsg(msg interface{}) error {
	data, err := cs.Receive()
	if err != nil {
		return err
	}

	if ptr, ok := msg.(*[]byte); ok {
		*ptr = data
		return nil
	}
	return errors.New("message must be *[]byte")
}

// ServerStream represents a server-side stream
type ServerStream struct {
	*Stream
}

// NewServerStream creates a new server stream
func NewServerStream(id StreamID, conn io.ReadWriteCloser, opts *StreamOptions) *ServerStream {
	return &ServerStream{
		Stream: NewStream(id, conn, opts),
	}
}

// SendMsg sends a message
func (ss *ServerStream) SendMsg(msg interface{}) error {
	data, ok := msg.([]byte)
	if !ok {
		return errors.New("message must be []byte")
	}
	return ss.Send(data)
}

// RecvMsg receives a message
func (ss *ServerStream) RecvMsg(msg interface{}) error {
	data, err := ss.Receive()
	if err != nil {
		return err
	}

	if ptr, ok := msg.(*[]byte); ok {
		*ptr = data
		return nil
	}
	return errors.New("message must be *[]byte")
}
