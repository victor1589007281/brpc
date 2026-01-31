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

package http

import (
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"

	"github.com/apache/brpc/go-brpc/brpc/iobuf"
)

// ProgressiveReader is implemented by users to read long or infinite responses progressively
// Client-side usage:
//   cntl.SetResponseWillBeReadProgressively()  // before RPC
//   ...
//   channel.CallMethod(...)
//   ...
//   cntl.ReadProgressiveAttachmentBy(reader)   // after RPC
type ProgressiveReader interface {
	// OnReadOnePart is called when one part is read.
	// Error returned is treated as permanent and the socket will be closed.
	// A temporary error may be handled by blocking this function.
	OnReadOnePart(data []byte) error

	// OnEndOfMessage is called when there's nothing more to read.
	// status is a hint for why this method is called:
	// - nil: the message is complete and successfully consumed
	// - error: socket was broken or OnReadOnePart() failed
	// This method will be called once and only once.
	OnEndOfMessage(status error)
}

// ReadableProgressiveAttachment is the interface for sharing ProgressiveReader
// between protocol handlers and controllers
type ReadableProgressiveAttachment interface {
	// ReadProgressiveAttachmentBy reads the attachment using the given reader
	ReadProgressiveAttachmentBy(reader ProgressiveReader)
}

// ProgressiveAttachment allows writing HTTP chunks progressively
type ProgressiveAttachment struct {
	mu              sync.Mutex
	conn            net.Conn
	beforeHTTP11    bool
	pauseFromMark   bool
	rpcState        int32
	savedBuf        *iobuf.IOBuf
	notifyCallback  func()
	localAddr       net.Addr
	remoteAddr      net.Addr
	closed          bool
}

// RPC states
const (
	RPCRunning = iota
	RPCSucceed
	RPCFailed
)

// NewProgressiveAttachment creates a new ProgressiveAttachment
func NewProgressiveAttachment(conn net.Conn, beforeHTTP11 bool) *ProgressiveAttachment {
	pa := &ProgressiveAttachment{
		conn:         conn,
		beforeHTTP11: beforeHTTP11,
		savedBuf:     iobuf.New(),
	}
	if conn != nil {
		pa.localAddr = conn.LocalAddr()
		pa.remoteAddr = conn.RemoteAddr()
	}
	atomic.StoreInt32(&pa.rpcState, RPCRunning)
	return pa
}

// Write writes data as an HTTP chunk to the peer
// Returns error if write fails
func (pa *ProgressiveAttachment) Write(data []byte) error {
	if len(data) == 0 {
		return nil
	}

	pa.mu.Lock()
	defer pa.mu.Unlock()

	if pa.closed {
		return errors.New("attachment is closed")
	}

	if pa.conn == nil {
		return errors.New("no connection")
	}

	state := atomic.LoadInt32(&pa.rpcState)
	if state == RPCFailed {
		return errors.New("RPC failed")
	}

	if pa.beforeHTTP11 {
		// Before HTTP/1.1, write directly without chunked encoding
		_, err := pa.conn.Write(data)
		return err
	}

	// Use chunked transfer encoding
	return pa.writeChunked(data)
}

// WriteIOBuf writes an IOBuf as an HTTP chunk
func (pa *ProgressiveAttachment) WriteIOBuf(buf *iobuf.IOBuf) error {
	if buf == nil || buf.Length() == 0 {
		return nil
	}
	return pa.Write(buf.Bytes())
}

func (pa *ProgressiveAttachment) writeChunked(data []byte) error {
	// Write chunk size in hex
	sizeStr := []byte(formatHex(len(data)) + "\r\n")
	if _, err := pa.conn.Write(sizeStr); err != nil {
		return err
	}

	// Write chunk data
	if _, err := pa.conn.Write(data); err != nil {
		return err
	}

	// Write chunk terminator
	if _, err := pa.conn.Write([]byte("\r\n")); err != nil {
		return err
	}

	return nil
}

func formatHex(n int) string {
	if n == 0 {
		return "0"
	}
	hex := "0123456789abcdef"
	var result []byte
	for n > 0 {
		result = append([]byte{hex[n%16]}, result...)
		n /= 16
	}
	return string(result)
}

// RemoteSide returns the remote address
func (pa *ProgressiveAttachment) RemoteSide() net.Addr {
	return pa.remoteAddr
}

// LocalSide returns the local address
func (pa *ProgressiveAttachment) LocalSide() net.Addr {
	return pa.localAddr
}

// NotifyOnStopped sets a callback to be called when the attachment is stopped
// The callback will always be called (either on connection broken or destruction)
func (pa *ProgressiveAttachment) NotifyOnStopped(callback func()) {
	pa.mu.Lock()
	defer pa.mu.Unlock()

	if pa.closed {
		// Already closed, call callback immediately
		if callback != nil {
			go callback()
		}
		return
	}

	pa.notifyCallback = callback
}

// MarkRPCAsDone is called by controller when RPC finishes
func (pa *ProgressiveAttachment) MarkRPCAsDone(failed bool) {
	pa.mu.Lock()
	defer pa.mu.Unlock()

	if failed {
		atomic.StoreInt32(&pa.rpcState, RPCFailed)
	} else {
		atomic.StoreInt32(&pa.rpcState, RPCSucceed)
	}

	if !pa.beforeHTTP11 && !failed && pa.conn != nil {
		// Send final chunk (0-length) to indicate end of chunked data
		pa.conn.Write([]byte("0\r\n\r\n"))
	}
}

// Close closes the attachment
func (pa *ProgressiveAttachment) Close() error {
	pa.mu.Lock()
	defer pa.mu.Unlock()

	if pa.closed {
		return nil
	}

	pa.closed = true

	// Notify callback
	if pa.notifyCallback != nil {
		go pa.notifyCallback()
	}

	if pa.beforeHTTP11 && pa.conn != nil {
		// Before HTTP/1.1, close connection to signal end of body
		return pa.conn.Close()
	}

	return nil
}

// DefaultProgressiveReader is a reader that discards all data
type DefaultProgressiveReader struct{}

// OnReadOnePart discards the data
func (r *DefaultProgressiveReader) OnReadOnePart(data []byte) error {
	return nil
}

// OnEndOfMessage does nothing
func (r *DefaultProgressiveReader) OnEndOfMessage(status error) {
}

// BufferedProgressiveReader buffers all data until completion
type BufferedProgressiveReader struct {
	mu       sync.Mutex
	buffer   []byte
	done     chan struct{}
	err      error
	callback func([]byte, error)
}

// NewBufferedProgressiveReader creates a new BufferedProgressiveReader
func NewBufferedProgressiveReader(callback func([]byte, error)) *BufferedProgressiveReader {
	return &BufferedProgressiveReader{
		done:     make(chan struct{}),
		callback: callback,
	}
}

// OnReadOnePart appends data to the buffer
func (r *BufferedProgressiveReader) OnReadOnePart(data []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.buffer = append(r.buffer, data...)
	return nil
}

// OnEndOfMessage signals completion
func (r *BufferedProgressiveReader) OnEndOfMessage(status error) {
	r.mu.Lock()
	r.err = status
	buffer := r.buffer
	r.buffer = nil
	callback := r.callback
	r.mu.Unlock()

	close(r.done)

	if callback != nil {
		callback(buffer, status)
	}
}

// Wait waits for the reader to complete
func (r *BufferedProgressiveReader) Wait() ([]byte, error) {
	<-r.done
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.buffer, r.err
}

// StreamingProgressiveReader pipes data to an io.Writer
type StreamingProgressiveReader struct {
	writer io.Writer
	done   chan error
}

// NewStreamingProgressiveReader creates a new StreamingProgressiveReader
func NewStreamingProgressiveReader(writer io.Writer) *StreamingProgressiveReader {
	return &StreamingProgressiveReader{
		writer: writer,
		done:   make(chan error, 1),
	}
}

// OnReadOnePart writes data to the writer
func (r *StreamingProgressiveReader) OnReadOnePart(data []byte) error {
	_, err := r.writer.Write(data)
	return err
}

// OnEndOfMessage signals completion
func (r *StreamingProgressiveReader) OnEndOfMessage(status error) {
	r.done <- status
	close(r.done)
}

// Wait waits for completion
func (r *StreamingProgressiveReader) Wait() error {
	return <-r.done
}

// ChunkedBodyReader reads HTTP chunked body progressively
type ChunkedBodyReader struct {
	reader        io.Reader
	progressive   ProgressiveReader
	remainingSize int
	finished      bool
}

// NewChunkedBodyReader creates a new ChunkedBodyReader
func NewChunkedBodyReader(reader io.Reader, progressive ProgressiveReader) *ChunkedBodyReader {
	return &ChunkedBodyReader{
		reader:      reader,
		progressive: progressive,
	}
}

// ReadAllChunks reads all chunks and passes them to the progressive reader
func (r *ChunkedBodyReader) ReadAllChunks() error {
	buf := make([]byte, 8192)
	var finalErr error

	for !r.finished {
		// Read chunk size
		var sizeLine []byte
		for {
			b := make([]byte, 1)
			n, err := r.reader.Read(b)
			if err != nil {
				finalErr = err
				r.finished = true
				break
			}
			if n == 0 {
				continue
			}
			if b[0] == '\n' {
				break
			}
			if b[0] != '\r' {
				sizeLine = append(sizeLine, b[0])
			}
		}

		if r.finished {
			break
		}

		// Parse chunk size
		size := parseHex(string(sizeLine))
		if size == 0 {
			r.finished = true
			break
		}

		// Read chunk data
		remaining := size
		for remaining > 0 {
			toRead := remaining
			if toRead > len(buf) {
				toRead = len(buf)
			}
			n, err := r.reader.Read(buf[:toRead])
			if err != nil {
				finalErr = err
				r.finished = true
				break
			}
			if n > 0 {
				if err := r.progressive.OnReadOnePart(buf[:n]); err != nil {
					finalErr = err
					r.finished = true
					break
				}
				remaining -= n
			}
		}

		// Read trailing CRLF
		crlf := make([]byte, 2)
		r.reader.Read(crlf)
	}

	r.progressive.OnEndOfMessage(finalErr)
	return finalErr
}

func parseHex(s string) int {
	result := 0
	for _, c := range s {
		result *= 16
		if c >= '0' && c <= '9' {
			result += int(c - '0')
		} else if c >= 'a' && c <= 'f' {
			result += int(c - 'a' + 10)
		} else if c >= 'A' && c <= 'F' {
			result += int(c - 'A' + 10)
		}
	}
	return result
}
