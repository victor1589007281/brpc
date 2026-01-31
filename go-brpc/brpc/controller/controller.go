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

// Package controller provides the RPC controller implementation
package controller

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/brpc/go-brpc/brpc/errno"
	"github.com/apache/brpc/go-brpc/brpc/options"
)

// Controller mediates a single method call
// The primary purpose of the controller is to provide a way to manipulate
// settings per RPC-call and to find out about RPC-level errors.
type Controller struct {
	mu sync.RWMutex

	// Error information
	errorCode int
	errorText string
	failed    int32 // atomic

	// Timing
	beginTimeUs int64
	endTimeUs   int64
	timeoutMs   int32
	deadlineUs  int64

	// Retry and backup request
	maxRetry         int
	retriedCount     int
	backupRequestMs  int32
	hasBackupRequest bool

	// Connection settings
	connectionType options.ConnectionType

	// Compression
	requestCompressType  options.CompressType
	responseCompressType options.CompressType

	// Identification
	logID     uint64
	hasLogID  bool
	requestID string

	// Network information
	remoteAddr net.Addr
	localAddr  net.Addr

	// HTTP specific
	httpRequest  *http.Request
	httpResponse *HTTPResponse

	// Attachments
	requestAttachment  *bytes.Buffer
	responseAttachment *bytes.Buffer

	// Context
	ctx        context.Context
	cancelFunc context.CancelFunc

	// Flags
	flags uint32

	// Protocol
	requestProtocol options.ProtocolType

	// Session data
	sessionLocalData interface{}

	// Callbacks
	onCancel func()

	// For tracing
	traceID uint64
	spanID  uint64
}

// HTTPResponse wraps HTTP response information
type HTTPResponse struct {
	StatusCode int
	Headers    http.Header
	Body       io.ReadCloser
}

// Flag constants
const (
	FlagIgnoreEovercrowded        uint32 = 1 << 0
	FlagSecurityMode              uint32 = 1 << 1
	FlagAddedConcurrency          uint32 = 1 << 2
	FlagReadProgressively         uint32 = 1 << 3
	FlagProgressiveReader         uint32 = 1 << 4
	FlagBackupRequest             uint32 = 1 << 5
	FlagDestroyCIDInDone          uint32 = 1 << 7
	FlagCloseConnection           uint32 = 1 << 8
	FlagLogID                     uint32 = 1 << 9
	FlagRequestCode               uint32 = 1 << 10
	FlagPBBytesToBase64           uint32 = 1 << 11
	FlagAllowDoneToRunInPlace     uint32 = 1 << 12
	FlagUsedByRPC                 uint32 = 1 << 13
	FlagPBJsonifyEmptyArray       uint32 = 1 << 16
	FlagEnabledCircuitBreaker     uint32 = 1 << 17
	FlagAlwaysPrintPrimitiveField uint32 = 1 << 18
	FlagHealthCheckCall           uint32 = 1 << 19
	FlagPBSingleRepeatedToArray   uint32 = 1 << 20
	FlagManageHTTPBodyOnError     uint32 = 1 << 21
	FlagWriteToSocketInBackground uint32 = 1 << 22
)

// New creates a new Controller
func New() *Controller {
	c := &Controller{
		timeoutMs:          -1,
		backupRequestMs:    -1,
		maxRetry:           -1,
		connectionType:     options.ConnectionTypeUnknown,
		requestAttachment:  bytes.NewBuffer(nil),
		responseAttachment: bytes.NewBuffer(nil),
	}
	return c
}

// NewWithContext creates a new Controller with context
func NewWithContext(ctx context.Context) *Controller {
	c := New()
	c.ctx, c.cancelFunc = context.WithCancel(ctx)
	return c
}

// Reset resets the controller to its initial state
func (c *Controller) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.errorCode = 0
	c.errorText = ""
	atomic.StoreInt32(&c.failed, 0)
	c.beginTimeUs = 0
	c.endTimeUs = 0
	c.timeoutMs = -1
	c.deadlineUs = 0
	c.maxRetry = -1
	c.retriedCount = 0
	c.backupRequestMs = -1
	c.hasBackupRequest = false
	c.connectionType = options.ConnectionTypeUnknown
	c.requestCompressType = options.CompressTypeNone
	c.responseCompressType = options.CompressTypeNone
	c.logID = 0
	c.hasLogID = false
	c.requestID = ""
	c.remoteAddr = nil
	c.localAddr = nil
	c.httpRequest = nil
	c.httpResponse = nil
	c.requestAttachment.Reset()
	c.responseAttachment.Reset()
	if c.cancelFunc != nil {
		c.cancelFunc()
	}
	c.ctx = nil
	c.cancelFunc = nil
	c.flags = 0
	c.sessionLocalData = nil
	c.onCancel = nil
	c.traceID = 0
	c.spanID = 0
}

// SetFailed marks the RPC as failed
func (c *Controller) SetFailed(errorCode int, format string, args ...interface{}) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.errorCode = errorCode
	c.errorText = fmt.Sprintf(format, args...)
	atomic.StoreInt32(&c.failed, 1)
}

// SetFailedError marks the RPC as failed with an error
func (c *Controller) SetFailedError(err error) {
	if err == nil {
		return
	}
	if e, ok := err.(*errno.Error); ok {
		c.SetFailed(e.Code, e.Message)
	} else {
		c.SetFailed(errno.EINTERNAL, err.Error())
	}
}

// Failed returns true if the RPC failed
func (c *Controller) Failed() bool {
	return atomic.LoadInt32(&c.failed) != 0
}

// ErrorCode returns the error code
func (c *Controller) ErrorCode() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.errorCode
}

// ErrorText returns the error text
func (c *Controller) ErrorText() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.errorText
}

// SetTimeoutMs sets the RPC timeout in milliseconds
func (c *Controller) SetTimeoutMs(timeoutMs int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.timeoutMs = timeoutMs
}

// TimeoutMs returns the timeout in milliseconds
func (c *Controller) TimeoutMs() int32 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.timeoutMs
}

// SetBackupRequestMs sets the backup request timeout in milliseconds
func (c *Controller) SetBackupRequestMs(ms int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.backupRequestMs = ms
}

// BackupRequestMs returns the backup request timeout in milliseconds
func (c *Controller) BackupRequestMs() int32 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.backupRequestMs
}

// SetMaxRetry sets the maximum retry count
func (c *Controller) SetMaxRetry(maxRetry int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.maxRetry = maxRetry
}

// MaxRetry returns the maximum retry count
func (c *Controller) MaxRetry() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.maxRetry
}

// RetriedCount returns the number of retries performed
func (c *Controller) RetriedCount() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.retriedCount
}

// IncrementRetry increments the retry count
func (c *Controller) IncrementRetry() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.retriedCount++
}

// HasBackupRequest returns true if a backup request was sent
func (c *Controller) HasBackupRequest() bool {
	return c.hasFlag(FlagBackupRequest)
}

// SetHasBackupRequest sets whether a backup request was sent
func (c *Controller) SetHasBackupRequest(has bool) {
	c.setFlag(FlagBackupRequest, has)
}

// LatencyUs returns the latency of the RPC in microseconds
func (c *Controller) LatencyUs() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.endTimeUs == 0 {
		return time.Now().UnixMicro() - c.beginTimeUs
	}
	return c.endTimeUs - c.beginTimeUs
}

// SetLogID sets the log ID
func (c *Controller) SetLogID(logID uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.logID = logID
	c.hasLogID = true
	c.addFlagUnsafe(FlagLogID)
}

// LogID returns the log ID
func (c *Controller) LogID() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.logID
}

// HasLogID returns true if log ID is set
func (c *Controller) HasLogID() bool {
	return c.hasFlag(FlagLogID)
}

// SetRequestID sets the request ID
func (c *Controller) SetRequestID(requestID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requestID = requestID
}

// RequestID returns the request ID
func (c *Controller) RequestID() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.requestID
}

// SetConnectionType sets the connection type
func (c *Controller) SetConnectionType(ct options.ConnectionType) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.connectionType = ct
}

// ConnectionType returns the connection type
func (c *Controller) ConnectionType() options.ConnectionType {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.connectionType
}

// SetRequestCompressType sets the request compression type
func (c *Controller) SetRequestCompressType(ct options.CompressType) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requestCompressType = ct
}

// RequestCompressType returns the request compression type
func (c *Controller) RequestCompressType() options.CompressType {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.requestCompressType
}

// SetResponseCompressType sets the response compression type
func (c *Controller) SetResponseCompressType(ct options.CompressType) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.responseCompressType = ct
}

// ResponseCompressType returns the response compression type
func (c *Controller) ResponseCompressType() options.CompressType {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.responseCompressType
}

// RemoteAddr returns the remote address
func (c *Controller) RemoteAddr() net.Addr {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.remoteAddr
}

// SetRemoteAddr sets the remote address
func (c *Controller) SetRemoteAddr(addr net.Addr) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.remoteAddr = addr
}

// LocalAddr returns the local address
func (c *Controller) LocalAddr() net.Addr {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.localAddr
}

// SetLocalAddr sets the local address
func (c *Controller) SetLocalAddr(addr net.Addr) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.localAddr = addr
}

// HTTPRequest returns the HTTP request
func (c *Controller) HTTPRequest() *http.Request {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.httpRequest
}

// SetHTTPRequest sets the HTTP request
func (c *Controller) SetHTTPRequest(req *http.Request) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.httpRequest = req
}

// HTTPResponse returns the HTTP response
func (c *Controller) HTTPResponse() *HTTPResponse {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.httpResponse
}

// SetHTTPResponse sets the HTTP response
func (c *Controller) SetHTTPResponse(resp *HTTPResponse) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.httpResponse = resp
}

// RequestAttachment returns the request attachment buffer
func (c *Controller) RequestAttachment() *bytes.Buffer {
	return c.requestAttachment
}

// ResponseAttachment returns the response attachment buffer
func (c *Controller) ResponseAttachment() *bytes.Buffer {
	return c.responseAttachment
}

// Context returns the context
func (c *Controller) Context() context.Context {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.ctx == nil {
		return context.Background()
	}
	return c.ctx
}

// SetContext sets the context
func (c *Controller) SetContext(ctx context.Context) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ctx = ctx
}

// IsCanceled returns true if the RPC is canceled
func (c *Controller) IsCanceled() bool {
	ctx := c.Context()
	select {
	case <-ctx.Done():
		return true
	default:
		return false
	}
}

// Cancel cancels the RPC
func (c *Controller) Cancel() {
	c.mu.Lock()
	if c.cancelFunc != nil {
		c.cancelFunc()
	}
	onCancel := c.onCancel
	c.mu.Unlock()

	if onCancel != nil {
		onCancel()
	}
}

// NotifyOnCancel sets a callback to be called when the RPC is canceled
func (c *Controller) NotifyOnCancel(callback func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onCancel = callback
}

// SetRequestProtocol sets the request protocol
func (c *Controller) SetRequestProtocol(p options.ProtocolType) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.requestProtocol = p
}

// RequestProtocol returns the request protocol
func (c *Controller) RequestProtocol() options.ProtocolType {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.requestProtocol
}

// SetSessionLocalData sets session local data
func (c *Controller) SetSessionLocalData(data interface{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sessionLocalData = data
}

// SessionLocalData returns session local data
func (c *Controller) SessionLocalData() interface{} {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.sessionLocalData
}

// SetTraceID sets the trace ID
func (c *Controller) SetTraceID(traceID uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.traceID = traceID
}

// TraceID returns the trace ID
func (c *Controller) TraceID() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.traceID
}

// SetSpanID sets the span ID
func (c *Controller) SetSpanID(spanID uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.spanID = spanID
}

// SpanID returns the span ID
func (c *Controller) SpanID() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.spanID
}

// DeadlineUs returns the deadline in microseconds since epoch
func (c *Controller) DeadlineUs() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.deadlineUs
}

// SetDeadlineUs sets the deadline in microseconds since epoch
func (c *Controller) SetDeadlineUs(deadlineUs int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deadlineUs = deadlineUs
}

// OnRPCBegin is called when RPC begins
func (c *Controller) OnRPCBegin(beginTimeUs int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.beginTimeUs = beginTimeUs
	c.endTimeUs = beginTimeUs
}

// OnRPCEnd is called when RPC ends
func (c *Controller) OnRPCEnd(endTimeUs int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.endTimeUs = endTimeUs
}

// IgnoreEovercrowded tells RPC to ignore EOVERCROWDED error
func (c *Controller) IgnoreEovercrowded() {
	c.addFlag(FlagIgnoreEovercrowded)
}

// IsIgnoreEovercrowded returns true if EOVERCROWDED should be ignored
func (c *Controller) IsIgnoreEovercrowded() bool {
	return c.hasFlag(FlagIgnoreEovercrowded)
}

// SetSecurityMode sets whether the RPC is in security mode
func (c *Controller) SetSecurityMode(mode bool) {
	c.setFlag(FlagSecurityMode, mode)
}

// IsSecurityMode returns true if the RPC is in security mode
func (c *Controller) IsSecurityMode() bool {
	return c.hasFlag(FlagSecurityMode)
}

// CloseConnection tells server to close connection after response
func (c *Controller) CloseConnection(format string, args ...interface{}) {
	c.addFlag(FlagCloseConnection)
	if !c.Failed() {
		c.SetFailed(errno.ECLOSE, format, args...)
	}
}

// IsCloseConnection returns true if connection should be closed
func (c *Controller) IsCloseConnection() bool {
	return c.hasFlag(FlagCloseConnection)
}

// EnableCircuitBreaker enables circuit breaker for this RPC
func (c *Controller) EnableCircuitBreaker() {
	c.addFlag(FlagEnabledCircuitBreaker)
}

// IsCircuitBreakerEnabled returns true if circuit breaker is enabled
func (c *Controller) IsCircuitBreakerEnabled() bool {
	return c.hasFlag(FlagEnabledCircuitBreaker)
}

// Flag manipulation helpers
func (c *Controller) addFlag(flag uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.flags |= flag
}

func (c *Controller) addFlagUnsafe(flag uint32) {
	c.flags |= flag
}

func (c *Controller) clearFlag(flag uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.flags &^= flag
}

func (c *Controller) setFlag(flag uint32, value bool) {
	if value {
		c.addFlag(flag)
	} else {
		c.clearFlag(flag)
	}
}

func (c *Controller) hasFlag(flag uint32) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.flags&flag != 0
}

// String returns a string representation of the controller
func (c *Controller) String() string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return fmt.Sprintf("Controller{failed=%v, errorCode=%d, errorText=%q, timeoutMs=%d, retriedCount=%d}",
		c.failed != 0, c.errorCode, c.errorText, c.timeoutMs, c.retriedCount)
}
