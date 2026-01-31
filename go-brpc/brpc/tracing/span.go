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

// Package tracing provides distributed tracing functionality
package tracing

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// SpanType represents the type of span
type SpanType int

const (
	// SpanTypeServer represents a server-side span
	SpanTypeServer SpanType = iota
	// SpanTypeClient represents a client-side span
	SpanTypeClient
	// SpanTypeBthread represents a bthread span
	SpanTypeBthread
)

// Span collects information for distributed tracing
type Span struct {
	mu sync.RWMutex

	traceID      uint64
	spanID       uint64
	parentSpanID uint64
	logID        uint64

	spanType    SpanType
	protocol    string
	errorCode   int
	async       bool

	remoteAddr string
	localAddr  string

	requestSize  int
	responseSize int

	fullMethodName string
	annotations    []Annotation

	// Timing information (in microseconds)
	baseRealUs          int64
	receivedRealUs      int64
	startParseRealUs    int64
	startCallbackRealUs int64
	startSendRealUs     int64
	sentRealUs          int64

	// Relationships
	localParent *Span
	children    []*Span
}

// Annotation represents a timestamped annotation
type Annotation struct {
	Timestamp time.Time
	Message   string
}

// SpanContext holds span context for propagation
type SpanContext struct {
	TraceID      uint64
	SpanID       uint64
	ParentSpanID uint64
	LogID        uint64
	Sampled      bool
}

// contextKey is the type for context keys
type contextKey string

const (
	spanContextKey contextKey = "brpc-span"
)

var (
	// EnableRPCZ enables rpcz tracing
	EnableRPCZ atomic.Bool

	// spanPool for reusing spans
	spanPool = sync.Pool{
		New: func() interface{} {
			return &Span{}
		},
	}

	// Global span database
	spanDB     []*Span
	spanDBMu   sync.RWMutex
	spanDBSize = 10000 // Maximum number of spans to keep
)

func init() {
	spanDB = make([]*Span, 0, spanDBSize)
}

// generateID generates a random 64-bit ID
func generateID() uint64 {
	return uint64(rand.Int63())
}

// CreateServerSpan creates a span for tracking a server request
func CreateServerSpan(fullMethodName string, traceID, spanID, parentSpanID uint64, baseRealUs int64) *Span {
	span := spanPool.Get().(*Span)
	span.reset()

	span.fullMethodName = fullMethodName
	span.spanType = SpanTypeServer
	span.baseRealUs = baseRealUs

	if traceID == 0 {
		span.traceID = generateID()
	} else {
		span.traceID = traceID
	}

	if spanID == 0 {
		span.spanID = generateID()
	} else {
		span.spanID = spanID
	}

	span.parentSpanID = parentSpanID

	return span
}

// CreateClientSpan creates a span for tracking a client request
func CreateClientSpan(fullMethodName string, baseRealUs int64) *Span {
	span := spanPool.Get().(*Span)
	span.reset()

	span.fullMethodName = fullMethodName
	span.spanType = SpanTypeClient
	span.baseRealUs = baseRealUs
	span.traceID = generateID()
	span.spanID = generateID()

	return span
}

// CreateBthreadSpan creates a span for tracking a bthread
func CreateBthreadSpan(fullMethodName string, baseRealUs int64) *Span {
	span := spanPool.Get().(*Span)
	span.reset()

	span.fullMethodName = fullMethodName
	span.spanType = SpanTypeBthread
	span.baseRealUs = baseRealUs
	span.traceID = generateID()
	span.spanID = generateID()

	return span
}

// reset resets the span for reuse
func (s *Span) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.traceID = 0
	s.spanID = 0
	s.parentSpanID = 0
	s.logID = 0
	s.spanType = SpanTypeServer
	s.protocol = ""
	s.errorCode = 0
	s.async = false
	s.remoteAddr = ""
	s.localAddr = ""
	s.requestSize = 0
	s.responseSize = 0
	s.fullMethodName = ""
	s.annotations = s.annotations[:0]
	s.baseRealUs = 0
	s.receivedRealUs = 0
	s.startParseRealUs = 0
	s.startCallbackRealUs = 0
	s.startSendRealUs = 0
	s.sentRealUs = 0
	s.localParent = nil
	s.children = s.children[:0]
}

// Submit submits the span for storage
func Submit(span *Span, cpuwideTimeUs int64) {
	if span == nil {
		return
	}

	spanDBMu.Lock()
	defer spanDBMu.Unlock()

	// If database is full, remove oldest spans
	if len(spanDB) >= spanDBSize {
		// Remove oldest 10%
		removeCount := spanDBSize / 10
		for i := 0; i < removeCount && len(spanDB) > 0; i++ {
			spanPool.Put(spanDB[0])
			spanDB = spanDB[1:]
		}
	}

	spanDB = append(spanDB, span)
}

// Annotate adds an annotation to the span
func (s *Span) Annotate(format string, args ...interface{}) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.annotations = append(s.annotations, Annotation{
		Timestamp: time.Now(),
		Message:   fmt.Sprintf(format, args...),
	})
}

// AnnotateCStr adds a C-style string annotation
func (s *Span) AnnotateCStr(cstr string) {
	s.Annotate("%s", cstr)
}

// CountClientSpans counts the number of client spans (children)
func (s *Span) CountClientSpans() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.children)
}

// GetStartRealTimeUs returns the start time in microseconds
func (s *Span) GetStartRealTimeUs() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.receivedRealUs > 0 {
		return s.receivedRealUs
	}
	return s.baseRealUs
}

// GetEndRealTimeUs returns the end time in microseconds
func (s *Span) GetEndRealTimeUs() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.sentRealUs > 0 {
		return s.sentRealUs
	}
	return time.Now().UnixMicro()
}

// Setters
func (s *Span) SetLogID(logID uint64)            { s.mu.Lock(); s.logID = logID; s.mu.Unlock() }
func (s *Span) SetRemoteSide(addr string)        { s.mu.Lock(); s.remoteAddr = addr; s.mu.Unlock() }
func (s *Span) SetLocalSide(addr string)         { s.mu.Lock(); s.localAddr = addr; s.mu.Unlock() }
func (s *Span) SetProtocol(p string)             { s.mu.Lock(); s.protocol = p; s.mu.Unlock() }
func (s *Span) SetErrorCode(code int)            { s.mu.Lock(); s.errorCode = code; s.mu.Unlock() }
func (s *Span) SetRequestSize(size int)          { s.mu.Lock(); s.requestSize = size; s.mu.Unlock() }
func (s *Span) SetResponseSize(size int)         { s.mu.Lock(); s.responseSize = size; s.mu.Unlock() }
func (s *Span) SetAsync(async bool)              { s.mu.Lock(); s.async = async; s.mu.Unlock() }
func (s *Span) SetReceivedUs(tm int64)           { s.mu.Lock(); s.receivedRealUs = tm + s.baseRealUs; s.mu.Unlock() }
func (s *Span) SetStartParseUs(tm int64)         { s.mu.Lock(); s.startParseRealUs = tm + s.baseRealUs; s.mu.Unlock() }
func (s *Span) SetStartCallbackUs(tm int64)      { s.mu.Lock(); s.startCallbackRealUs = tm + s.baseRealUs; s.mu.Unlock() }
func (s *Span) SetStartSendUs(tm int64)          { s.mu.Lock(); s.startSendRealUs = tm + s.baseRealUs; s.mu.Unlock() }
func (s *Span) SetSentUs(tm int64)               { s.mu.Lock(); s.sentRealUs = tm + s.baseRealUs; s.mu.Unlock() }
func (s *Span) SetParent(parent *Span)           { s.mu.Lock(); s.localParent = parent; s.mu.Unlock() }

// Getters
func (s *Span) TraceID() uint64        { s.mu.RLock(); defer s.mu.RUnlock(); return s.traceID }
func (s *Span) SpanID() uint64         { s.mu.RLock(); defer s.mu.RUnlock(); return s.spanID }
func (s *Span) ParentSpanID() uint64   { s.mu.RLock(); defer s.mu.RUnlock(); return s.parentSpanID }
func (s *Span) LogID() uint64          { s.mu.RLock(); defer s.mu.RUnlock(); return s.logID }
func (s *Span) Type() SpanType         { s.mu.RLock(); defer s.mu.RUnlock(); return s.spanType }
func (s *Span) Protocol() string       { s.mu.RLock(); defer s.mu.RUnlock(); return s.protocol }
func (s *Span) ErrorCode() int         { s.mu.RLock(); defer s.mu.RUnlock(); return s.errorCode }
func (s *Span) RemoteSide() string     { s.mu.RLock(); defer s.mu.RUnlock(); return s.remoteAddr }
func (s *Span) LocalSide() string      { s.mu.RLock(); defer s.mu.RUnlock(); return s.localAddr }
func (s *Span) RequestSize() int       { s.mu.RLock(); defer s.mu.RUnlock(); return s.requestSize }
func (s *Span) ResponseSize() int      { s.mu.RLock(); defer s.mu.RUnlock(); return s.responseSize }
func (s *Span) FullMethodName() string { s.mu.RLock(); defer s.mu.RUnlock(); return s.fullMethodName }
func (s *Span) Async() bool            { s.mu.RLock(); defer s.mu.RUnlock(); return s.async }
func (s *Span) LocalParent() *Span     { s.mu.RLock(); defer s.mu.RUnlock(); return s.localParent }

// Annotations returns a copy of annotations
func (s *Span) Annotations() []Annotation {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]Annotation, len(s.annotations))
	copy(result, s.annotations)
	return result
}

// Info returns annotations as a formatted string
func (s *Span) Info() string {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var builder strings.Builder
	for _, ann := range s.annotations {
		fmt.Fprintf(&builder, "%d %s\n", ann.Timestamp.UnixMicro(), ann.Message)
	}
	return builder.String()
}

// AsParent sets this span as the parent in context
func (s *Span) AsParent(ctx context.Context) context.Context {
	return context.WithValue(ctx, spanContextKey, &SpanContext{
		TraceID:      s.traceID,
		SpanID:       s.spanID,
		ParentSpanID: s.parentSpanID,
		LogID:        s.logID,
		Sampled:      true,
	})
}

// SpanFromContext extracts span context from context
func SpanFromContext(ctx context.Context) *SpanContext {
	if sc, ok := ctx.Value(spanContextKey).(*SpanContext); ok {
		return sc
	}
	return nil
}

// AddChild adds a child span
func (s *Span) AddChild(child *Span) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.children = append(s.children, child)
	child.localParent = s
	child.parentSpanID = s.spanID
	child.traceID = s.traceID
}

// BriefSpan is a brief representation of a span for listing
type BriefSpan struct {
	TraceID        uint64
	SpanID         uint64
	ParentSpanID   uint64
	LogID          uint64
	StartTimeUs    int64
	EndTimeUs      int64
	FullMethodName string
	ErrorCode      int
	RemoteSide     string
	RequestSize    int
	ResponseSize   int
}

// ToBrief converts a span to a brief representation
func (s *Span) ToBrief() BriefSpan {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return BriefSpan{
		TraceID:        s.traceID,
		SpanID:         s.spanID,
		ParentSpanID:   s.parentSpanID,
		LogID:          s.logID,
		StartTimeUs:    s.GetStartRealTimeUs(),
		EndTimeUs:      s.GetEndRealTimeUs(),
		FullMethodName: s.fullMethodName,
		ErrorCode:      s.errorCode,
		RemoteSide:     s.remoteAddr,
		RequestSize:    s.requestSize,
		ResponseSize:   s.responseSize,
	}
}

// SpanFilter filters spans for listing
type SpanFilter interface {
	Keep(span *BriefSpan) bool
}

// FindSpan finds a span by trace_id and span_id
func FindSpan(traceID, spanID uint64) *Span {
	spanDBMu.RLock()
	defer spanDBMu.RUnlock()

	for _, span := range spanDB {
		if span.traceID == traceID && span.spanID == spanID {
			return span
		}
	}
	return nil
}

// FindSpansByTraceID finds all spans with the given trace_id
func FindSpansByTraceID(traceID uint64) []*Span {
	spanDBMu.RLock()
	defer spanDBMu.RUnlock()

	var result []*Span
	for _, span := range spanDB {
		if span.traceID == traceID {
			result = append(result, span)
		}
	}
	return result
}

// ListSpans lists spans before a given time
func ListSpans(beforeTimeUs int64, maxScan int, filter SpanFilter) []BriefSpan {
	spanDBMu.RLock()
	defer spanDBMu.RUnlock()

	var result []BriefSpan
	for i := len(spanDB) - 1; i >= 0 && len(result) < maxScan; i-- {
		span := spanDB[i]
		if span.GetStartRealTimeUs() < beforeTimeUs {
			brief := span.ToBrief()
			if filter == nil || filter.Keep(&brief) {
				result = append(result, brief)
			}
		}
	}
	return result
}

// IsTraceable checks if tracing should be enabled
func IsTraceable(isUpstreamTraced bool) bool {
	return isUpstreamTraced || EnableRPCZ.Load()
}

// CanAnnotateSpan checks if annotation is possible
func CanAnnotateSpan(ctx context.Context) bool {
	return SpanFromContext(ctx) != nil
}

// AnnotateSpan adds an annotation to the current span in context
func AnnotateSpan(ctx context.Context, format string, args ...interface{}) {
	if sc := SpanFromContext(ctx); sc != nil {
		span := FindSpan(sc.TraceID, sc.SpanID)
		if span != nil {
			span.Annotate(format, args...)
		}
	}
}

// ClearSpanDB clears the span database
func ClearSpanDB() {
	spanDBMu.Lock()
	defer spanDBMu.Unlock()

	for _, span := range spanDB {
		spanPool.Put(span)
	}
	spanDB = spanDB[:0]
}

// SpanDBSize returns the current span database size
func SpanDBSize() int {
	spanDBMu.RLock()
	defer spanDBMu.RUnlock()
	return len(spanDB)
}
