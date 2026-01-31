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

package test

import (
	"context"
	"testing"
	"time"

	"github.com/apache/brpc/go-brpc/brpc/tracing"
)

func TestCreateServerSpan(t *testing.T) {
	baseRealUs := time.Now().UnixMicro()
	span := tracing.CreateServerSpan("TestService.TestMethod", 0, 0, 0, baseRealUs)

	if span == nil {
		t.Fatal("CreateServerSpan returned nil")
	}

	if span.TraceID() == 0 {
		t.Error("TraceID should not be 0")
	}

	if span.SpanID() == 0 {
		t.Error("SpanID should not be 0")
	}

	if span.Type() != tracing.SpanTypeServer {
		t.Errorf("Expected SpanTypeServer, got %v", span.Type())
	}

	if span.FullMethodName() != "TestService.TestMethod" {
		t.Errorf("Expected 'TestService.TestMethod', got '%s'", span.FullMethodName())
	}
}

func TestCreateClientSpan(t *testing.T) {
	baseRealUs := time.Now().UnixMicro()
	span := tracing.CreateClientSpan("TestService.TestMethod", baseRealUs)

	if span == nil {
		t.Fatal("CreateClientSpan returned nil")
	}

	if span.Type() != tracing.SpanTypeClient {
		t.Errorf("Expected SpanTypeClient, got %v", span.Type())
	}
}

func TestSpanAnnotation(t *testing.T) {
	baseRealUs := time.Now().UnixMicro()
	span := tracing.CreateServerSpan("Test", 0, 0, 0, baseRealUs)

	span.Annotate("test annotation %d", 42)
	span.AnnotateCStr("another annotation")

	annotations := span.Annotations()
	if len(annotations) != 2 {
		t.Errorf("Expected 2 annotations, got %d", len(annotations))
	}

	if annotations[0].Message != "test annotation 42" {
		t.Errorf("Expected 'test annotation 42', got '%s'", annotations[0].Message)
	}

	info := span.Info()
	if len(info) == 0 {
		t.Error("Info should not be empty")
	}
}

func TestSpanSetters(t *testing.T) {
	baseRealUs := time.Now().UnixMicro()
	span := tracing.CreateServerSpan("Test", 0, 0, 0, baseRealUs)

	span.SetLogID(12345)
	if span.LogID() != 12345 {
		t.Errorf("Expected LogID 12345, got %d", span.LogID())
	}

	span.SetRemoteSide("127.0.0.1:8080")
	if span.RemoteSide() != "127.0.0.1:8080" {
		t.Errorf("Expected '127.0.0.1:8080', got '%s'", span.RemoteSide())
	}

	span.SetProtocol("http")
	if span.Protocol() != "http" {
		t.Errorf("Expected 'http', got '%s'", span.Protocol())
	}

	span.SetErrorCode(500)
	if span.ErrorCode() != 500 {
		t.Errorf("Expected 500, got %d", span.ErrorCode())
	}

	span.SetRequestSize(100)
	if span.RequestSize() != 100 {
		t.Errorf("Expected 100, got %d", span.RequestSize())
	}

	span.SetResponseSize(200)
	if span.ResponseSize() != 200 {
		t.Errorf("Expected 200, got %d", span.ResponseSize())
	}

	span.SetAsync(true)
	if !span.Async() {
		t.Error("Expected Async to be true")
	}
}

func TestSpanTiming(t *testing.T) {
	baseRealUs := time.Now().UnixMicro()
	span := tracing.CreateServerSpan("Test", 0, 0, 0, baseRealUs)

	span.SetReceivedUs(1000)
	span.SetStartParseUs(2000)
	span.SetStartCallbackUs(3000)
	span.SetStartSendUs(4000)
	span.SetSentUs(5000)

	startTime := span.GetStartRealTimeUs()
	endTime := span.GetEndRealTimeUs()

	if startTime == 0 {
		t.Error("Start time should not be 0")
	}

	if endTime < startTime {
		t.Error("End time should be >= start time")
	}
}

func TestSpanParentChild(t *testing.T) {
	baseRealUs := time.Now().UnixMicro()
	parent := tracing.CreateServerSpan("Parent", 0, 0, 0, baseRealUs)
	child := tracing.CreateClientSpan("Child", baseRealUs)

	parent.AddChild(child)

	if child.ParentSpanID() != parent.SpanID() {
		t.Error("Child's ParentSpanID should match parent's SpanID")
	}

	if child.TraceID() != parent.TraceID() {
		t.Error("Child should inherit parent's TraceID")
	}

	if child.LocalParent() != parent {
		t.Error("Child's LocalParent should be parent")
	}

	if parent.CountClientSpans() != 1 {
		t.Errorf("Expected 1 child span, got %d", parent.CountClientSpans())
	}
}

func TestSpanContext(t *testing.T) {
	baseRealUs := time.Now().UnixMicro()
	span := tracing.CreateServerSpan("Test", 0, 0, 0, baseRealUs)

	ctx := span.AsParent(context.Background())

	sc := tracing.SpanFromContext(ctx)
	if sc == nil {
		t.Fatal("SpanFromContext returned nil")
	}

	if sc.TraceID != span.TraceID() {
		t.Error("Context TraceID should match span TraceID")
	}

	if sc.SpanID != span.SpanID() {
		t.Error("Context SpanID should match span SpanID")
	}
}

func TestSpanSubmitAndFind(t *testing.T) {
	// Clear span DB first
	tracing.ClearSpanDB()

	baseRealUs := time.Now().UnixMicro()
	span := tracing.CreateServerSpan("TestService.TestMethod", 0, 0, 0, baseRealUs)

	tracing.Submit(span, time.Now().UnixMicro())

	if tracing.SpanDBSize() != 1 {
		t.Errorf("Expected 1 span in DB, got %d", tracing.SpanDBSize())
	}

	found := tracing.FindSpan(span.TraceID(), span.SpanID())
	if found == nil {
		t.Error("FindSpan should find the submitted span")
	}

	spans := tracing.FindSpansByTraceID(span.TraceID())
	if len(spans) != 1 {
		t.Errorf("Expected 1 span with trace ID, got %d", len(spans))
	}
}

func TestListSpans(t *testing.T) {
	tracing.ClearSpanDB()

	baseRealUs := time.Now().UnixMicro()

	// Create and submit multiple spans
	for i := 0; i < 5; i++ {
		span := tracing.CreateServerSpan("TestService.Method", 0, 0, 0, baseRealUs)
		tracing.Submit(span, time.Now().UnixMicro())
	}

	spans := tracing.ListSpans(time.Now().UnixMicro()+1000000, 10, nil)
	if len(spans) != 5 {
		t.Errorf("Expected 5 spans, got %d", len(spans))
	}
}

func TestSpanToBrief(t *testing.T) {
	baseRealUs := time.Now().UnixMicro()
	span := tracing.CreateServerSpan("TestService.TestMethod", 0, 0, 0, baseRealUs)
	span.SetLogID(12345)
	span.SetRemoteSide("127.0.0.1:8080")
	span.SetErrorCode(0)
	span.SetRequestSize(100)
	span.SetResponseSize(200)

	brief := span.ToBrief()

	if brief.TraceID != span.TraceID() {
		t.Error("Brief TraceID should match span TraceID")
	}

	if brief.LogID != 12345 {
		t.Errorf("Expected LogID 12345, got %d", brief.LogID)
	}

	if brief.FullMethodName != "TestService.TestMethod" {
		t.Errorf("Expected 'TestService.TestMethod', got '%s'", brief.FullMethodName)
	}
}

func TestIsTraceable(t *testing.T) {
	// When upstream is traced, should be traceable
	if !tracing.IsTraceable(true) {
		t.Error("Should be traceable when upstream is traced")
	}

	// When RPCZ is disabled and upstream is not traced
	tracing.EnableRPCZ.Store(false)
	if tracing.IsTraceable(false) {
		t.Error("Should not be traceable when RPCZ disabled and upstream not traced")
	}

	// When RPCZ is enabled
	tracing.EnableRPCZ.Store(true)
	// Note: actual tracing depends on speed limit, so we just check it doesn't panic
	tracing.IsTraceable(false)
}

func TestCanAnnotateSpan(t *testing.T) {
	ctx := context.Background()

	if tracing.CanAnnotateSpan(ctx) {
		t.Error("Should not be able to annotate without span context")
	}

	baseRealUs := time.Now().UnixMicro()
	span := tracing.CreateServerSpan("Test", 0, 0, 0, baseRealUs)
	ctx = span.AsParent(ctx)

	if !tracing.CanAnnotateSpan(ctx) {
		t.Error("Should be able to annotate with span context")
	}
}
