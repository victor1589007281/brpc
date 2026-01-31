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

	"github.com/apache/brpc/go-brpc/brpc/controller"
	"github.com/apache/brpc/go-brpc/brpc/errno"
	"github.com/apache/brpc/go-brpc/brpc/options"
)

func TestControllerNew(t *testing.T) {
	cntl := controller.New()
	if cntl == nil {
		t.Fatal("New() returned nil")
	}

	// Check default values
	if cntl.Failed() {
		t.Error("New controller should not be failed")
	}

	if cntl.TimeoutMs() != -1 {
		t.Errorf("Expected timeout -1, got %d", cntl.TimeoutMs())
	}

	if cntl.MaxRetry() != -1 {
		t.Errorf("Expected maxRetry -1, got %d", cntl.MaxRetry())
	}
}

func TestControllerSetFailed(t *testing.T) {
	cntl := controller.New()

	cntl.SetFailed(errno.ERPCTIMEDOUT, "timeout after %dms", 1000)

	if !cntl.Failed() {
		t.Error("Controller should be failed")
	}

	if cntl.ErrorCode() != errno.ERPCTIMEDOUT {
		t.Errorf("Expected error code %d, got %d", errno.ERPCTIMEDOUT, cntl.ErrorCode())
	}

	if cntl.ErrorText() != "timeout after 1000ms" {
		t.Errorf("Unexpected error text: %s", cntl.ErrorText())
	}
}

func TestControllerReset(t *testing.T) {
	cntl := controller.New()

	// Set some values
	cntl.SetFailed(errno.ERPCTIMEDOUT, "timeout")
	cntl.SetTimeoutMs(1000)
	cntl.SetMaxRetry(3)
	cntl.SetLogID(12345)

	// Reset
	cntl.Reset()

	// Check values are reset
	if cntl.Failed() {
		t.Error("Controller should not be failed after reset")
	}

	if cntl.TimeoutMs() != -1 {
		t.Errorf("Expected timeout -1 after reset, got %d", cntl.TimeoutMs())
	}

	if cntl.MaxRetry() != -1 {
		t.Errorf("Expected maxRetry -1 after reset, got %d", cntl.MaxRetry())
	}

	if cntl.HasLogID() {
		t.Error("LogID should be cleared after reset")
	}
}

func TestControllerTimeout(t *testing.T) {
	cntl := controller.New()

	cntl.SetTimeoutMs(500)
	if cntl.TimeoutMs() != 500 {
		t.Errorf("Expected timeout 500, got %d", cntl.TimeoutMs())
	}
}

func TestControllerRetry(t *testing.T) {
	cntl := controller.New()

	cntl.SetMaxRetry(3)
	if cntl.MaxRetry() != 3 {
		t.Errorf("Expected maxRetry 3, got %d", cntl.MaxRetry())
	}

	// Test increment
	if cntl.RetriedCount() != 0 {
		t.Errorf("Expected retriedCount 0, got %d", cntl.RetriedCount())
	}

	cntl.IncrementRetry()
	if cntl.RetriedCount() != 1 {
		t.Errorf("Expected retriedCount 1, got %d", cntl.RetriedCount())
	}
}

func TestControllerLogID(t *testing.T) {
	cntl := controller.New()

	if cntl.HasLogID() {
		t.Error("New controller should not have log ID")
	}

	cntl.SetLogID(123456789)

	if !cntl.HasLogID() {
		t.Error("Controller should have log ID after setting")
	}

	if cntl.LogID() != 123456789 {
		t.Errorf("Expected log ID 123456789, got %d", cntl.LogID())
	}
}

func TestControllerRequestID(t *testing.T) {
	cntl := controller.New()

	cntl.SetRequestID("req-12345")

	if cntl.RequestID() != "req-12345" {
		t.Errorf("Expected request ID 'req-12345', got '%s'", cntl.RequestID())
	}
}

func TestControllerCompression(t *testing.T) {
	cntl := controller.New()

	cntl.SetRequestCompressType(options.CompressTypeGzip)
	if cntl.RequestCompressType() != options.CompressTypeGzip {
		t.Error("Request compress type not set correctly")
	}

	cntl.SetResponseCompressType(options.CompressTypeSnappy)
	if cntl.ResponseCompressType() != options.CompressTypeSnappy {
		t.Error("Response compress type not set correctly")
	}
}

func TestControllerAttachment(t *testing.T) {
	cntl := controller.New()

	// Write to request attachment
	cntl.RequestAttachment().WriteString("request data")
	if cntl.RequestAttachment().String() != "request data" {
		t.Error("Request attachment not set correctly")
	}

	// Write to response attachment
	cntl.ResponseAttachment().WriteString("response data")
	if cntl.ResponseAttachment().String() != "response data" {
		t.Error("Response attachment not set correctly")
	}
}

func TestControllerContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	cntl := controller.NewWithContext(ctx)

	// Check context is set
	if cntl.Context() == nil {
		t.Error("Context should not be nil")
	}

	// Wait for context to expire
	time.Sleep(150 * time.Millisecond)

	if !cntl.IsCanceled() {
		t.Error("Controller should be canceled after context timeout")
	}
}

func TestControllerCancel(t *testing.T) {
	cntl := controller.NewWithContext(context.Background())

	var callbackCalled bool
	cntl.NotifyOnCancel(func() {
		callbackCalled = true
	})

	cntl.Cancel()

	if !cntl.IsCanceled() {
		t.Error("Controller should be canceled")
	}

	if !callbackCalled {
		t.Error("Cancel callback should have been called")
	}
}

func TestControllerLatency(t *testing.T) {
	cntl := controller.New()

	startTime := time.Now().UnixMicro()
	cntl.OnRPCBegin(startTime)

	// Sleep a bit
	time.Sleep(10 * time.Millisecond)

	endTime := time.Now().UnixMicro()
	cntl.OnRPCEnd(endTime)

	latency := cntl.LatencyUs()
	if latency < 10000 { // 10ms = 10000us
		t.Errorf("Latency should be at least 10000us, got %d", latency)
	}
}

func TestControllerFlags(t *testing.T) {
	cntl := controller.New()

	// Test IgnoreEovercrowded
	if cntl.IsIgnoreEovercrowded() {
		t.Error("Should not ignore eovercrowded by default")
	}

	cntl.IgnoreEovercrowded()
	if !cntl.IsIgnoreEovercrowded() {
		t.Error("Should ignore eovercrowded after calling IgnoreEovercrowded()")
	}

	// Test SecurityMode
	if cntl.IsSecurityMode() {
		t.Error("Should not be in security mode by default")
	}

	cntl.SetSecurityMode(true)
	if !cntl.IsSecurityMode() {
		t.Error("Should be in security mode")
	}

	// Test CloseConnection
	if cntl.IsCloseConnection() {
		t.Error("Should not close connection by default")
	}

	cntl.CloseConnection("test reason")
	if !cntl.IsCloseConnection() {
		t.Error("Should close connection")
	}
}

func TestControllerConnectionType(t *testing.T) {
	cntl := controller.New()

	cntl.SetConnectionType(options.ConnectionTypePooled)
	if cntl.ConnectionType() != options.ConnectionTypePooled {
		t.Error("Connection type not set correctly")
	}
}

func TestControllerProtocol(t *testing.T) {
	cntl := controller.New()

	cntl.SetRequestProtocol(options.ProtocolHTTP)
	if cntl.RequestProtocol() != options.ProtocolHTTP {
		t.Error("Request protocol not set correctly")
	}
}

func TestControllerBackupRequest(t *testing.T) {
	cntl := controller.New()

	cntl.SetBackupRequestMs(100)
	if cntl.BackupRequestMs() != 100 {
		t.Errorf("Expected backup request ms 100, got %d", cntl.BackupRequestMs())
	}

	if cntl.HasBackupRequest() {
		t.Error("Should not have backup request by default")
	}

	cntl.SetHasBackupRequest(true)
	if !cntl.HasBackupRequest() {
		t.Error("Should have backup request")
	}
}

func TestControllerSessionData(t *testing.T) {
	cntl := controller.New()

	data := map[string]string{"key": "value"}
	cntl.SetSessionLocalData(data)

	retrieved := cntl.SessionLocalData().(map[string]string)
	if retrieved["key"] != "value" {
		t.Error("Session local data not set correctly")
	}
}

func TestControllerTracing(t *testing.T) {
	cntl := controller.New()

	cntl.SetTraceID(111)
	if cntl.TraceID() != 111 {
		t.Errorf("Expected trace ID 111, got %d", cntl.TraceID())
	}

	cntl.SetSpanID(222)
	if cntl.SpanID() != 222 {
		t.Errorf("Expected span ID 222, got %d", cntl.SpanID())
	}
}

func TestControllerDeadline(t *testing.T) {
	cntl := controller.New()

	deadline := time.Now().Add(time.Second).UnixMicro()
	cntl.SetDeadlineUs(deadline)

	if cntl.DeadlineUs() != deadline {
		t.Errorf("Expected deadline %d, got %d", deadline, cntl.DeadlineUs())
	}
}
