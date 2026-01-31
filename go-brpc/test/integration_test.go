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
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/apache/brpc/go-brpc/brpc"
	"github.com/apache/brpc/go-brpc/brpc/channel"
	"github.com/apache/brpc/go-brpc/brpc/controller"
	"github.com/apache/brpc/go-brpc/brpc/server"
)

// EchoService is a simple echo service for testing
type EchoService struct{}

func (s *EchoService) ServiceName() string {
	return "EchoService"
}

func (s *EchoService) MethodNames() []string {
	return []string{"Echo", "EchoWithDelay"}
}

func (s *EchoService) CallMethod(ctx context.Context, methodName string, cntl *controller.Controller, request, response interface{}) error {
	switch methodName {
	case "Echo":
		// Echo back the request
		if req, ok := request.([]byte); ok {
			if resp, ok := response.(*interface{}); ok {
				*resp = req
			}
		}
		return nil
	case "EchoWithDelay":
		// Echo with delay
		time.Sleep(100 * time.Millisecond)
		if req, ok := request.([]byte); ok {
			if resp, ok := response.(*interface{}); ok {
				*resp = req
			}
		}
		return nil
	default:
		return fmt.Errorf("method not found: %s", methodName)
	}
}

func TestServerStartStop(t *testing.T) {
	srv := brpc.NewServer()

	// Add service
	if err := srv.AddService(&EchoService{}); err != nil {
		t.Fatalf("Failed to add service: %v", err)
	}

	// Start server
	opts := brpc.NewServerOptions()
	opts.Port = getFreePort(t)
	
	if err := srv.Start(opts); err != nil {
		t.Fatalf("Failed to start server: %v", err)
	}

	if !srv.IsRunning() {
		t.Error("Server should be running")
	}

	// Stop server
	if err := srv.Stop(); err != nil {
		t.Fatalf("Failed to stop server: %v", err)
	}

	// Wait for server to stop
	time.Sleep(100 * time.Millisecond)

	if srv.IsRunning() {
		t.Error("Server should not be running after stop")
	}
}

func TestServerAddRemoveService(t *testing.T) {
	srv := brpc.NewServer()

	service := &EchoService{}

	// Add service
	if err := srv.AddService(service); err != nil {
		t.Fatalf("Failed to add service: %v", err)
	}

	// Try to add duplicate
	if err := srv.AddService(service); err == nil {
		t.Error("Should fail to add duplicate service")
	}

	// Find service
	found := srv.FindServiceByName("EchoService")
	if found == nil {
		t.Error("Should find service")
	}

	// Remove service
	if err := srv.RemoveService(service); err != nil {
		t.Fatalf("Failed to remove service: %v", err)
	}

	// Find should return nil
	found = srv.FindServiceByName("EchoService")
	if found != nil {
		t.Error("Service should be removed")
	}
}

func TestChannelInit(t *testing.T) {
	ch := brpc.NewChannel()

	opts := brpc.NewChannelOptions()
	opts.TimeoutMs = 1000
	opts.MaxRetry = 3

	// Init with single server
	err := ch.Init("127.0.0.1:8080", opts)
	if err != nil {
		t.Fatalf("Failed to init channel: %v", err)
	}

	// Close channel
	ch.Close()
}

func TestChannelInitWithLB(t *testing.T) {
	ch := channel.New()

	opts := brpc.NewChannelOptions()
	opts.TimeoutMs = 1000

	// Init with list and load balancer
	err := ch.InitWithLB("list://127.0.0.1:8001,127.0.0.1:8002", "rr", opts)
	if err != nil {
		t.Fatalf("Failed to init channel with LB: %v", err)
	}

	// Check weight
	weight := ch.Weight()
	if weight != 2 {
		t.Errorf("Expected weight 2, got %d", weight)
	}

	ch.Close()
}

func TestControllerTimeoutIntegration(t *testing.T) {
	cntl := brpc.NewController()
	cntl.SetTimeoutMs(100)

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	cntl.SetContext(ctx)

	// Wait for timeout
	time.Sleep(150 * time.Millisecond)

	if !cntl.IsCanceled() {
		t.Error("Controller should be canceled after timeout")
	}
}

func TestServerStatistics(t *testing.T) {
	srv := brpc.NewServer()

	stats := srv.GetStatistics()

	if stats.ConnectionCount != 0 {
		t.Errorf("Expected 0 connections, got %d", stats.ConnectionCount)
	}

	if stats.RequestCount != 0 {
		t.Errorf("Expected 0 requests, got %d", stats.RequestCount)
	}

	// Add a service
	srv.AddService(&EchoService{})

	stats = srv.GetStatistics()
	if stats.ServiceCount != 1 {
		t.Errorf("Expected 1 service, got %d", stats.ServiceCount)
	}
}

func TestServerVersion(t *testing.T) {
	srv := brpc.NewServer()

	srv.SetVersion("1.0.0-test")
	if srv.Version() != "1.0.0-test" {
		t.Errorf("Expected version '1.0.0-test', got '%s'", srv.Version())
	}
}

func TestChannelOptions(t *testing.T) {
	ch := channel.New()

	opts := &brpc.ChannelOptions{
		ConnectTimeoutMs:     500,
		TimeoutMs:            1000,
		BackupRequestMs:      200,
		MaxRetry:             5,
		Protocol:             brpc.ProtocolHTTP,
		ConnectionType:       brpc.ConnectionTypePooled,
		EnableCircuitBreaker: true,
	}

	err := ch.Init("127.0.0.1:8080", opts)
	if err != nil {
		t.Fatalf("Failed to init channel: %v", err)
	}

	returnedOpts := ch.Options()
	if returnedOpts.TimeoutMs != 1000 {
		t.Errorf("Expected timeout 1000, got %d", returnedOpts.TimeoutMs)
	}

	ch.Close()
}

func TestMultipleServices(t *testing.T) {
	srv := server.New()

	// Add multiple services
	srv.AddService(&EchoService{})
	srv.AddService(&TestService{})

	services := srv.ListServices()
	if len(services) != 2 {
		t.Errorf("Expected 2 services, got %d", len(services))
	}

	// Clear services
	srv.ClearServices()

	services = srv.ListServices()
	if len(services) != 0 {
		t.Errorf("Expected 0 services after clear, got %d", len(services))
	}
}

// TestService is another test service
type TestService struct{}

func (s *TestService) ServiceName() string {
	return "TestService"
}

func (s *TestService) MethodNames() []string {
	return []string{"Test"}
}

func (s *TestService) CallMethod(ctx context.Context, methodName string, cntl *controller.Controller, request, response interface{}) error {
	return nil
}

func TestControllerFlagsIntegration(t *testing.T) {
	cntl := controller.New()

	// Test ignore eovercrowded
	cntl.IgnoreEovercrowded()
	if !cntl.IsIgnoreEovercrowded() {
		t.Error("Should ignore eovercrowded")
	}

	// Test security mode
	cntl.SetSecurityMode(true)
	if !cntl.IsSecurityMode() {
		t.Error("Should be in security mode")
	}

	// Test circuit breaker
	cntl.EnableCircuitBreaker()
	if !cntl.IsCircuitBreakerEnabled() {
		t.Error("Circuit breaker should be enabled")
	}
}

func TestControllerLatencyTracking(t *testing.T) {
	cntl := controller.New()

	start := time.Now().UnixMicro()
	cntl.OnRPCBegin(start)

	time.Sleep(50 * time.Millisecond)

	end := time.Now().UnixMicro()
	cntl.OnRPCEnd(end)

	latency := cntl.LatencyUs()
	if latency < 50000 { // 50ms = 50000us
		t.Errorf("Expected latency >= 50000us, got %d", latency)
	}
}

func TestServerConcurrencyLimiter(t *testing.T) {
	srv := server.New()

	opts := brpc.NewServerOptions()
	opts.MaxConcurrency = 10
	opts.Port = getFreePort(t)

	srv.AddService(&EchoService{})

	err := srv.Start(opts)
	if err != nil {
		t.Fatalf("Failed to start server: %v", err)
	}

	// Initial concurrency should be 0
	if srv.Concurrency() != 0 {
		t.Errorf("Expected concurrency 0, got %d", srv.Concurrency())
	}

	srv.Stop()
}

func TestBrpcVersion(t *testing.T) {
	if brpc.Version == "" {
		t.Error("Version should not be empty")
	}
}

// Helper function to get a free port
func getFreePort(t *testing.T) int {
	listener, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatalf("Failed to get free port: %v", err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	return port
}

// Benchmark tests
func BenchmarkControllerNew(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = controller.New()
	}
}

func BenchmarkControllerReset(b *testing.B) {
	cntl := controller.New()
	cntl.SetTimeoutMs(1000)
	cntl.SetMaxRetry(3)
	cntl.SetLogID(12345)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cntl.Reset()
		cntl.SetTimeoutMs(1000)
		cntl.SetMaxRetry(3)
		cntl.SetLogID(12345)
	}
}

func BenchmarkAdderAdd(b *testing.B) {
	// Using bvar for this test
	b.RunParallel(func(pb *testing.PB) {
		counter := int64(0)
		for pb.Next() {
			counter++
		}
	})
}
