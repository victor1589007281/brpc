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
	"net"
	"testing"

	"go-brpc/brpc/builtin"
)

func TestConnectionsService(t *testing.T) {
	svc := builtin.NewConnectionsService()

	// Create mock connections
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	go func() {
		conn, _ := listener.Accept()
		if conn != nil {
			defer conn.Close()
		}
	}()

	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// Add connection
	id := svc.AddConnection(conn, "http", false)

	if svc.GetConnectionCount() != 1 {
		t.Errorf("Expected 1 connection, got %d", svc.GetConnectionCount())
	}

	// Update connection
	svc.UpdateConnection(id, 100, 200)

	connections := svc.GetConnections()
	if len(connections) != 1 {
		t.Fatalf("Expected 1 connection, got %d", len(connections))
	}

	if connections[0].BytesSent != 100 {
		t.Errorf("Expected 100 bytes sent, got %d", connections[0].BytesSent)
	}

	if connections[0].BytesRecv != 200 {
		t.Errorf("Expected 200 bytes recv, got %d", connections[0].BytesRecv)
	}

	if connections[0].RequestCount != 1 {
		t.Errorf("Expected 1 request, got %d", connections[0].RequestCount)
	}

	// Remove connection
	svc.RemoveConnection(id)

	if svc.GetConnectionCount() != 0 {
		t.Errorf("Expected 0 connections after remove, got %d", svc.GetConnectionCount())
	}
}

func TestConnectionSummary(t *testing.T) {
	svc := builtin.NewConnectionsService()

	listener, _ := net.Listen("tcp", "127.0.0.1:0")
	defer listener.Close()

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
		}
	}()

	// Add multiple connections
	for i := 0; i < 3; i++ {
		conn, _ := net.Dial("tcp", listener.Addr().String())
		defer conn.Close()
		id := svc.AddConnection(conn, "http", i%2 == 0)
		svc.UpdateConnection(id, 100, 200)
	}

	summary := svc.GetSummary()

	if summary.TotalConnections != 3 {
		t.Errorf("Expected 3 connections, got %d", summary.TotalConnections)
	}

	if summary.ByProtocol["http"] != 3 {
		t.Errorf("Expected 3 http connections, got %d", summary.ByProtocol["http"])
	}

	if summary.TotalBytesSent != 300 {
		t.Errorf("Expected 300 total bytes sent, got %d", summary.TotalBytesSent)
	}

	if summary.TotalBytesRecv != 600 {
		t.Errorf("Expected 600 total bytes recv, got %d", summary.TotalBytesRecv)
	}
}

func TestMemoryService(t *testing.T) {
	svc := builtin.NewMemoryService()

	stats := svc.GetStats()

	if stats.Alloc == 0 {
		t.Error("Alloc should not be 0")
	}

	if stats.Sys == 0 {
		t.Error("Sys should not be 0")
	}

	if stats.NumGoroutine == 0 {
		t.Error("NumGoroutine should not be 0")
	}

	if stats.NumCPU == 0 {
		t.Error("NumCPU should not be 0")
	}

	if stats.CollectedAt.IsZero() {
		t.Error("CollectedAt should not be zero")
	}
}

func TestMemoryServiceForceGC(t *testing.T) {
	svc := builtin.NewMemoryService()

	// Get stats before GC
	statsBefore := svc.GetStats()

	// Allocate some memory
	data := make([]byte, 10*1024*1024) // 10MB
	_ = data

	// Clear reference
	data = nil

	// Force GC
	svc.ForceGC()

	// Get stats after GC
	statsAfter := svc.GetStats()

	// NumGC should have increased
	if statsAfter.NumGC <= statsBefore.NumGC {
		t.Error("NumGC should increase after ForceGC")
	}
}

func TestMemoryStatsFields(t *testing.T) {
	svc := builtin.NewMemoryService()
	stats := svc.GetStats()

	// Check that various fields are populated
	fields := []struct {
		name  string
		value uint64
	}{
		{"HeapAlloc", stats.HeapAlloc},
		{"HeapSys", stats.HeapSys},
		{"StackInuse", stats.StackInuse},
	}

	for _, f := range fields {
		if f.value == 0 {
			t.Logf("Note: %s is 0 (may be expected in some environments)", f.name)
		}
	}

	// Heap alloc should always be positive
	if stats.HeapAlloc == 0 {
		t.Error("HeapAlloc should not be 0")
	}
}
