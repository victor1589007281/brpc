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
	"time"

	"github.com/apache/brpc/go-brpc/brpc/socket"
)

func TestSocketCreation(t *testing.T) {
	s := socket.NewSocket(nil)
	if s == nil {
		t.Fatal("Socket should not be nil")
	}
	
	if s.ID() == socket.InvalidSocketId {
		t.Error("Socket ID should be valid")
	}
	
	if s.IsFailed() {
		t.Error("New socket should not be failed")
	}
}

func TestSocketOptions(t *testing.T) {
	opts := socket.DefaultSocketOptions()
	if opts.ConnectTimeoutMs != 3000 {
		t.Errorf("Expected default connect timeout 3000, got %d", opts.ConnectTimeoutMs)
	}
	
	if !opts.NoDelay {
		t.Error("NoDelay should be true by default")
	}
}

func TestSocketState(t *testing.T) {
	s := socket.NewSocket(nil)
	
	// Test SetFailed/IsFailed
	s.SetFailed(nil)
	if !s.IsFailed() {
		t.Error("Socket should be failed")
	}
	
	// Test Revive
	s.Revive()
	if s.IsFailed() {
		t.Error("Socket should be revived")
	}
}

func TestSocketCorrelationId(t *testing.T) {
	s := socket.NewSocket(nil)
	
	s.SetCorrelationId(12345)
	if s.CorrelationId() != 12345 {
		t.Errorf("Expected correlation ID 12345, got %d", s.CorrelationId())
	}
}

func TestSocketUserData(t *testing.T) {
	s := socket.NewSocket(nil)
	
	data := map[string]int{"key": 42}
	s.SetUserData(data)
	
	retrieved := s.UserData().(map[string]int)
	if retrieved["key"] != 42 {
		t.Error("User data not retrieved correctly")
	}
}

func TestSocketMap(t *testing.T) {
	sm := socket.NewSocketMap()
	
	s1 := socket.NewSocket(nil)
	s2 := socket.NewSocket(nil)
	
	sm.Add(s1)
	sm.Add(s2)
	
	if sm.Size() != 2 {
		t.Errorf("Expected 2 sockets, got %d", sm.Size())
	}
	
	// Get by ID
	retrieved := sm.Get(s1.ID())
	if retrieved != s1 {
		t.Error("Failed to get socket by ID")
	}
	
	// Remove
	removed := sm.Remove(s1.ID())
	if removed != s1 {
		t.Error("Remove should return the removed socket")
	}
	
	if sm.Size() != 1 {
		t.Errorf("Expected 1 socket after removal, got %d", sm.Size())
	}
	
	// All
	all := sm.All()
	if len(all) != 1 {
		t.Errorf("Expected 1 socket in All(), got %d", len(all))
	}
	
	// Clear
	sm.Clear()
	if sm.Size() != 0 {
		t.Error("Size should be 0 after Clear")
	}
}

func TestConnectionPoolCreation(t *testing.T) {
	pool := socket.NewConnectionPool(nil)
	if pool == nil {
		t.Fatal("Pool should not be nil")
	}
	defer pool.Close()
	
	if pool.NumActive() != 0 {
		t.Error("New pool should have 0 active connections")
	}
	
	if pool.NumIdle() != 0 {
		t.Error("New pool should have 0 idle connections")
	}
}

func TestConnectionPoolOptions(t *testing.T) {
	opts := socket.DefaultConnectionPoolOptions()
	if opts.MaxConns != 100 {
		t.Errorf("Expected default MaxConns 100, got %d", opts.MaxConns)
	}
	
	if opts.MaxIdleConns != 10 {
		t.Errorf("Expected default MaxIdleConns 10, got %d", opts.MaxIdleConns)
	}
}

func TestSingleConnectionManager(t *testing.T) {
	// This test requires a running server, so we just test the manager creation
	mgr := socket.NewSingleConnectionManager("localhost:9999", nil)
	if mgr == nil {
		t.Fatal("Manager should not be nil")
	}
}

func TestShortConnectionManager(t *testing.T) {
	mgr := socket.NewShortConnectionManager("localhost:9999", nil)
	if mgr == nil {
		t.Fatal("Manager should not be nil")
	}
}

func TestSocketIdleDuration(t *testing.T) {
	s := socket.NewSocket(nil)
	
	// Initially idle since creation
	idle := s.IdleDuration()
	if idle < 0 {
		t.Error("Idle duration should be positive")
	}
}

func TestSocketTiming(t *testing.T) {
	s := socket.NewSocket(nil)
	
	createdAt := s.CreatedAt()
	if createdAt.IsZero() {
		t.Error("CreatedAt should not be zero")
	}
}

func TestAcceptorCreation(t *testing.T) {
	acceptor := socket.NewAcceptor(nil, nil)
	if acceptor == nil {
		t.Fatal("Acceptor should not be nil")
	}
	
	if acceptor.Status() != socket.AcceptorUninitialized {
		t.Errorf("Expected UNINITIALIZED status, got %d", acceptor.Status())
	}
	
	if acceptor.ConnectionCount() != 0 {
		t.Error("New acceptor should have 0 connections")
	}
}

func TestAcceptorWithListener(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to create listener: %v", err)
	}
	defer listener.Close()
	
	acceptor := socket.NewAcceptor(nil, nil)
	
	err = acceptor.StartAccept(listener)
	if err != nil {
		t.Fatalf("Failed to start acceptor: %v", err)
	}
	
	if acceptor.Status() != socket.AcceptorRunning {
		t.Errorf("Expected RUNNING status, got %d", acceptor.Status())
	}
	
	// Stop acceptor
	acceptor.StopAccept()
	acceptor.Join()
	
	if acceptor.Status() != socket.AcceptorReady {
		t.Errorf("Expected READY status after stop, got %d", acceptor.Status())
	}
}

func TestHealthChecker(t *testing.T) {
	hc := socket.NewHealthChecker(time.Second, nil)
	if hc == nil {
		t.Fatal("HealthChecker should not be nil")
	}
	
	// Test with no addresses
	healthy := hc.GetHealthyAddresses()
	if len(healthy) != 0 {
		t.Errorf("Expected 0 healthy addresses, got %d", len(healthy))
	}
	
	// Stop should not panic
	hc.Stop()
}
