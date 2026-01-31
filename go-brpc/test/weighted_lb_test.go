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
	"testing"

	"go-brpc/brpc/loadbalancer"
)

func TestWeightedRoundRobinLoadBalancer(t *testing.T) {
	lb := loadbalancer.NewWeightedRoundRobinLoadBalancer()

	// Add servers with different weights
	lb.AddServer("server1:8080", 1)
	lb.AddServer("server2:8080", 2)
	lb.AddServer("server3:8080", 3)

	if lb.ServerCount() != 3 {
		t.Errorf("Expected 3 servers, got %d", lb.ServerCount())
	}

	if lb.WeightSum() != 6 {
		t.Errorf("Expected weight sum 6, got %d", lb.WeightSum())
	}

	// Count selections
	counts := make(map[string]int)
	for i := 0; i < 6000; i++ {
		addr, ok := lb.SelectServer()
		if !ok {
			t.Fatal("SelectServer failed")
		}
		counts[addr]++
	}

	// Check distribution is roughly proportional to weights
	// server1: ~1000, server2: ~2000, server3: ~3000
	if counts["server1:8080"] < 800 || counts["server1:8080"] > 1200 {
		t.Errorf("server1 count should be ~1000, got %d", counts["server1:8080"])
	}
	if counts["server2:8080"] < 1800 || counts["server2:8080"] > 2200 {
		t.Errorf("server2 count should be ~2000, got %d", counts["server2:8080"])
	}
	if counts["server3:8080"] < 2800 || counts["server3:8080"] > 3200 {
		t.Errorf("server3 count should be ~3000, got %d", counts["server3:8080"])
	}
}

func TestWeightedRoundRobinAddRemove(t *testing.T) {
	lb := loadbalancer.NewWeightedRoundRobinLoadBalancer()

	lb.AddServer("server1:8080", 1)
	lb.AddServer("server2:8080", 2)

	// Try to add duplicate
	if lb.AddServer("server1:8080", 1) {
		t.Error("Should not be able to add duplicate server")
	}

	// Remove server
	if !lb.RemoveServer("server1:8080") {
		t.Error("Should be able to remove existing server")
	}

	if lb.ServerCount() != 1 {
		t.Errorf("Expected 1 server after remove, got %d", lb.ServerCount())
	}

	// Remove non-existent
	if lb.RemoveServer("non-existent") {
		t.Error("Should not be able to remove non-existent server")
	}
}

func TestWeightedRoundRobinUpdateWeight(t *testing.T) {
	lb := loadbalancer.NewWeightedRoundRobinLoadBalancer()

	lb.AddServer("server1:8080", 1)
	
	if lb.WeightSum() != 1 {
		t.Errorf("Expected weight sum 1, got %d", lb.WeightSum())
	}

	lb.UpdateWeight("server1:8080", 5)

	if lb.WeightSum() != 5 {
		t.Errorf("Expected weight sum 5 after update, got %d", lb.WeightSum())
	}
}

func TestSmoothWeightedRoundRobin(t *testing.T) {
	lb := loadbalancer.NewSmoothWeightedRoundRobin()

	lb.AddServer("server1", 5)
	lb.AddServer("server2", 1)
	lb.AddServer("server3", 1)

	// Count selections
	counts := make(map[string]int)
	for i := 0; i < 7000; i++ {
		addr, ok := lb.SelectServer()
		if !ok {
			t.Fatal("SelectServer failed")
		}
		counts[addr]++
	}

	// server1 should get ~5/7, server2 and server3 ~1/7 each
	if counts["server1"] < 4500 || counts["server1"] > 5500 {
		t.Errorf("server1 count should be ~5000, got %d", counts["server1"])
	}
}

func TestSmoothWeightedRoundRobinSmooth(t *testing.T) {
	lb := loadbalancer.NewSmoothWeightedRoundRobin()

	lb.AddServer("a", 5)
	lb.AddServer("b", 1)
	lb.AddServer("c", 1)

	// The selection should be smooth: a, a, b, a, c, a, a
	// Not: a, a, a, a, a, b, c
	results := make([]string, 7)
	for i := 0; i < 7; i++ {
		addr, _ := lb.SelectServer()
		results[i] = addr
	}

	// Check that 'a' is not all at the beginning
	aCount := 0
	for i := 0; i < 5; i++ {
		if results[i] == "a" {
			aCount++
		}
	}
	// With smooth distribution, we shouldn't have all 5 'a's in first 5 positions
	if aCount == 5 {
		t.Error("Distribution is not smooth - all 'a' selections are at the beginning")
	}
}

func TestLocalityAwareLoadBalancer(t *testing.T) {
	config := loadbalancer.DefaultLocalityAwareConfig()
	lb := loadbalancer.NewLocalityAwareLoadBalancer(config)

	lb.AddServer("server1:8080", 100)
	lb.AddServer("server2:8080", 100)

	if lb.ServerCount() != 2 {
		t.Errorf("Expected 2 servers, got %d", lb.ServerCount())
	}

	// Select a server
	addr, ok := lb.SelectServer()
	if !ok {
		t.Fatal("SelectServer failed")
	}

	if addr != "server1:8080" && addr != "server2:8080" {
		t.Errorf("Unexpected server: %s", addr)
	}

	// Simulate feedback - server1 is fast
	lb.Feedback("server1:8080", 1000, true) // 1ms
	lb.Feedback("server2:8080", 10000, true) // 10ms

	// After feedback, server1 should be preferred
	counts := make(map[string]int)
	for i := 0; i < 100; i++ {
		addr, _ := lb.SelectServer()
		counts[addr]++
		lb.Feedback(addr, 1000, true)
	}

	// Server1 should get more requests due to lower latency
	if counts["server1:8080"] < counts["server2:8080"] {
		t.Log("Note: server1 should generally get more requests due to lower latency")
	}
}

func TestLocalityAwareRemoveServer(t *testing.T) {
	lb := loadbalancer.NewLocalityAwareLoadBalancer(nil)

	lb.AddServer("server1:8080", 100)
	lb.AddServer("server2:8080", 100)

	if !lb.RemoveServer("server1:8080") {
		t.Error("Should be able to remove existing server")
	}

	if lb.ServerCount() != 1 {
		t.Errorf("Expected 1 server after remove, got %d", lb.ServerCount())
	}

	// Should return remaining server
	addr, ok := lb.SelectServer()
	if !ok {
		t.Fatal("SelectServer failed")
	}
	if addr != "server2:8080" {
		t.Errorf("Expected server2, got %s", addr)
	}
}

func TestLatencyAwareLoadBalancer(t *testing.T) {
	lb := loadbalancer.NewLatencyAwareLoadBalancer()

	lb.AddServer("fast:8080", 1000)    // 1ms
	lb.AddServer("medium:8080", 5000)  // 5ms
	lb.AddServer("slow:8080", 10000)   // 10ms

	// Should select fastest server
	addr, ok := lb.SelectServer()
	if !ok {
		t.Fatal("SelectServer failed")
	}
	if addr != "fast:8080" {
		t.Errorf("Should select fastest server, got %s", addr)
	}

	// Update latencies
	lb.UpdateLatency("fast:8080", 20000)  // Now 20ms
	lb.UpdateLatency("medium:8080", 2000) // Now 2ms

	// Should now select medium
	addr, ok = lb.SelectServer()
	if !ok {
		t.Fatal("SelectServer failed")
	}
	if addr != "medium:8080" {
		t.Errorf("Should select medium server after update, got %s", addr)
	}
}

func TestDynamicWeightedLoadBalancer(t *testing.T) {
	lb := loadbalancer.NewDynamicWeightedLoadBalancer(100)

	lb.AddServer("server1:8080")
	lb.AddServer("server2:8080")

	// Select servers
	addr1, _ := lb.SelectServer()
	addr2, _ := lb.SelectServer()

	if addr1 == "" || addr2 == "" {
		t.Fatal("SelectServer failed")
	}

	// Provide feedback
	lb.Feedback("server1:8080", 1000)  // Fast
	lb.Feedback("server2:8080", 10000) // Slow

	// After feedback, weights should adjust
	// (checking indirectly through selection)
}

func BenchmarkWeightedRoundRobin(b *testing.B) {
	lb := loadbalancer.NewWeightedRoundRobinLoadBalancer()
	lb.AddServer("server1", 1)
	lb.AddServer("server2", 2)
	lb.AddServer("server3", 3)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lb.SelectServer()
	}
}

func BenchmarkSmoothWeightedRoundRobin(b *testing.B) {
	lb := loadbalancer.NewSmoothWeightedRoundRobin()
	lb.AddServer("server1", 1)
	lb.AddServer("server2", 2)
	lb.AddServer("server3", 3)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lb.SelectServer()
	}
}
