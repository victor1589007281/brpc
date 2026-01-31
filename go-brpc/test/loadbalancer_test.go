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

	"github.com/apache/brpc/go-brpc/brpc/controller"
	"github.com/apache/brpc/go-brpc/brpc/loadbalancer"
	"github.com/apache/brpc/go-brpc/brpc/options"
)

func TestRoundRobinLB(t *testing.T) {
	lb := loadbalancer.NewRoundRobinLB()

	// Test empty LB
	cntl := controller.New()
	_, err := lb.SelectServer(cntl)
	if err == nil {
		t.Error("Should return error for empty LB")
	}

	// Add servers
	lb.AddServer(loadbalancer.ServerNode{Address: "127.0.0.1:8001", Weight: 1})
	lb.AddServer(loadbalancer.ServerNode{Address: "127.0.0.1:8002", Weight: 1})
	lb.AddServer(loadbalancer.ServerNode{Address: "127.0.0.1:8003", Weight: 1})

	// Check weight
	if lb.Weight() != 3 {
		t.Errorf("Expected weight 3, got %d", lb.Weight())
	}

	// Test round robin
	counts := make(map[string]int)
	for i := 0; i < 9; i++ {
		server, err := lb.SelectServer(cntl)
		if err != nil {
			t.Fatalf("SelectServer failed: %v", err)
		}
		counts[server.Address]++
	}

	// Each server should be selected 3 times
	for addr, count := range counts {
		if count != 3 {
			t.Errorf("Server %s selected %d times, expected 3", addr, count)
		}
	}

	// Test remove
	lb.RemoveServer(loadbalancer.ServerNode{Address: "127.0.0.1:8002"})
	if lb.Weight() != 2 {
		t.Errorf("Expected weight 2 after removal, got %d", lb.Weight())
	}
}

func TestRandomLB(t *testing.T) {
	lb := loadbalancer.NewRandomLB()

	// Add servers
	lb.AddServer(loadbalancer.ServerNode{Address: "127.0.0.1:8001", Weight: 1})
	lb.AddServer(loadbalancer.ServerNode{Address: "127.0.0.1:8002", Weight: 1})

	cntl := controller.New()

	// Select many times
	counts := make(map[string]int)
	for i := 0; i < 1000; i++ {
		server, err := lb.SelectServer(cntl)
		if err != nil {
			t.Fatalf("SelectServer failed: %v", err)
		}
		counts[server.Address]++
	}

	// Both servers should be selected (roughly equal)
	if len(counts) != 2 {
		t.Error("Both servers should be selected")
	}

	// Each should be selected at least 400 times (in 1000 trials)
	for addr, count := range counts {
		if count < 400 {
			t.Errorf("Server %s selected only %d times, expected at least 400", addr, count)
		}
	}
}

func TestWeightedRoundRobinLB(t *testing.T) {
	lb := loadbalancer.NewWeightedRoundRobinLB()

	// Add servers with different weights
	lb.AddServer(loadbalancer.ServerNode{Address: "127.0.0.1:8001", Weight: 3})
	lb.AddServer(loadbalancer.ServerNode{Address: "127.0.0.1:8002", Weight: 1})

	cntl := controller.New()

	// Select servers
	counts := make(map[string]int)
	for i := 0; i < 8; i++ {
		server, err := lb.SelectServer(cntl)
		if err != nil {
			t.Fatalf("SelectServer failed: %v", err)
		}
		counts[server.Address]++
	}

	// Server with weight 3 should be selected ~3x more than weight 1
	// In 8 selections: ~6 for weight 3, ~2 for weight 1
	if counts["127.0.0.1:8001"] < counts["127.0.0.1:8002"] {
		t.Error("Higher weight server should be selected more often")
	}
}

func TestWeightedRandomLB(t *testing.T) {
	lb := loadbalancer.NewWeightedRandomLB()

	// Add servers with different weights
	lb.AddServer(loadbalancer.ServerNode{Address: "127.0.0.1:8001", Weight: 9})
	lb.AddServer(loadbalancer.ServerNode{Address: "127.0.0.1:8002", Weight: 1})

	cntl := controller.New()

	// Select many times
	counts := make(map[string]int)
	for i := 0; i < 1000; i++ {
		server, err := lb.SelectServer(cntl)
		if err != nil {
			t.Fatalf("SelectServer failed: %v", err)
		}
		counts[server.Address]++
	}

	// Server with weight 9 should be selected ~9x more
	ratio := float64(counts["127.0.0.1:8001"]) / float64(counts["127.0.0.1:8002"])
	if ratio < 5 || ratio > 15 {
		t.Errorf("Expected ratio around 9, got %.2f", ratio)
	}
}

func TestConsistentHashLB(t *testing.T) {
	lb := loadbalancer.NewConsistentHashLB()

	// Add servers
	lb.AddServer(loadbalancer.ServerNode{Address: "127.0.0.1:8001", Weight: 1})
	lb.AddServer(loadbalancer.ServerNode{Address: "127.0.0.1:8002", Weight: 1})
	lb.AddServer(loadbalancer.ServerNode{Address: "127.0.0.1:8003", Weight: 1})

	// Same log ID should always select same server
	cntl := controller.New()
	cntl.SetLogID(12345)

	first, err := lb.SelectServer(cntl)
	if err != nil {
		t.Fatalf("SelectServer failed: %v", err)
	}

	for i := 0; i < 10; i++ {
		server, err := lb.SelectServer(cntl)
		if err != nil {
			t.Fatalf("SelectServer failed: %v", err)
		}
		if server.Address != first.Address {
			t.Error("Consistent hash should return same server for same key")
		}
	}

	// Different log ID may select different server
	cntl2 := controller.New()
	cntl2.SetLogID(67890)

	second, err := lb.SelectServer(cntl2)
	if err != nil {
		t.Fatalf("SelectServer failed: %v", err)
	}

	// They may or may not be different, but both should be valid
	if second.Address == "" {
		t.Error("Should return a valid server")
	}
}

func TestLocalityAwareLB(t *testing.T) {
	lb := loadbalancer.NewLocalityAwareLB()

	// Add servers including a local one
	lb.AddServer(loadbalancer.ServerNode{Address: "127.0.0.1:8001", Weight: 1})
	lb.AddServer(loadbalancer.ServerNode{Address: "192.168.1.100:8002", Weight: 1})

	cntl := controller.New()

	// Record success for local, failure for remote
	lb.Feedback("127.0.0.1:8001", true)
	lb.Feedback("192.168.1.100:8002", false)

	// Select many times, local should be preferred
	localCount := 0
	for i := 0; i < 100; i++ {
		server, err := lb.SelectServer(cntl)
		if err != nil {
			t.Fatalf("SelectServer failed: %v", err)
		}
		if server.Address == "127.0.0.1:8001" {
			localCount++
		}
	}

	// Local server should be selected more often
	if localCount < 50 {
		t.Errorf("Local server should be preferred, selected only %d times", localCount)
	}
}

func TestLBCreate(t *testing.T) {
	testCases := []struct {
		lbType options.LoadBalancerType
		name   string
	}{
		{options.LoadBalancerRoundRobin, "rr"},
		{options.LoadBalancerRandom, "random"},
		{options.LoadBalancerWeightedRoundRobin, "wrr"},
		{options.LoadBalancerWeightedRandom, "wr"},
		{options.LoadBalancerConsistentHash, "c_murmurhash"},
		{options.LoadBalancerLocalityAware, "la"},
	}

	for _, tc := range testCases {
		lb, err := loadbalancer.Create(tc.lbType)
		if err != nil {
			t.Errorf("Failed to create %s LB: %v", tc.name, err)
			continue
		}
		if lb.Name() != tc.name {
			t.Errorf("Expected name %s, got %s", tc.name, lb.Name())
		}
	}
}

func TestServerNode(t *testing.T) {
	node := loadbalancer.ServerNode{
		Address: "192.168.1.100:8080",
		Weight:  5,
		Tag:     "production",
	}

	if node.Host() != "192.168.1.100" {
		t.Errorf("Expected host 192.168.1.100, got %s", node.Host())
	}

	if node.Port() != 8080 {
		t.Errorf("Expected port 8080, got %d", node.Port())
	}
}

func TestLBAddRemoveServers(t *testing.T) {
	lb := loadbalancer.NewRoundRobinLB()

	// Add multiple servers at once
	servers := []loadbalancer.ServerNode{
		{Address: "127.0.0.1:8001", Weight: 1},
		{Address: "127.0.0.1:8002", Weight: 1},
		{Address: "127.0.0.1:8003", Weight: 1},
	}

	count := lb.AddServers(servers)
	if count != 3 {
		t.Errorf("Expected 3 servers added, got %d", count)
	}

	// Try to add duplicate
	count = lb.AddServers([]loadbalancer.ServerNode{{Address: "127.0.0.1:8001", Weight: 1}})
	if count != 0 {
		t.Errorf("Duplicate should not be added, got %d", count)
	}

	// Remove multiple servers
	count = lb.RemoveServers([]loadbalancer.ServerNode{
		{Address: "127.0.0.1:8001"},
		{Address: "127.0.0.1:8002"},
	})
	if count != 2 {
		t.Errorf("Expected 2 servers removed, got %d", count)
	}

	// Check remaining
	if lb.Weight() != 1 {
		t.Errorf("Expected weight 1, got %d", lb.Weight())
	}
}
