package test

import (
	"go-brpc/brpc/loadbalancer"
	"testing"
)

func TestWeightedRandomizedLoadBalancerBasic(t *testing.T) {
	lb := loadbalancer.NewWeightedRandomizedLoadBalancer()

	// Add servers with different weights
	lb.AddServer(1, 10)
	lb.AddServer(2, 20)
	lb.AddServer(3, 30)

	if lb.ServerCount() != 3 {
		t.Errorf("Expected 3 servers, got %d", lb.ServerCount())
	}

	expectedWeight := uint64(60)
	if lb.WeightSum() != expectedWeight {
		t.Errorf("Expected weight sum %d, got %d", expectedWeight, lb.WeightSum())
	}
}

func TestWeightedRandomizedLoadBalancerAddRemove(t *testing.T) {
	lb := loadbalancer.NewWeightedRandomizedLoadBalancer()

	// Add server
	if !lb.AddServer(1, 100) {
		t.Error("First add should succeed")
	}

	// Add same server should fail
	if lb.AddServer(1, 100) {
		t.Error("Adding duplicate should fail")
	}

	// Remove
	if !lb.RemoveServer(1) {
		t.Error("Remove should succeed")
	}

	// Remove again should fail
	if lb.RemoveServer(1) {
		t.Error("Remove non-existent should fail")
	}

	if lb.ServerCount() != 0 {
		t.Errorf("Expected 0 servers, got %d", lb.ServerCount())
	}
}

func TestWeightedRandomizedLoadBalancerSelect(t *testing.T) {
	lb := loadbalancer.NewWeightedRandomizedLoadBalancer()

	// Should fail with no servers
	_, err := lb.SelectServer()
	if err == nil {
		t.Error("Select should fail with no servers")
	}

	lb.AddServer(1, 50)
	lb.AddServer(2, 50)

	// Select should succeed
	counts := make(map[uint64]int)
	for i := 0; i < 1000; i++ {
		id, err := lb.SelectServer()
		if err != nil {
			t.Fatalf("Select failed: %v", err)
		}
		counts[id]++
	}

	// With equal weights, distribution should be roughly equal
	for id, count := range counts {
		if count < 300 || count > 700 {
			t.Errorf("Server %d selected %d times, expected ~500", id, count)
		}
	}
}

func TestWeightedRandomizedLoadBalancerWeightedDistribution(t *testing.T) {
	lb := loadbalancer.NewWeightedRandomizedLoadBalancer()

	// Add servers with 1:3 weight ratio
	lb.AddServer(1, 25)
	lb.AddServer(2, 75)

	counts := make(map[uint64]int)
	for i := 0; i < 10000; i++ {
		id, _ := lb.SelectServer()
		counts[id]++
	}

	// Server 2 should be selected ~3x more than server 1
	ratio := float64(counts[2]) / float64(counts[1])
	if ratio < 2.0 || ratio > 4.0 {
		t.Errorf("Expected ratio ~3, got %.2f (server1=%d, server2=%d)", 
			ratio, counts[1], counts[2])
	}
}

func TestWeightedRandomizedLoadBalancerBatch(t *testing.T) {
	lb := loadbalancer.NewWeightedRandomizedLoadBalancer()

	servers := []loadbalancer.WeightedRandomServer{
		{ID: 1, Weight: 10},
		{ID: 2, Weight: 20},
		{ID: 3, Weight: 30},
	}

	added := lb.AddServersInBatch(servers)
	if added != 3 {
		t.Errorf("Expected 3 added, got %d", added)
	}

	// Add duplicates
	added = lb.AddServersInBatch(servers)
	if added != 0 {
		t.Errorf("Expected 0 added for duplicates, got %d", added)
	}

	// Remove batch
	removed := lb.RemoveServersInBatch([]uint64{1, 2, 99})
	if removed != 2 {
		t.Errorf("Expected 2 removed, got %d", removed)
	}

	if lb.ServerCount() != 1 {
		t.Errorf("Expected 1 server, got %d", lb.ServerCount())
	}
}

func TestDynPartLoadBalancerBasic(t *testing.T) {
	lb := loadbalancer.NewDynPartLoadBalancer()

	lb.AddServer(1)
	lb.AddServer(2)
	lb.AddServer(3)

	if lb.ServerCount() != 3 {
		t.Errorf("Expected 3 servers, got %d", lb.ServerCount())
	}

	// Test round-robin selection
	counts := make(map[uint64]int)
	for i := 0; i < 9; i++ {
		id, _ := lb.SelectServer()
		counts[id]++
	}

	// Each server should be selected 3 times (round-robin)
	for id, count := range counts {
		if count != 3 {
			t.Errorf("Server %d selected %d times, expected 3", id, count)
		}
	}
}

func TestDynPartLoadBalancerSelectExcept(t *testing.T) {
	lb := loadbalancer.NewDynPartLoadBalancer()

	lb.AddServer(1)
	lb.AddServer(2)
	lb.AddServer(3)

	exclude := map[uint64]bool{1: true, 2: true}

	id, err := lb.SelectServerExcept(exclude)
	if err != nil {
		t.Fatalf("SelectExcept failed: %v", err)
	}
	if id != 3 {
		t.Errorf("Expected server 3, got %d", id)
	}

	// Exclude all
	exclude[3] = true
	_, err = lb.SelectServerExcept(exclude)
	if err == nil {
		t.Error("Should fail when all excluded")
	}
}

func TestDynPartLoadBalancerGetServers(t *testing.T) {
	lb := loadbalancer.NewDynPartLoadBalancer()

	lb.AddServer(1)
	lb.AddServer(2)

	servers := lb.GetServers()
	if len(servers) != 2 {
		t.Errorf("Expected 2 servers, got %d", len(servers))
	}

	// Modify returned slice shouldn't affect internal state
	servers[0] = 999
	internalServers := lb.GetServers()
	for _, s := range internalServers {
		if s == 999 {
			t.Error("Internal state was modified")
		}
	}
}
