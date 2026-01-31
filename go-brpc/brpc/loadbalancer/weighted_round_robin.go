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

package loadbalancer

import (
	"sync"
	"sync/atomic"
)

// WRRServer represents a server in weighted round robin
type WRRServer struct {
	Address string
	Weight  uint32
}

// WeightedRoundRobinLoadBalancer implements weighted round robin load balancing
type WeightedRoundRobinLoadBalancer struct {
	mu         sync.RWMutex
	servers    []WRRServer
	serverMap  map[string]int // address -> index
	weightSum  uint64
	position   atomic.Uint64
}

// NewWeightedRoundRobinLoadBalancer creates a new WeightedRoundRobinLoadBalancer
func NewWeightedRoundRobinLoadBalancer() *WeightedRoundRobinLoadBalancer {
	return &WeightedRoundRobinLoadBalancer{
		servers:   make([]WRRServer, 0),
		serverMap: make(map[string]int),
	}
}

// AddServer adds a server with weight
func (lb *WeightedRoundRobinLoadBalancer) AddServer(address string, weight uint32) bool {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	
	if _, exists := lb.serverMap[address]; exists {
		return false
	}
	
	lb.serverMap[address] = len(lb.servers)
	lb.servers = append(lb.servers, WRRServer{
		Address: address,
		Weight:  weight,
	})
	lb.weightSum += uint64(weight)
	
	return true
}

// RemoveServer removes a server
func (lb *WeightedRoundRobinLoadBalancer) RemoveServer(address string) bool {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	
	idx, exists := lb.serverMap[address]
	if !exists {
		return false
	}
	
	lb.weightSum -= uint64(lb.servers[idx].Weight)
	
	// Remove from slice
	lastIdx := len(lb.servers) - 1
	if idx != lastIdx {
		lb.servers[idx] = lb.servers[lastIdx]
		lb.serverMap[lb.servers[idx].Address] = idx
	}
	lb.servers = lb.servers[:lastIdx]
	delete(lb.serverMap, address)
	
	return true
}

// UpdateWeight updates server weight
func (lb *WeightedRoundRobinLoadBalancer) UpdateWeight(address string, weight uint32) bool {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	
	idx, exists := lb.serverMap[address]
	if !exists {
		return false
	}
	
	oldWeight := lb.servers[idx].Weight
	lb.servers[idx].Weight = weight
	lb.weightSum = lb.weightSum - uint64(oldWeight) + uint64(weight)
	
	return true
}

// SelectServer selects a server using weighted round robin
func (lb *WeightedRoundRobinLoadBalancer) SelectServer() (string, bool) {
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	
	if len(lb.servers) == 0 || lb.weightSum == 0 {
		return "", false
	}
	
	// Get current position and increment
	pos := lb.position.Add(1) - 1
	
	// Calculate stride within weight sum
	stride := pos % lb.weightSum
	
	// Find server at this stride
	var accumulated uint64
	for _, server := range lb.servers {
		accumulated += uint64(server.Weight)
		if stride < accumulated {
			return server.Address, true
		}
	}
	
	// Fallback to first server
	return lb.servers[0].Address, true
}

// Servers returns all servers
func (lb *WeightedRoundRobinLoadBalancer) Servers() []WRRServer {
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	
	result := make([]WRRServer, len(lb.servers))
	copy(result, lb.servers)
	return result
}

// ServerCount returns the number of servers
func (lb *WeightedRoundRobinLoadBalancer) ServerCount() int {
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	return len(lb.servers)
}

// WeightSum returns the total weight
func (lb *WeightedRoundRobinLoadBalancer) WeightSum() uint64 {
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	return lb.weightSum
}

// SmoothWeightedRoundRobin implements nginx-style smooth weighted round robin
type SmoothWeightedRoundRobin struct {
	mu      sync.Mutex
	servers []*smoothWRRServer
}

type smoothWRRServer struct {
	address       string
	weight        int
	currentWeight int
}

// NewSmoothWeightedRoundRobin creates a new SmoothWeightedRoundRobin
func NewSmoothWeightedRoundRobin() *SmoothWeightedRoundRobin {
	return &SmoothWeightedRoundRobin{
		servers: make([]*smoothWRRServer, 0),
	}
}

// AddServer adds a server with weight
func (lb *SmoothWeightedRoundRobin) AddServer(address string, weight int) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	
	lb.servers = append(lb.servers, &smoothWRRServer{
		address:       address,
		weight:        weight,
		currentWeight: 0,
	})
}

// RemoveServer removes a server
func (lb *SmoothWeightedRoundRobin) RemoveServer(address string) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	
	for i, s := range lb.servers {
		if s.address == address {
			lb.servers = append(lb.servers[:i], lb.servers[i+1:]...)
			return
		}
	}
}

// SelectServer selects a server using smooth weighted round robin
// This algorithm provides better distribution than simple weighted round robin
func (lb *SmoothWeightedRoundRobin) SelectServer() (string, bool) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	
	if len(lb.servers) == 0 {
		return "", false
	}
	
	// Calculate total weight
	totalWeight := 0
	for _, s := range lb.servers {
		totalWeight += s.weight
	}
	
	if totalWeight == 0 {
		return lb.servers[0].address, true
	}
	
	// Find server with max current weight
	var best *smoothWRRServer
	for _, s := range lb.servers {
		s.currentWeight += s.weight
		if best == nil || s.currentWeight > best.currentWeight {
			best = s
		}
	}
	
	// Decrease selected server's current weight
	best.currentWeight -= totalWeight
	
	return best.address, true
}

// Servers returns all server addresses
func (lb *SmoothWeightedRoundRobin) Servers() []string {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	
	addresses := make([]string, len(lb.servers))
	for i, s := range lb.servers {
		addresses[i] = s.address
	}
	return addresses
}

// DynamicWeightedLoadBalancer adjusts weights based on response time
type DynamicWeightedLoadBalancer struct {
	mu              sync.RWMutex
	servers         map[string]*dynamicServer
	baseWeight      int
	adjustInterval  int64 // nanoseconds
}

type dynamicServer struct {
	address       string
	baseWeight    int
	currentWeight int
	avgLatency    int64
	requestCount  int64
	lastAdjust    int64
}

// NewDynamicWeightedLoadBalancer creates a new DynamicWeightedLoadBalancer
func NewDynamicWeightedLoadBalancer(baseWeight int) *DynamicWeightedLoadBalancer {
	return &DynamicWeightedLoadBalancer{
		servers:        make(map[string]*dynamicServer),
		baseWeight:     baseWeight,
		adjustInterval: 1e9, // 1 second
	}
}

// AddServer adds a server
func (lb *DynamicWeightedLoadBalancer) AddServer(address string) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	
	lb.servers[address] = &dynamicServer{
		address:       address,
		baseWeight:    lb.baseWeight,
		currentWeight: lb.baseWeight,
	}
}

// RemoveServer removes a server
func (lb *DynamicWeightedLoadBalancer) RemoveServer(address string) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	delete(lb.servers, address)
}

// SelectServer selects a server
func (lb *DynamicWeightedLoadBalancer) SelectServer() (string, bool) {
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	
	if len(lb.servers) == 0 {
		return "", false
	}
	
	// Find server with max current weight
	var best *dynamicServer
	totalWeight := 0
	
	for _, s := range lb.servers {
		totalWeight += s.currentWeight
		s.currentWeight += s.baseWeight
		if best == nil || s.currentWeight > best.currentWeight {
			best = s
		}
	}
	
	if best == nil {
		for _, s := range lb.servers {
			return s.address, true
		}
	}
	
	best.currentWeight -= totalWeight
	return best.address, true
}

// Feedback updates server statistics
func (lb *DynamicWeightedLoadBalancer) Feedback(address string, latencyUs int64) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	
	server, exists := lb.servers[address]
	if !exists {
		return
	}
	
	server.requestCount++
	if server.avgLatency == 0 {
		server.avgLatency = latencyUs
	} else {
		server.avgLatency = (server.avgLatency*7 + latencyUs) / 8
	}
	
	// Adjust weight based on latency
	// Lower latency = higher weight
	if server.avgLatency > 0 {
		// Inverse relationship: weight = baseWeight * (1000000 / avgLatency)
		// Capped to reasonable range
		newWeight := int(int64(server.baseWeight) * 1000000 / server.avgLatency)
		if newWeight < 1 {
			newWeight = 1
		}
		if newWeight > server.baseWeight*10 {
			newWeight = server.baseWeight * 10
		}
		server.baseWeight = newWeight
	}
}
