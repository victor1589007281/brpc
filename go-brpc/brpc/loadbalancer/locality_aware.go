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
	"container/heap"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// LocalityAwareConfig contains configuration for LocalityAwareLoadBalancer
type LocalityAwareConfig struct {
	MinWeight          int64
	PunishInflightRatio float64
	HoldSeconds        int
}

// DefaultLocalityAwareConfig returns default configuration
func DefaultLocalityAwareConfig() *LocalityAwareConfig {
	return &LocalityAwareConfig{
		MinWeight:          1,
		PunishInflightRatio: 1.5,
		HoldSeconds:        30,
	}
}

// ServerWeight tracks the weight of a server based on latency
type ServerWeight struct {
	mu           sync.Mutex
	baseWeight   int64
	weight       int64
	avgLatency   int64 // in microseconds
	inflightSum  int64
	inflightCount int32
	lastUpdateTime int64
	disabled     bool
}

// NewServerWeight creates a new ServerWeight
func NewServerWeight(initialWeight int64) *ServerWeight {
	return &ServerWeight{
		baseWeight: initialWeight,
		weight:     initialWeight,
	}
}

// GetWeight returns the current weight
func (sw *ServerWeight) GetWeight() int64 {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	return sw.weight
}

// AddInflight adds an inflight request
func (sw *ServerWeight) AddInflight(beginTime int64) {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	sw.inflightSum += beginTime
	sw.inflightCount++
}

// RemoveInflight removes an inflight request and updates weight
func (sw *ServerWeight) RemoveInflight(latencyUs int64, punishRatio float64, minWeight int64) {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	
	if sw.inflightCount > 0 {
		sw.inflightCount--
	}
	
	// Update average latency with exponential moving average
	if sw.avgLatency == 0 {
		sw.avgLatency = latencyUs
	} else {
		sw.avgLatency = (sw.avgLatency*7 + latencyUs) / 8
	}
	
	// Recalculate weight
	sw.recalculateWeight(punishRatio, minWeight)
}

func (sw *ServerWeight) recalculateWeight(punishRatio float64, minWeight int64) {
	newWeight := sw.baseWeight
	
	if sw.inflightCount > 0 && sw.avgLatency > 0 {
		punishLatency := int64(float64(sw.avgLatency) * punishRatio)
		now := time.Now().UnixMicro()
		avgInflightTime := (now*int64(sw.inflightCount) - sw.inflightSum) / int64(sw.inflightCount)
		
		if avgInflightTime >= punishLatency {
			newWeight = newWeight * punishLatency / avgInflightTime
		}
	}
	
	if newWeight < minWeight {
		newWeight = minWeight
	}
	
	sw.weight = newWeight
}

// Disable disables this server
func (sw *ServerWeight) Disable() {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	sw.disabled = true
	sw.weight = 0
}

// Enable enables this server
func (sw *ServerWeight) Enable() {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	sw.disabled = false
	sw.weight = sw.baseWeight
}

// IsDisabled returns if the server is disabled
func (sw *ServerWeight) IsDisabled() bool {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	return sw.disabled
}

// LocalityAwareServer represents a server in the load balancer
type LocalityAwareServer struct {
	Address string
	Weight  *ServerWeight
	Index   int
}

// LocalityAwareLoadBalancer implements locality-aware load balancing
// It sends requests to servers with lowest expected latencies
type LocalityAwareLoadBalancer struct {
	mu           sync.RWMutex
	servers      []*LocalityAwareServer
	serverMap    map[string]*LocalityAwareServer
	totalWeight  atomic.Int64
	config       *LocalityAwareConfig
}

// NewLocalityAwareLoadBalancer creates a new LocalityAwareLoadBalancer
func NewLocalityAwareLoadBalancer(config *LocalityAwareConfig) *LocalityAwareLoadBalancer {
	if config == nil {
		config = DefaultLocalityAwareConfig()
	}
	return &LocalityAwareLoadBalancer{
		servers:   make([]*LocalityAwareServer, 0),
		serverMap: make(map[string]*LocalityAwareServer),
		config:    config,
	}
}

// AddServer adds a server
func (lb *LocalityAwareLoadBalancer) AddServer(address string, weight int64) bool {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	
	if _, exists := lb.serverMap[address]; exists {
		return false
	}
	
	server := &LocalityAwareServer{
		Address: address,
		Weight:  NewServerWeight(weight),
		Index:   len(lb.servers),
	}
	
	lb.servers = append(lb.servers, server)
	lb.serverMap[address] = server
	lb.totalWeight.Add(weight)
	
	return true
}

// RemoveServer removes a server
func (lb *LocalityAwareLoadBalancer) RemoveServer(address string) bool {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	
	server, exists := lb.serverMap[address]
	if !exists {
		return false
	}
	
	// Remove from slice
	lastIdx := len(lb.servers) - 1
	if server.Index != lastIdx {
		lb.servers[server.Index] = lb.servers[lastIdx]
		lb.servers[server.Index].Index = server.Index
	}
	lb.servers = lb.servers[:lastIdx]
	
	delete(lb.serverMap, address)
	lb.totalWeight.Add(-server.Weight.GetWeight())
	
	return true
}

// SelectServer selects a server based on weight
func (lb *LocalityAwareLoadBalancer) SelectServer() (string, bool) {
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	
	if len(lb.servers) == 0 {
		return "", false
	}
	
	total := lb.totalWeight.Load()
	if total <= 0 {
		// Fallback to random selection
		idx := rand.Intn(len(lb.servers))
		return lb.servers[idx].Address, true
	}
	
	// Weighted random selection
	dice := rand.Int63n(total)
	var accumulated int64
	
	for _, server := range lb.servers {
		if server.Weight.IsDisabled() {
			continue
		}
		weight := server.Weight.GetWeight()
		accumulated += weight
		if dice < accumulated {
			// Record inflight
			server.Weight.AddInflight(time.Now().UnixMicro())
			return server.Address, true
		}
	}
	
	// Fallback
	for _, server := range lb.servers {
		if !server.Weight.IsDisabled() {
			return server.Address, true
		}
	}
	
	return "", false
}

// Feedback provides latency feedback for a server
func (lb *LocalityAwareLoadBalancer) Feedback(address string, latencyUs int64, success bool) {
	lb.mu.RLock()
	server, exists := lb.serverMap[address]
	lb.mu.RUnlock()
	
	if !exists {
		return
	}
	
	oldWeight := server.Weight.GetWeight()
	server.Weight.RemoveInflight(latencyUs, lb.config.PunishInflightRatio, lb.config.MinWeight)
	newWeight := server.Weight.GetWeight()
	
	lb.totalWeight.Add(newWeight - oldWeight)
}

// Servers returns all server addresses
func (lb *LocalityAwareLoadBalancer) Servers() []string {
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	
	addresses := make([]string, len(lb.servers))
	for i, s := range lb.servers {
		addresses[i] = s.Address
	}
	return addresses
}

// ServerCount returns the number of servers
func (lb *LocalityAwareLoadBalancer) ServerCount() int {
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	return len(lb.servers)
}

// WeightedServer is used for heap-based selection
type WeightedServer struct {
	Address  string
	Weight   int64
	Latency  int64
	Index    int
}

// WeightedServerHeap is a min-heap based on expected latency
type WeightedServerHeap []*WeightedServer

func (h WeightedServerHeap) Len() int           { return len(h) }
func (h WeightedServerHeap) Less(i, j int) bool { return h[i].Latency < h[j].Latency }
func (h WeightedServerHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].Index = i
	h[j].Index = j
}

func (h *WeightedServerHeap) Push(x interface{}) {
	n := len(*h)
	item := x.(*WeightedServer)
	item.Index = n
	*h = append(*h, item)
}

func (h *WeightedServerHeap) Pop() interface{} {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.Index = -1
	*h = old[0 : n-1]
	return item
}

// LatencyAwareLoadBalancer is a simpler latency-aware load balancer using heap
type LatencyAwareLoadBalancer struct {
	mu          sync.RWMutex
	servers     WeightedServerHeap
	serverMap   map[string]*WeightedServer
}

// NewLatencyAwareLoadBalancer creates a new LatencyAwareLoadBalancer
func NewLatencyAwareLoadBalancer() *LatencyAwareLoadBalancer {
	lb := &LatencyAwareLoadBalancer{
		servers:   make(WeightedServerHeap, 0),
		serverMap: make(map[string]*WeightedServer),
	}
	heap.Init(&lb.servers)
	return lb
}

// AddServer adds a server with initial latency
func (lb *LatencyAwareLoadBalancer) AddServer(address string, initialLatency int64) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	
	if _, exists := lb.serverMap[address]; exists {
		return
	}
	
	server := &WeightedServer{
		Address: address,
		Latency: initialLatency,
	}
	
	heap.Push(&lb.servers, server)
	lb.serverMap[address] = server
}

// RemoveServer removes a server
func (lb *LatencyAwareLoadBalancer) RemoveServer(address string) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	
	server, exists := lb.serverMap[address]
	if !exists {
		return
	}
	
	heap.Remove(&lb.servers, server.Index)
	delete(lb.serverMap, address)
}

// SelectServer selects the server with lowest latency
func (lb *LatencyAwareLoadBalancer) SelectServer() (string, bool) {
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	
	if len(lb.servers) == 0 {
		return "", false
	}
	
	return lb.servers[0].Address, true
}

// UpdateLatency updates server latency
func (lb *LatencyAwareLoadBalancer) UpdateLatency(address string, latencyUs int64) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	
	server, exists := lb.serverMap[address]
	if !exists {
		return
	}
	
	// Exponential moving average
	server.Latency = (server.Latency*7 + latencyUs) / 8
	heap.Fix(&lb.servers, server.Index)
}
