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

// Package loadbalancer provides load balancing implementations
package loadbalancer

import (
	"errors"
	"fmt"
	"hash/crc32"
	"math/rand"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/brpc/go-brpc/brpc/controller"
	"github.com/apache/brpc/go-brpc/brpc/options"
	"github.com/spaolacci/murmur3"
)

// ServerNode represents a server node
type ServerNode struct {
	Address string
	Weight  int
	Tag     string
	healthy bool
}

// Host returns the host part of the address
func (s *ServerNode) Host() string {
	host, _, _ := net.SplitHostPort(s.Address)
	return host
}

// Port returns the port of the address
func (s *ServerNode) Port() int {
	_, portStr, _ := net.SplitHostPort(s.Address)
	port, _ := strconv.Atoi(portStr)
	return port
}

// LoadBalancer defines the interface for load balancers
type LoadBalancer interface {
	// AddServer adds a server
	AddServer(server ServerNode) bool
	// RemoveServer removes a server
	RemoveServer(server ServerNode) bool
	// AddServers adds multiple servers
	AddServers(servers []ServerNode) int
	// RemoveServers removes multiple servers
	RemoveServers(servers []ServerNode) int
	// SelectServer selects a server for the request
	SelectServer(cntl *controller.Controller) (*ServerNode, error)
	// Feedback provides feedback about a server
	Feedback(addr string, success bool)
	// Weight returns the total weight
	Weight() int
	// Name returns the name of the load balancer
	Name() string
}

// Create creates a load balancer by type
func Create(lbType options.LoadBalancerType) (LoadBalancer, error) {
	switch lbType {
	case options.LoadBalancerRoundRobin:
		return NewRoundRobinLB(), nil
	case options.LoadBalancerRandom:
		return NewRandomLB(), nil
	case options.LoadBalancerWeightedRoundRobin:
		return NewWeightedRoundRobinLB(), nil
	case options.LoadBalancerWeightedRandom:
		return NewWeightedRandomLB(), nil
	case options.LoadBalancerConsistentHash:
		return NewConsistentHashLB(), nil
	case options.LoadBalancerLocalityAware:
		return NewLocalityAwareLB(), nil
	default:
		return NewRoundRobinLB(), nil
	}
}

// BaseLoadBalancer provides common functionality
type BaseLoadBalancer struct {
	mu      sync.RWMutex
	servers []ServerNode
	name    string
}

// AddServer adds a server
func (lb *BaseLoadBalancer) AddServer(server ServerNode) bool {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	for _, s := range lb.servers {
		if s.Address == server.Address {
			return false
		}
	}
	server.healthy = true
	lb.servers = append(lb.servers, server)
	return true
}

// RemoveServer removes a server
func (lb *BaseLoadBalancer) RemoveServer(server ServerNode) bool {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	for i, s := range lb.servers {
		if s.Address == server.Address {
			lb.servers = append(lb.servers[:i], lb.servers[i+1:]...)
			return true
		}
	}
	return false
}

// AddServers adds multiple servers
func (lb *BaseLoadBalancer) AddServers(servers []ServerNode) int {
	count := 0
	for _, s := range servers {
		if lb.AddServer(s) {
			count++
		}
	}
	return count
}

// RemoveServers removes multiple servers
func (lb *BaseLoadBalancer) RemoveServers(servers []ServerNode) int {
	count := 0
	for _, s := range servers {
		if lb.RemoveServer(s) {
			count++
		}
	}
	return count
}

// Weight returns the total weight
func (lb *BaseLoadBalancer) Weight() int {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	weight := 0
	for _, s := range lb.servers {
		if s.healthy {
			weight += s.Weight
			if s.Weight == 0 {
				weight++ // Default weight is 1
			}
		}
	}
	return weight
}

// Name returns the name
func (lb *BaseLoadBalancer) Name() string {
	return lb.name
}

// Feedback provides feedback about a server
func (lb *BaseLoadBalancer) Feedback(addr string, success bool) {
	// Default implementation does nothing
}

// getHealthyServers returns healthy servers
func (lb *BaseLoadBalancer) getHealthyServers() []ServerNode {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	healthy := make([]ServerNode, 0, len(lb.servers))
	for _, s := range lb.servers {
		if s.healthy {
			healthy = append(healthy, s)
		}
	}
	return healthy
}

// RoundRobinLB implements round-robin load balancing
type RoundRobinLB struct {
	BaseLoadBalancer
	counter uint64
}

// NewRoundRobinLB creates a new RoundRobinLB
func NewRoundRobinLB() *RoundRobinLB {
	return &RoundRobinLB{
		BaseLoadBalancer: BaseLoadBalancer{name: "rr"},
	}
}

// SelectServer selects a server using round-robin
func (lb *RoundRobinLB) SelectServer(cntl *controller.Controller) (*ServerNode, error) {
	servers := lb.getHealthyServers()
	if len(servers) == 0 {
		return nil, errors.New("no available servers")
	}

	idx := atomic.AddUint64(&lb.counter, 1) % uint64(len(servers))
	return &servers[idx], nil
}

// RandomLB implements random load balancing
type RandomLB struct {
	BaseLoadBalancer
	rng *rand.Rand
}

// NewRandomLB creates a new RandomLB
func NewRandomLB() *RandomLB {
	return &RandomLB{
		BaseLoadBalancer: BaseLoadBalancer{name: "random"},
		rng:              rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// SelectServer selects a server randomly
func (lb *RandomLB) SelectServer(cntl *controller.Controller) (*ServerNode, error) {
	servers := lb.getHealthyServers()
	if len(servers) == 0 {
		return nil, errors.New("no available servers")
	}

	lb.mu.Lock()
	idx := lb.rng.Intn(len(servers))
	lb.mu.Unlock()

	return &servers[idx], nil
}

// WeightedRoundRobinLB implements weighted round-robin load balancing
type WeightedRoundRobinLB struct {
	BaseLoadBalancer
	currentIdx    int
	currentWeight int
	maxWeight     int
	gcdWeight     int
}

// NewWeightedRoundRobinLB creates a new WeightedRoundRobinLB
func NewWeightedRoundRobinLB() *WeightedRoundRobinLB {
	return &WeightedRoundRobinLB{
		BaseLoadBalancer: BaseLoadBalancer{name: "wrr"},
		currentIdx:       -1,
		currentWeight:    0,
	}
}

// AddServer adds a server and updates weight calculations
func (lb *WeightedRoundRobinLB) AddServer(server ServerNode) bool {
	result := lb.BaseLoadBalancer.AddServer(server)
	if result {
		lb.updateWeights()
	}
	return result
}

// RemoveServer removes a server and updates weight calculations
func (lb *WeightedRoundRobinLB) RemoveServer(server ServerNode) bool {
	result := lb.BaseLoadBalancer.RemoveServer(server)
	if result {
		lb.updateWeights()
	}
	return result
}

func (lb *WeightedRoundRobinLB) updateWeights() {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	if len(lb.servers) == 0 {
		lb.maxWeight = 0
		lb.gcdWeight = 0
		return
	}

	weights := make([]int, len(lb.servers))
	for i, s := range lb.servers {
		weights[i] = s.Weight
		if weights[i] == 0 {
			weights[i] = 1
		}
	}

	lb.maxWeight = weights[0]
	lb.gcdWeight = weights[0]
	for i := 1; i < len(weights); i++ {
		if weights[i] > lb.maxWeight {
			lb.maxWeight = weights[i]
		}
		lb.gcdWeight = gcd(lb.gcdWeight, weights[i])
	}
}

func gcd(a, b int) int {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// SelectServer selects a server using weighted round-robin
func (lb *WeightedRoundRobinLB) SelectServer(cntl *controller.Controller) (*ServerNode, error) {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	if len(lb.servers) == 0 {
		return nil, errors.New("no available servers")
	}

	for {
		lb.currentIdx = (lb.currentIdx + 1) % len(lb.servers)
		if lb.currentIdx == 0 {
			lb.currentWeight -= lb.gcdWeight
			if lb.currentWeight <= 0 {
				lb.currentWeight = lb.maxWeight
			}
		}

		server := &lb.servers[lb.currentIdx]
		weight := server.Weight
		if weight == 0 {
			weight = 1
		}

		if server.healthy && weight >= lb.currentWeight {
			return server, nil
		}
	}
}

// WeightedRandomLB implements weighted random load balancing
type WeightedRandomLB struct {
	BaseLoadBalancer
	rng *rand.Rand
}

// NewWeightedRandomLB creates a new WeightedRandomLB
func NewWeightedRandomLB() *WeightedRandomLB {
	return &WeightedRandomLB{
		BaseLoadBalancer: BaseLoadBalancer{name: "wr"},
		rng:              rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// SelectServer selects a server using weighted random
func (lb *WeightedRandomLB) SelectServer(cntl *controller.Controller) (*ServerNode, error) {
	servers := lb.getHealthyServers()
	if len(servers) == 0 {
		return nil, errors.New("no available servers")
	}

	totalWeight := 0
	for _, s := range servers {
		weight := s.Weight
		if weight == 0 {
			weight = 1
		}
		totalWeight += weight
	}

	lb.mu.Lock()
	target := lb.rng.Intn(totalWeight)
	lb.mu.Unlock()

	cumWeight := 0
	for i := range servers {
		weight := servers[i].Weight
		if weight == 0 {
			weight = 1
		}
		cumWeight += weight
		if cumWeight > target {
			return &servers[i], nil
		}
	}

	return &servers[len(servers)-1], nil
}

// ConsistentHashLB implements consistent hashing load balancing
type ConsistentHashLB struct {
	BaseLoadBalancer
	ring         []hashNode
	replicas     int
	hashFunc     func([]byte) uint32
}

type hashNode struct {
	hash   uint32
	server *ServerNode
}

// NewConsistentHashLB creates a new ConsistentHashLB
func NewConsistentHashLB() *ConsistentHashLB {
	return &ConsistentHashLB{
		BaseLoadBalancer: BaseLoadBalancer{name: "c_murmurhash"},
		replicas:         150, // Virtual nodes per server
		hashFunc:         murmur3Hash,
	}
}

func murmur3Hash(data []byte) uint32 {
	return murmur3.Sum32(data)
}

func crc32Hash(data []byte) uint32 {
	return crc32.ChecksumIEEE(data)
}

// AddServer adds a server to the hash ring
func (lb *ConsistentHashLB) AddServer(server ServerNode) bool {
	if !lb.BaseLoadBalancer.AddServer(server) {
		return false
	}
	lb.rebuildRing()
	return true
}

// RemoveServer removes a server from the hash ring
func (lb *ConsistentHashLB) RemoveServer(server ServerNode) bool {
	if !lb.BaseLoadBalancer.RemoveServer(server) {
		return false
	}
	lb.rebuildRing()
	return true
}

func (lb *ConsistentHashLB) rebuildRing() {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	lb.ring = make([]hashNode, 0, len(lb.servers)*lb.replicas)

	for i := range lb.servers {
		server := &lb.servers[i]
		for j := 0; j < lb.replicas; j++ {
			key := fmt.Sprintf("%s#%d", server.Address, j)
			hash := lb.hashFunc([]byte(key))
			lb.ring = append(lb.ring, hashNode{hash: hash, server: server})
		}
	}

	// Sort ring by hash
	for i := 0; i < len(lb.ring)-1; i++ {
		for j := i + 1; j < len(lb.ring); j++ {
			if lb.ring[j].hash < lb.ring[i].hash {
				lb.ring[i], lb.ring[j] = lb.ring[j], lb.ring[i]
			}
		}
	}
}

// SelectServer selects a server using consistent hashing
func (lb *ConsistentHashLB) SelectServer(cntl *controller.Controller) (*ServerNode, error) {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	if len(lb.ring) == 0 {
		return nil, errors.New("no available servers")
	}

	// Get hash key from controller
	var key []byte
	if cntl.HasLogID() {
		key = []byte(strconv.FormatUint(cntl.LogID(), 10))
	} else {
		// Use remote address as key
		if addr := cntl.RemoteAddr(); addr != nil {
			key = []byte(addr.String())
		} else {
			key = []byte(strconv.FormatInt(time.Now().UnixNano(), 10))
		}
	}

	hash := lb.hashFunc(key)

	// Binary search for the first node with hash >= target
	low, high := 0, len(lb.ring)
	for low < high {
		mid := (low + high) / 2
		if lb.ring[mid].hash < hash {
			low = mid + 1
		} else {
			high = mid
		}
	}

	// Wrap around if necessary
	if low >= len(lb.ring) {
		low = 0
	}

	// Find first healthy server
	for i := 0; i < len(lb.ring); i++ {
		idx := (low + i) % len(lb.ring)
		if lb.ring[idx].server.healthy {
			return lb.ring[idx].server, nil
		}
	}

	return nil, errors.New("no healthy servers")
}

// LocalityAwareLB implements locality-aware load balancing
type LocalityAwareLB struct {
	BaseLoadBalancer
	localAddr string
	latencies map[string]time.Duration
}

// NewLocalityAwareLB creates a new LocalityAwareLB
func NewLocalityAwareLB() *LocalityAwareLB {
	return &LocalityAwareLB{
		BaseLoadBalancer: BaseLoadBalancer{name: "la"},
		latencies:        make(map[string]time.Duration),
	}
}

// SelectServer selects a server based on locality
func (lb *LocalityAwareLB) SelectServer(cntl *controller.Controller) (*ServerNode, error) {
	servers := lb.getHealthyServers()
	if len(servers) == 0 {
		return nil, errors.New("no available servers")
	}

	lb.mu.RLock()
	defer lb.mu.RUnlock()

	// Find server with lowest latency
	var best *ServerNode
	bestLatency := time.Duration(1<<63 - 1)

	for i := range servers {
		s := &servers[i]
		latency, ok := lb.latencies[s.Address]
		if !ok {
			latency = time.Millisecond // Default latency
		}

		// Prefer local servers
		if lb.isLocal(s.Address) {
			latency = latency / 10
		}

		if latency < bestLatency {
			bestLatency = latency
			best = s
		}
	}

	if best == nil {
		return &servers[0], nil
	}
	return best, nil
}

// Feedback records latency information
func (lb *LocalityAwareLB) Feedback(addr string, success bool) {
	// In a real implementation, we would track actual latencies
	// For now, just track success/failure
	lb.mu.Lock()
	defer lb.mu.Unlock()

	latency, ok := lb.latencies[addr]
	if !ok {
		latency = time.Millisecond
	}

	if success {
		// Decrease estimated latency on success
		latency = latency * 9 / 10
	} else {
		// Increase estimated latency on failure
		latency = latency * 11 / 10
	}

	lb.latencies[addr] = latency
}

func (lb *LocalityAwareLB) isLocal(addr string) bool {
	host, _, _ := net.SplitHostPort(addr)
	return strings.HasPrefix(host, "127.") || host == "localhost" || host == "::1"
}
