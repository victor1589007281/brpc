// Package loadbalancer provides load balancing implementations.
// This file implements WeightedRandomizedLoadBalancer.
package loadbalancer

import (
	"fmt"
	"math/rand"
	"sync"
)

// WeightedRandomServer represents a server with weight information.
type WeightedRandomServer struct {
	ID               uint64
	Weight           uint32
	CurrentWeightSum uint64
}

// WeightedRandomizedLoadBalancer selects servers based on their assigned weights randomly.
type WeightedRandomizedLoadBalancer struct {
	mu         sync.RWMutex
	servers    []WeightedRandomServer
	serverMap  map[uint64]int // maps server ID to index in servers slice
	weightSum  uint64
	rand       *rand.Rand
}

// NewWeightedRandomizedLoadBalancer creates a new weighted randomized load balancer.
func NewWeightedRandomizedLoadBalancer() *WeightedRandomizedLoadBalancer {
	return &WeightedRandomizedLoadBalancer{
		serverMap: make(map[uint64]int),
		rand:      rand.New(rand.NewSource(rand.Int63())),
	}
}

// AddServer adds a server with the given weight.
func (lb *WeightedRandomizedLoadBalancer) AddServer(id uint64, weight uint32) bool {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	if _, exists := lb.serverMap[id]; exists {
		return false
	}

	lb.weightSum += uint64(weight)
	server := WeightedRandomServer{
		ID:               id,
		Weight:           weight,
		CurrentWeightSum: lb.weightSum,
	}
	lb.servers = append(lb.servers, server)
	lb.serverMap[id] = len(lb.servers) - 1

	return true
}

// RemoveServer removes a server.
func (lb *WeightedRandomizedLoadBalancer) RemoveServer(id uint64) bool {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	idx, exists := lb.serverMap[id]
	if !exists {
		return false
	}

	// Update weight sum
	lb.weightSum -= uint64(lb.servers[idx].Weight)

	// Remove from slice and map
	lastIdx := len(lb.servers) - 1
	if idx != lastIdx {
		// Move last element to the removed position
		lb.servers[idx] = lb.servers[lastIdx]
		lb.serverMap[lb.servers[idx].ID] = idx
	}
	lb.servers = lb.servers[:lastIdx]
	delete(lb.serverMap, id)

	// Recalculate current weight sums
	lb.recalculateWeightSums()

	return true
}

// AddServersInBatch adds multiple servers.
func (lb *WeightedRandomizedLoadBalancer) AddServersInBatch(servers []WeightedRandomServer) int {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	added := 0
	for _, s := range servers {
		if _, exists := lb.serverMap[s.ID]; exists {
			continue
		}

		lb.weightSum += uint64(s.Weight)
		server := WeightedRandomServer{
			ID:               s.ID,
			Weight:           s.Weight,
			CurrentWeightSum: lb.weightSum,
		}
		lb.servers = append(lb.servers, server)
		lb.serverMap[s.ID] = len(lb.servers) - 1
		added++
	}

	return added
}

// RemoveServersInBatch removes multiple servers.
func (lb *WeightedRandomizedLoadBalancer) RemoveServersInBatch(ids []uint64) int {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	removed := 0
	for _, id := range ids {
		idx, exists := lb.serverMap[id]
		if !exists {
			continue
		}

		lb.weightSum -= uint64(lb.servers[idx].Weight)

		lastIdx := len(lb.servers) - 1
		if idx != lastIdx {
			lb.servers[idx] = lb.servers[lastIdx]
			lb.serverMap[lb.servers[idx].ID] = idx
		}
		lb.servers = lb.servers[:lastIdx]
		delete(lb.serverMap, id)
		removed++
	}

	if removed > 0 {
		lb.recalculateWeightSums()
	}

	return removed
}

func (lb *WeightedRandomizedLoadBalancer) recalculateWeightSums() {
	var sum uint64
	for i := range lb.servers {
		sum += uint64(lb.servers[i].Weight)
		lb.servers[i].CurrentWeightSum = sum
	}
	lb.weightSum = sum
}

// SelectServer selects a server based on weighted random selection.
func (lb *WeightedRandomizedLoadBalancer) SelectServer() (uint64, error) {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	if len(lb.servers) == 0 {
		return 0, ErrNoServer
	}

	if lb.weightSum == 0 {
		// All weights are 0, use simple random
		idx := lb.rand.Intn(len(lb.servers))
		return lb.servers[idx].ID, nil
	}

	// Generate random number in range [0, weightSum)
	r := uint64(lb.rand.Int63n(int64(lb.weightSum)))

	// Binary search for the server
	left, right := 0, len(lb.servers)-1
	for left < right {
		mid := (left + right) / 2
		if lb.servers[mid].CurrentWeightSum <= r {
			left = mid + 1
		} else {
			right = mid
		}
	}

	return lb.servers[left].ID, nil
}

// ServerCount returns the number of servers.
func (lb *WeightedRandomizedLoadBalancer) ServerCount() int {
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	return len(lb.servers)
}

// WeightSum returns the total weight.
func (lb *WeightedRandomizedLoadBalancer) WeightSum() uint64 {
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	return lb.weightSum
}

// Describe returns a description of the load balancer.
func (lb *WeightedRandomizedLoadBalancer) Describe() string {
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	return fmt.Sprintf("WeightedRandomizedLoadBalancer{servers=%d, total_weight=%d}",
		len(lb.servers), lb.weightSum)
}

// New creates a new instance of this load balancer.
func (lb *WeightedRandomizedLoadBalancer) New() LoadBalancer {
	return NewWeightedRandomizedLoadBalancer()
}

// Destroy cleans up resources.
func (lb *WeightedRandomizedLoadBalancer) Destroy() {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	lb.servers = nil
	lb.serverMap = make(map[uint64]int)
	lb.weightSum = 0
}
