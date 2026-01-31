// Package loadbalancer provides load balancing implementations.
// This file implements DynPartLoadBalancer for dynamic partition channels.
package loadbalancer

import (
	"fmt"
	"sync"
	"sync/atomic"
)

// DynPartLoadBalancer is a load balancer for dynamic partition channels.
// It implements round-robin selection across partitions.
type DynPartLoadBalancer struct {
	mu        sync.RWMutex
	servers   []uint64
	serverMap map[uint64]int
	counter   uint64
}

// NewDynPartLoadBalancer creates a new dynamic partition load balancer.
func NewDynPartLoadBalancer() *DynPartLoadBalancer {
	return &DynPartLoadBalancer{
		serverMap: make(map[uint64]int),
	}
}

// AddServer adds a server (partition channel).
func (lb *DynPartLoadBalancer) AddServer(id uint64) bool {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	if _, exists := lb.serverMap[id]; exists {
		return false
	}

	lb.servers = append(lb.servers, id)
	lb.serverMap[id] = len(lb.servers) - 1
	return true
}

// RemoveServer removes a server (partition channel).
func (lb *DynPartLoadBalancer) RemoveServer(id uint64) bool {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	idx, exists := lb.serverMap[id]
	if !exists {
		return false
	}

	// Swap with last and remove
	lastIdx := len(lb.servers) - 1
	if idx != lastIdx {
		lb.servers[idx] = lb.servers[lastIdx]
		lb.serverMap[lb.servers[idx]] = idx
	}
	lb.servers = lb.servers[:lastIdx]
	delete(lb.serverMap, id)

	return true
}

// AddServersInBatch adds multiple servers.
func (lb *DynPartLoadBalancer) AddServersInBatch(ids []uint64) int {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	added := 0
	for _, id := range ids {
		if _, exists := lb.serverMap[id]; exists {
			continue
		}
		lb.servers = append(lb.servers, id)
		lb.serverMap[id] = len(lb.servers) - 1
		added++
	}
	return added
}

// RemoveServersInBatch removes multiple servers.
func (lb *DynPartLoadBalancer) RemoveServersInBatch(ids []uint64) int {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	removed := 0
	for _, id := range ids {
		idx, exists := lb.serverMap[id]
		if !exists {
			continue
		}

		lastIdx := len(lb.servers) - 1
		if idx != lastIdx {
			lb.servers[idx] = lb.servers[lastIdx]
			lb.serverMap[lb.servers[idx]] = idx
		}
		lb.servers = lb.servers[:lastIdx]
		delete(lb.serverMap, id)
		removed++
	}
	return removed
}

// SelectServer selects a server using round-robin.
func (lb *DynPartLoadBalancer) SelectServer() (uint64, error) {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	if len(lb.servers) == 0 {
		return 0, ErrNoServer
	}

	idx := atomic.AddUint64(&lb.counter, 1) % uint64(len(lb.servers))
	return lb.servers[idx], nil
}

// SelectServerExcept selects a server excluding certain IDs.
func (lb *DynPartLoadBalancer) SelectServerExcept(excludeSet map[uint64]bool) (uint64, error) {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	if len(lb.servers) == 0 {
		return 0, ErrNoServer
	}

	start := atomic.AddUint64(&lb.counter, 1) % uint64(len(lb.servers))
	for i := uint64(0); i < uint64(len(lb.servers)); i++ {
		idx := (start + i) % uint64(len(lb.servers))
		if !excludeSet[lb.servers[idx]] {
			return lb.servers[idx], nil
		}
	}

	return 0, ErrNoServer
}

// ServerCount returns the number of servers.
func (lb *DynPartLoadBalancer) ServerCount() int {
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	return len(lb.servers)
}

// GetServers returns a copy of all server IDs.
func (lb *DynPartLoadBalancer) GetServers() []uint64 {
	lb.mu.RLock()
	defer lb.mu.RUnlock()

	result := make([]uint64, len(lb.servers))
	copy(result, lb.servers)
	return result
}

// Describe returns a description of the load balancer.
func (lb *DynPartLoadBalancer) Describe() string {
	lb.mu.RLock()
	defer lb.mu.RUnlock()
	return fmt.Sprintf("DynPartLoadBalancer{servers=%d}", len(lb.servers))
}

// New creates a new instance of this load balancer.
func (lb *DynPartLoadBalancer) New() LoadBalancer {
	return NewDynPartLoadBalancer()
}

// Destroy cleans up resources.
func (lb *DynPartLoadBalancer) Destroy() {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	lb.servers = nil
	lb.serverMap = make(map[uint64]int)
}
