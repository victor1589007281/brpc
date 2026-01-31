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

// Package cluster provides cluster management functionality
package cluster

import (
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ServerId represents a server identifier
type ServerId struct {
	SocketID  uint64
	Address   string
	LastAlive time.Time
}

// IsAlive checks if the server was alive recently
func (s *ServerId) IsAlive(timeout time.Duration) bool {
	return time.Since(s.LastAlive) < timeout
}

// ClusterRecoverPolicy controls the amount of requests sent to revived
// servers when recovering from all servers being down.
// After all servers are down and health check happens, servers come
// online one by one. Once one server is up, all requests would be sent
// to that one server, which may cause it to go down again.
type ClusterRecoverPolicy interface {
	// StartRecover indicates that recover from all servers being down is starting
	StartRecover()

	// DoReject returns true if some customized policies indicate the request should be rejected
	DoReject(serverList []ServerId) bool

	// StopRecoverIfNecessary stops recover state if some condition is satisfied
	// Returns true if still in recovering state
	StopRecoverIfNecessary() bool
}

// DefaultClusterRecoverPolicy is the default implementation.
// Once no servers are available, recover is started.
// If in recover state, the probability that a request is accepted is q/n,
// where q is the number of currently available servers, n is the minimum
// working instances set by user. If q is not changed during a given time
// (holdSeconds), the cluster is considered recovered.
type DefaultClusterRecoverPolicy struct {
	mu                    sync.Mutex
	recovering            bool
	minWorkingInstances   int64
	holdSeconds           int64
	lastUsable            uint64
	lastUsableChangeTime  int64
	usableCache           uint64
	usableCacheTime       int64
	aliveTimeout          time.Duration
}

// NewDefaultClusterRecoverPolicy creates a new DefaultClusterRecoverPolicy
func NewDefaultClusterRecoverPolicy(minWorkingInstances, holdSeconds int64) *DefaultClusterRecoverPolicy {
	return &DefaultClusterRecoverPolicy{
		minWorkingInstances:  minWorkingInstances,
		holdSeconds:          holdSeconds,
		aliveTimeout:         time.Second * 10, // Default alive timeout
	}
}

// SetAliveTimeout sets the alive timeout for server health check
func (p *DefaultClusterRecoverPolicy) SetAliveTimeout(timeout time.Duration) {
	p.aliveTimeout = timeout
}

// StartRecover starts the recovery process
func (p *DefaultClusterRecoverPolicy) StartRecover() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.recovering = true
	p.lastUsable = 0
	p.lastUsableChangeTime = time.Now().UnixMilli()
}

// DoReject determines whether to reject the current request during recovery
func (p *DefaultClusterRecoverPolicy) DoReject(serverList []ServerId) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	if !p.recovering {
		return false
	}

	nowMs := time.Now().UnixMilli()
	usable := p.getUsableServerCount(nowMs, serverList)

	if usable == 0 {
		return true
	}

	if usable >= uint64(p.minWorkingInstances) {
		// Cluster has enough working instances, stop recovery
		p.recovering = false
		return false
	}

	// Accept request with probability usable/minWorkingInstances
	if rand.Int63n(p.minWorkingInstances) < int64(usable) {
		return false // Accept
	}

	return true // Reject
}

// StopRecoverIfNecessary checks if recovery should stop
func (p *DefaultClusterRecoverPolicy) StopRecoverIfNecessary() bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	if !p.recovering {
		return false
	}

	nowMs := time.Now().UnixMilli()
	if nowMs-p.lastUsableChangeTime > p.holdSeconds*1000 {
		// Usable count stable for holdSeconds, recovery complete
		p.recovering = false
		return false
	}

	return true
}

// IsRecovering returns whether the cluster is in recovery state
func (p *DefaultClusterRecoverPolicy) IsRecovering() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.recovering
}

func (p *DefaultClusterRecoverPolicy) getUsableServerCount(nowMs int64, serverList []ServerId) uint64 {
	// Use cached value if fresh enough
	if nowMs-p.usableCacheTime < 100 { // Cache for 100ms
		return p.usableCache
	}

	var count uint64
	for _, server := range serverList {
		if server.IsAlive(p.aliveTimeout) {
			count++
		}
	}

	// Update cache
	p.usableCache = count
	p.usableCacheTime = nowMs

	// Check if usable count changed
	if count != p.lastUsable {
		p.lastUsable = count
		p.lastUsableChangeTime = nowMs
	}

	return count
}

// GetRecoverPolicyByParams creates a recovery policy from parameter string
// Format: "min_working_instances=N hold_seconds=M"
func GetRecoverPolicyByParams(params string) (*DefaultClusterRecoverPolicy, error) {
	var minWorking int64 = 1
	var holdSec int64 = 30

	parts := strings.Fields(params)
	for _, part := range parts {
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			continue
		}
		key := strings.TrimSpace(kv[0])
		value := strings.TrimSpace(kv[1])

		switch key {
		case "min_working_instances":
			if v, err := strconv.ParseInt(value, 10, 64); err == nil {
				minWorking = v
			}
		case "hold_seconds":
			if v, err := strconv.ParseInt(value, 10, 64); err == nil {
				holdSec = v
			}
		}
	}

	return NewDefaultClusterRecoverPolicy(minWorking, holdSec), nil
}

// ThrottledClusterRecoverPolicy gradually increases acceptance rate
type ThrottledClusterRecoverPolicy struct {
	mu                  sync.Mutex
	recovering          bool
	acceptanceRate      float64
	rateIncreasePerSec  float64
	lastUpdateTime      int64
	maxRate             float64
}

// NewThrottledClusterRecoverPolicy creates a new ThrottledClusterRecoverPolicy
func NewThrottledClusterRecoverPolicy(initialRate, rateIncreasePerSec float64) *ThrottledClusterRecoverPolicy {
	return &ThrottledClusterRecoverPolicy{
		acceptanceRate:     initialRate,
		rateIncreasePerSec: rateIncreasePerSec,
		maxRate:            1.0,
	}
}

// StartRecover starts the recovery process
func (p *ThrottledClusterRecoverPolicy) StartRecover() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.recovering = true
	p.acceptanceRate = 0.1 // Start with 10% acceptance
	p.lastUpdateTime = time.Now().UnixMilli()
}

// DoReject determines whether to reject the current request
func (p *ThrottledClusterRecoverPolicy) DoReject(serverList []ServerId) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	if !p.recovering {
		return false
	}

	// Update acceptance rate
	nowMs := time.Now().UnixMilli()
	elapsed := float64(nowMs-p.lastUpdateTime) / 1000.0
	p.acceptanceRate += p.rateIncreasePerSec * elapsed
	if p.acceptanceRate > p.maxRate {
		p.acceptanceRate = p.maxRate
	}
	p.lastUpdateTime = nowMs

	// Accept with probability based on current rate
	return rand.Float64() > p.acceptanceRate
}

// StopRecoverIfNecessary checks if recovery should stop
func (p *ThrottledClusterRecoverPolicy) StopRecoverIfNecessary() bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	if !p.recovering {
		return false
	}

	if p.acceptanceRate >= p.maxRate {
		p.recovering = false
		return false
	}

	return true
}

// SetMaxRate sets the maximum acceptance rate
func (p *ThrottledClusterRecoverPolicy) SetMaxRate(rate float64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.maxRate = rate
}
