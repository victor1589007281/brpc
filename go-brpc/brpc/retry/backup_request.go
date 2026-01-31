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

package retry

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// BackupRequestPolicy defines when to send backup requests
type BackupRequestPolicy interface {
	// GetBackupDelay returns the delay before sending backup request
	// Returns negative value to disable backup request
	GetBackupDelay() time.Duration
}

// FixedBackupRequestPolicy uses fixed delay
type FixedBackupRequestPolicy struct {
	delay time.Duration
}

// NewFixedBackupRequestPolicy creates a new FixedBackupRequestPolicy
func NewFixedBackupRequestPolicy(delay time.Duration) *FixedBackupRequestPolicy {
	return &FixedBackupRequestPolicy{delay: delay}
}

// GetBackupDelay returns the fixed delay
func (p *FixedBackupRequestPolicy) GetBackupDelay() time.Duration {
	return p.delay
}

// PercentileBackupRequestPolicy uses percentile latency as delay
type PercentileBackupRequestPolicy struct {
	mu         sync.RWMutex
	latencies  []int64
	maxSamples int
	percentile float64
	minDelay   time.Duration
	maxDelay   time.Duration
}

// NewPercentileBackupRequestPolicy creates a new PercentileBackupRequestPolicy
func NewPercentileBackupRequestPolicy(percentile float64, minDelay, maxDelay time.Duration) *PercentileBackupRequestPolicy {
	return &PercentileBackupRequestPolicy{
		latencies:  make([]int64, 0, 1000),
		maxSamples: 1000,
		percentile: percentile,
		minDelay:   minDelay,
		maxDelay:   maxDelay,
	}
}

// AddLatency adds a latency sample
func (p *PercentileBackupRequestPolicy) AddLatency(latency time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	
	if len(p.latencies) >= p.maxSamples {
		// Remove oldest
		p.latencies = p.latencies[1:]
	}
	p.latencies = append(p.latencies, int64(latency))
}

// GetBackupDelay returns delay based on percentile latency
func (p *PercentileBackupRequestPolicy) GetBackupDelay() time.Duration {
	p.mu.RLock()
	defer p.mu.RUnlock()
	
	if len(p.latencies) == 0 {
		return p.minDelay
	}
	
	// Sort a copy
	sorted := make([]int64, len(p.latencies))
	copy(sorted, p.latencies)
	
	// Simple insertion sort for small arrays
	for i := 1; i < len(sorted); i++ {
		key := sorted[i]
		j := i - 1
		for j >= 0 && sorted[j] > key {
			sorted[j+1] = sorted[j]
			j--
		}
		sorted[j+1] = key
	}
	
	// Get percentile value
	idx := int(float64(len(sorted)) * p.percentile)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	
	delay := time.Duration(sorted[idx])
	
	if delay < p.minDelay {
		return p.minDelay
	}
	if delay > p.maxDelay {
		return p.maxDelay
	}
	
	return delay
}

// BackupRequestExecutor executes requests with backup
type BackupRequestExecutor struct {
	policy          BackupRequestPolicy
	maxBackupCount  int
}

// NewBackupRequestExecutor creates a new BackupRequestExecutor
func NewBackupRequestExecutor(policy BackupRequestPolicy, maxBackupCount int) *BackupRequestExecutor {
	return &BackupRequestExecutor{
		policy:         policy,
		maxBackupCount: maxBackupCount,
	}
}

// RequestFunc is a function type for making requests
type RequestFunc func(ctx context.Context, isBackup bool) (interface{}, error)

// ExecuteResult contains the result of execution
type ExecuteResult struct {
	Value    interface{}
	Error    error
	IsBackup bool
	Latency  time.Duration
}

// Execute executes the request with backup support
func (e *BackupRequestExecutor) Execute(ctx context.Context, fn RequestFunc) *ExecuteResult {
	delay := e.policy.GetBackupDelay()
	
	if delay < 0 {
		// Backup disabled
		start := time.Now()
		value, err := fn(ctx, false)
		return &ExecuteResult{
			Value:   value,
			Error:   err,
			Latency: time.Since(start),
		}
	}
	
	// Create result channel
	resultCh := make(chan *ExecuteResult, e.maxBackupCount+1)
	
	var wg sync.WaitGroup
	var completed atomic.Bool
	
	// Launch primary request
	wg.Add(1)
	go func() {
		defer wg.Done()
		start := time.Now()
		value, err := fn(ctx, false)
		if !completed.Load() {
			resultCh <- &ExecuteResult{
				Value:    value,
				Error:    err,
				IsBackup: false,
				Latency:  time.Since(start),
			}
		}
	}()
	
	// Launch backup requests after delay
	for i := 0; i < e.maxBackupCount; i++ {
		wg.Add(1)
		backupDelay := delay * time.Duration(i+1)
		go func(d time.Duration) {
			defer wg.Done()
			select {
			case <-ctx.Done():
				return
			case <-time.After(d):
				if completed.Load() {
					return
				}
				start := time.Now()
				value, err := fn(ctx, true)
				if !completed.Load() {
					resultCh <- &ExecuteResult{
						Value:    value,
						Error:    err,
						IsBackup: true,
						Latency:  time.Since(start),
					}
				}
			}
		}(backupDelay)
	}
	
	// Wait for first successful result or all to fail
	var result *ExecuteResult
	
	select {
	case <-ctx.Done():
		completed.Store(true)
		return &ExecuteResult{Error: ctx.Err()}
	case result = <-resultCh:
		completed.Store(true)
	}
	
	// Wait for other goroutines to finish
	go func() {
		wg.Wait()
		close(resultCh)
	}()
	
	return result
}

// HedgedRequestExecutor sends multiple requests in parallel
type HedgedRequestExecutor struct {
	maxRequests int
	delay       time.Duration
}

// NewHedgedRequestExecutor creates a new HedgedRequestExecutor
func NewHedgedRequestExecutor(maxRequests int, delay time.Duration) *HedgedRequestExecutor {
	return &HedgedRequestExecutor{
		maxRequests: maxRequests,
		delay:       delay,
	}
}

// Execute executes hedged requests
func (e *HedgedRequestExecutor) Execute(ctx context.Context, fn RequestFunc) *ExecuteResult {
	resultCh := make(chan *ExecuteResult, e.maxRequests)
	cancelCh := make(chan struct{})
	
	var wg sync.WaitGroup
	
	for i := 0; i < e.maxRequests; i++ {
		wg.Add(1)
		delay := e.delay * time.Duration(i)
		
		go func(d time.Duration) {
			defer wg.Done()
			
			if d > 0 {
				select {
				case <-ctx.Done():
					return
				case <-cancelCh:
					return
				case <-time.After(d):
				}
			}
			
			select {
			case <-cancelCh:
				return
			default:
			}
			
			start := time.Now()
			value, err := fn(ctx, d > 0)
			
			select {
			case resultCh <- &ExecuteResult{
				Value:    value,
				Error:    err,
				IsBackup: d > 0,
				Latency:  time.Since(start),
			}:
			case <-cancelCh:
			}
		}(delay)
	}
	
	// Wait for first result
	var result *ExecuteResult
	
	select {
	case <-ctx.Done():
		close(cancelCh)
		return &ExecuteResult{Error: ctx.Err()}
	case result = <-resultCh:
		close(cancelCh)
	}
	
	// Clean up
	go func() {
		wg.Wait()
		close(resultCh)
	}()
	
	return result
}

// AdaptiveBackupPolicy adapts backup delay based on success rate
type AdaptiveBackupPolicy struct {
	mu            sync.RWMutex
	baseDelay     time.Duration
	currentDelay  time.Duration
	successCount  int64
	totalCount    int64
	targetSuccess float64
	adjustRate    float64
}

// NewAdaptiveBackupPolicy creates a new AdaptiveBackupPolicy
func NewAdaptiveBackupPolicy(baseDelay time.Duration, targetSuccess float64) *AdaptiveBackupPolicy {
	return &AdaptiveBackupPolicy{
		baseDelay:     baseDelay,
		currentDelay:  baseDelay,
		targetSuccess: targetSuccess,
		adjustRate:    0.1,
	}
}

// GetBackupDelay returns the adaptive delay
func (p *AdaptiveBackupPolicy) GetBackupDelay() time.Duration {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.currentDelay
}

// RecordResult records a request result
func (p *AdaptiveBackupPolicy) RecordResult(success bool, wasBackup bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	
	p.totalCount++
	if success {
		p.successCount++
	}
	
	// Adjust delay periodically
	if p.totalCount%100 == 0 {
		successRate := float64(p.successCount) / float64(p.totalCount)
		
		if successRate < p.targetSuccess {
			// Increase backup frequency (decrease delay)
			p.currentDelay = time.Duration(float64(p.currentDelay) * (1 - p.adjustRate))
		} else {
			// Decrease backup frequency (increase delay)
			p.currentDelay = time.Duration(float64(p.currentDelay) * (1 + p.adjustRate))
		}
		
		// Reset counters
		p.successCount = 0
		p.totalCount = 0
		
		// Clamp to reasonable range
		if p.currentDelay < p.baseDelay/10 {
			p.currentDelay = p.baseDelay / 10
		}
		if p.currentDelay > p.baseDelay*10 {
			p.currentDelay = p.baseDelay * 10
		}
	}
}
