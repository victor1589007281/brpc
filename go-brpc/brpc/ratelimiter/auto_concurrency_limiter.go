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

package ratelimiter

import (
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// AutoConcurrencyLimiter automatically adjusts concurrency limit based on
// Little's Law: L = λW (concurrency = throughput × latency)
// It samples latency and throughput to find optimal concurrency.
type AutoConcurrencyLimiter struct {
	mu                sync.RWMutex
	
	// Current state
	maxConcurrency    int64
	currentConcurrency int64
	
	// Configuration
	minConcurrency    int64
	maxMaxConcurrency int64
	latencyThreshold  time.Duration
	sampleInterval    time.Duration
	
	// Statistics for adjustment
	sampleStartTime   time.Time
	sampleRequests    int64
	sampleTotalLatency int64
	minLatency        int64  // in nanoseconds
	
	// Adjustment parameters
	alpha             float64 // smoothing factor
	beta              float64 // growth factor
	
	// Historical data for gradient descent
	prevConcurrency   int64
	prevLatency       int64
	prevThroughput    float64
	
	stopChan          chan struct{}
}

// AutoConcurrencyLimiterOptions contains options for AutoConcurrencyLimiter
type AutoConcurrencyLimiterOptions struct {
	MinConcurrency    int64
	MaxConcurrency    int64
	InitialConcurrency int64
	SampleIntervalMs  int64
	LatencyThresholdMs int64
	Alpha             float64 // Smoothing factor (0-1)
	Beta              float64 // Growth factor
}

// DefaultAutoConcurrencyLimiterOptions returns default options
func DefaultAutoConcurrencyLimiterOptions() *AutoConcurrencyLimiterOptions {
	return &AutoConcurrencyLimiterOptions{
		MinConcurrency:    4,
		MaxConcurrency:    1000,
		InitialConcurrency: 20,
		SampleIntervalMs:  1000,
		LatencyThresholdMs: 0, // Auto-detect
		Alpha:             0.5,
		Beta:              1.5,
	}
}

// NewAutoConcurrencyLimiter creates a new auto-adjusting concurrency limiter
func NewAutoConcurrencyLimiter(opts *AutoConcurrencyLimiterOptions) *AutoConcurrencyLimiter {
	if opts == nil {
		opts = DefaultAutoConcurrencyLimiterOptions()
	}
	
	acl := &AutoConcurrencyLimiter{
		maxConcurrency:    opts.InitialConcurrency,
		minConcurrency:    opts.MinConcurrency,
		maxMaxConcurrency: opts.MaxConcurrency,
		sampleInterval:    time.Duration(opts.SampleIntervalMs) * time.Millisecond,
		latencyThreshold:  time.Duration(opts.LatencyThresholdMs) * time.Millisecond,
		alpha:             opts.Alpha,
		beta:              opts.Beta,
		sampleStartTime:   time.Now(),
		minLatency:        math.MaxInt64,
		stopChan:          make(chan struct{}),
	}
	
	go acl.adjustmentLoop()
	
	return acl
}

// TryAcquire attempts to acquire a permit
func (l *AutoConcurrencyLimiter) TryAcquire() bool {
	maxC := atomic.LoadInt64(&l.maxConcurrency)
	for {
		current := atomic.LoadInt64(&l.currentConcurrency)
		if current >= maxC {
			return false
		}
		if atomic.CompareAndSwapInt64(&l.currentConcurrency, current, current+1) {
			return true
		}
	}
}

// Release releases a permit and records latency
func (l *AutoConcurrencyLimiter) Release(latency time.Duration) {
	atomic.AddInt64(&l.currentConcurrency, -1)
	
	// Record sample
	l.mu.Lock()
	l.sampleRequests++
	l.sampleTotalLatency += latency.Nanoseconds()
	if latencyNs := latency.Nanoseconds(); latencyNs < l.minLatency && latencyNs > 0 {
		l.minLatency = latencyNs
	}
	l.mu.Unlock()
}

// CurrentConcurrency returns current concurrent requests
func (l *AutoConcurrencyLimiter) CurrentConcurrency() int64 {
	return atomic.LoadInt64(&l.currentConcurrency)
}

// MaxConcurrency returns current maximum concurrency limit
func (l *AutoConcurrencyLimiter) MaxConcurrency() int64 {
	return atomic.LoadInt64(&l.maxConcurrency)
}

// Stop stops the auto-adjustment loop
func (l *AutoConcurrencyLimiter) Stop() {
	close(l.stopChan)
}

func (l *AutoConcurrencyLimiter) adjustmentLoop() {
	ticker := time.NewTicker(l.sampleInterval)
	defer ticker.Stop()
	
	for {
		select {
		case <-l.stopChan:
			return
		case <-ticker.C:
			l.adjustConcurrency()
		}
	}
}

func (l *AutoConcurrencyLimiter) adjustConcurrency() {
	l.mu.Lock()
	
	requests := l.sampleRequests
	totalLatencyNs := l.sampleTotalLatency
	minLatencyNs := l.minLatency
	elapsed := time.Since(l.sampleStartTime)
	
	// Reset samples
	l.sampleRequests = 0
	l.sampleTotalLatency = 0
	l.sampleStartTime = time.Now()
	
	l.mu.Unlock()
	
	if requests == 0 || elapsed == 0 {
		return
	}
	
	// Calculate metrics
	avgLatencyNs := totalLatencyNs / requests
	throughput := float64(requests) / elapsed.Seconds()
	
	// Calculate optimal concurrency using Little's Law: L = λW
	avgLatencyMs := float64(avgLatencyNs) / 1e6
	optimalConcurrency := throughput * avgLatencyMs / 1000.0
	
	currentMax := atomic.LoadInt64(&l.maxConcurrency)
	var newMax int64
	
	// Determine latency threshold
	threshold := l.latencyThreshold
	if threshold == 0 && minLatencyNs < math.MaxInt64 {
		// Use 2x minimum latency as threshold
		threshold = time.Duration(minLatencyNs * 2)
	}
	
	if avgLatencyNs > threshold.Nanoseconds() && threshold > 0 {
		// Latency too high, decrease concurrency
		// Use gradient: newMax = currentMax * (threshold / avgLatency)
		ratio := float64(threshold.Nanoseconds()) / float64(avgLatencyNs)
		newMax = int64(float64(currentMax) * ratio)
	} else {
		// Latency OK, try to increase
		// Use Little's Law estimate with some headroom
		estimated := int64(optimalConcurrency * l.beta)
		
		// Smooth the adjustment
		newMax = int64(l.alpha*float64(estimated) + (1-l.alpha)*float64(currentMax))
		
		// Gradual increase
		if newMax > currentMax+int64(float64(currentMax)*0.1) {
			newMax = currentMax + int64(float64(currentMax)*0.1)
		}
	}
	
	// Apply bounds
	if newMax < l.minConcurrency {
		newMax = l.minConcurrency
	}
	if newMax > l.maxMaxConcurrency {
		newMax = l.maxMaxConcurrency
	}
	
	// Store historical data
	l.prevConcurrency = currentMax
	l.prevLatency = avgLatencyNs
	l.prevThroughput = throughput
	
	atomic.StoreInt64(&l.maxConcurrency, newMax)
}

// TimeoutConcurrencyLimiter limits concurrency based on timeout rate
type TimeoutConcurrencyLimiter struct {
	mu               sync.Mutex
	maxConcurrency   int64
	currentConcurrency int64
	
	// Configuration
	minConcurrency   int64
	maxMaxConcurrency int64
	targetTimeoutRate float64
	
	// Statistics
	windowSize       int
	timeouts         []bool
	idx              int
	
	stopChan         chan struct{}
}

// NewTimeoutConcurrencyLimiter creates a timeout-based concurrency limiter
func NewTimeoutConcurrencyLimiter(minConc, maxConc int64, targetTimeoutRate float64) *TimeoutConcurrencyLimiter {
	windowSize := 100
	return &TimeoutConcurrencyLimiter{
		maxConcurrency:    (minConc + maxConc) / 2,
		minConcurrency:    minConc,
		maxMaxConcurrency: maxConc,
		targetTimeoutRate: targetTimeoutRate,
		windowSize:        windowSize,
		timeouts:          make([]bool, windowSize),
		stopChan:          make(chan struct{}),
	}
}

// TryAcquire attempts to acquire a permit
func (l *TimeoutConcurrencyLimiter) TryAcquire() bool {
	maxC := atomic.LoadInt64(&l.maxConcurrency)
	for {
		current := atomic.LoadInt64(&l.currentConcurrency)
		if current >= maxC {
			return false
		}
		if atomic.CompareAndSwapInt64(&l.currentConcurrency, current, current+1) {
			return true
		}
	}
}

// Release releases a permit and records whether it timed out
func (l *TimeoutConcurrencyLimiter) Release(timedOut bool) {
	atomic.AddInt64(&l.currentConcurrency, -1)
	
	l.mu.Lock()
	l.timeouts[l.idx] = timedOut
	l.idx = (l.idx + 1) % l.windowSize
	
	// Calculate timeout rate and adjust
	timeoutCount := 0
	for _, t := range l.timeouts {
		if t {
			timeoutCount++
		}
	}
	timeoutRate := float64(timeoutCount) / float64(l.windowSize)
	
	currentMax := atomic.LoadInt64(&l.maxConcurrency)
	var newMax int64
	
	if timeoutRate > l.targetTimeoutRate {
		// Too many timeouts, decrease concurrency
		newMax = int64(float64(currentMax) * 0.9)
	} else if timeoutRate < l.targetTimeoutRate*0.5 {
		// Few timeouts, can increase
		newMax = int64(float64(currentMax) * 1.05)
	} else {
		newMax = currentMax
	}
	
	if newMax < l.minConcurrency {
		newMax = l.minConcurrency
	}
	if newMax > l.maxMaxConcurrency {
		newMax = l.maxMaxConcurrency
	}
	
	atomic.StoreInt64(&l.maxConcurrency, newMax)
	l.mu.Unlock()
}

// MaxConcurrency returns current max concurrency
func (l *TimeoutConcurrencyLimiter) MaxConcurrency() int64 {
	return atomic.LoadInt64(&l.maxConcurrency)
}

// Stop stops the limiter
func (l *TimeoutConcurrencyLimiter) Stop() {
	close(l.stopChan)
}

// ConstantConcurrencyLimiter limits to a fixed concurrency
type ConstantConcurrencyLimiter struct {
	maxConcurrency     int64
	currentConcurrency int64
}

// NewConstantConcurrencyLimiter creates a constant concurrency limiter
func NewConstantConcurrencyLimiter(maxConcurrency int64) *ConstantConcurrencyLimiter {
	return &ConstantConcurrencyLimiter{
		maxConcurrency: maxConcurrency,
	}
}

// TryAcquire attempts to acquire a permit
func (l *ConstantConcurrencyLimiter) TryAcquire() bool {
	for {
		current := atomic.LoadInt64(&l.currentConcurrency)
		if current >= l.maxConcurrency {
			return false
		}
		if atomic.CompareAndSwapInt64(&l.currentConcurrency, current, current+1) {
			return true
		}
	}
}

// Release releases a permit
func (l *ConstantConcurrencyLimiter) Release() {
	atomic.AddInt64(&l.currentConcurrency, -1)
}

// MaxConcurrency returns max concurrency
func (l *ConstantConcurrencyLimiter) MaxConcurrency() int64 {
	return l.maxConcurrency
}

// SetMaxConcurrency sets max concurrency
func (l *ConstantConcurrencyLimiter) SetMaxConcurrency(max int64) {
	atomic.StoreInt64(&l.maxConcurrency, max)
}

// CurrentConcurrency returns current concurrency
func (l *ConstantConcurrencyLimiter) CurrentConcurrency() int64 {
	return atomic.LoadInt64(&l.currentConcurrency)
}
