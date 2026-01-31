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

// Package ratelimiter provides rate limiting implementations
package ratelimiter

import (
	"sync"
	"sync/atomic"
	"time"
)

// RateLimiter defines the interface for rate limiters
type RateLimiter interface {
	// Acquire acquires a permit, returns true if successful
	Acquire() bool
	// AcquireWithTimeout acquires a permit with timeout
	AcquireWithTimeout(timeout time.Duration) bool
	// Release releases a permit (for concurrency limiters)
	Release()
	// Name returns the name of the rate limiter
	Name() string
}

// TokenBucket implements a token bucket rate limiter
type TokenBucket struct {
	mu         sync.Mutex
	rate       float64   // tokens per second
	capacity   float64   // maximum tokens
	tokens     float64   // current tokens
	lastUpdate time.Time // last token update time
}

// NewTokenBucket creates a new TokenBucket rate limiter
func NewTokenBucket(rate float64, capacity float64) *TokenBucket {
	return &TokenBucket{
		rate:       rate,
		capacity:   capacity,
		tokens:     capacity,
		lastUpdate: time.Now(),
	}
}

// Acquire acquires a token
func (tb *TokenBucket) Acquire() bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	tb.refill()

	if tb.tokens >= 1 {
		tb.tokens--
		return true
	}
	return false
}

// AcquireWithTimeout acquires a token with timeout
func (tb *TokenBucket) AcquireWithTimeout(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		if tb.Acquire() {
			return true
		}
		time.Sleep(time.Millisecond * 10)
	}
	return false
}

// Release is a no-op for token bucket
func (tb *TokenBucket) Release() {}

// Name returns the name
func (tb *TokenBucket) Name() string {
	return "token_bucket"
}

func (tb *TokenBucket) refill() {
	now := time.Now()
	elapsed := now.Sub(tb.lastUpdate).Seconds()
	tb.lastUpdate = now

	tb.tokens += elapsed * tb.rate
	if tb.tokens > tb.capacity {
		tb.tokens = tb.capacity
	}
}

// SlidingWindowCounter implements a sliding window counter rate limiter
type SlidingWindowCounter struct {
	mu         sync.Mutex
	limit      int64         // maximum requests per window
	windowSize time.Duration // window size
	windows    []windowSlot
	slotCount  int
}

type windowSlot struct {
	count     int64
	timestamp time.Time
}

// NewSlidingWindowCounter creates a new SlidingWindowCounter
func NewSlidingWindowCounter(limit int64, windowSize time.Duration) *SlidingWindowCounter {
	slotCount := 10 // divide window into 10 slots
	return &SlidingWindowCounter{
		limit:      limit,
		windowSize: windowSize,
		windows:    make([]windowSlot, slotCount),
		slotCount:  slotCount,
	}
}

// Acquire acquires a permit
func (sw *SlidingWindowCounter) Acquire() bool {
	sw.mu.Lock()
	defer sw.mu.Unlock()

	now := time.Now()
	slotDuration := sw.windowSize / time.Duration(sw.slotCount)

	// Clean up old slots and count requests
	var totalCount int64
	for i := range sw.windows {
		if now.Sub(sw.windows[i].timestamp) < sw.windowSize {
			totalCount += sw.windows[i].count
		} else {
			sw.windows[i].count = 0
		}
	}

	if totalCount >= sw.limit {
		return false
	}

	// Add to current slot
	slotIdx := int(now.UnixNano()/int64(slotDuration)) % sw.slotCount
	if now.Sub(sw.windows[slotIdx].timestamp) >= slotDuration {
		sw.windows[slotIdx].count = 1
		sw.windows[slotIdx].timestamp = now
	} else {
		sw.windows[slotIdx].count++
	}

	return true
}

// AcquireWithTimeout acquires with timeout
func (sw *SlidingWindowCounter) AcquireWithTimeout(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		if sw.Acquire() {
			return true
		}
		time.Sleep(time.Millisecond * 10)
	}
	return false
}

// Release is a no-op
func (sw *SlidingWindowCounter) Release() {}

// Name returns the name
func (sw *SlidingWindowCounter) Name() string {
	return "sliding_window"
}

// LeakyBucket implements a leaky bucket rate limiter
type LeakyBucket struct {
	mu         sync.Mutex
	rate       float64   // leak rate (requests per second)
	capacity   int64     // bucket capacity
	water      float64   // current water level
	lastLeak   time.Time // last leak time
}

// NewLeakyBucket creates a new LeakyBucket
func NewLeakyBucket(rate float64, capacity int64) *LeakyBucket {
	return &LeakyBucket{
		rate:     rate,
		capacity: capacity,
		water:    0,
		lastLeak: time.Now(),
	}
}

// Acquire adds water to the bucket
func (lb *LeakyBucket) Acquire() bool {
	lb.mu.Lock()
	defer lb.mu.Unlock()

	lb.leak()

	if lb.water < float64(lb.capacity) {
		lb.water++
		return true
	}
	return false
}

// AcquireWithTimeout acquires with timeout
func (lb *LeakyBucket) AcquireWithTimeout(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		if lb.Acquire() {
			return true
		}
		time.Sleep(time.Millisecond * 10)
	}
	return false
}

// Release is a no-op
func (lb *LeakyBucket) Release() {}

// Name returns the name
func (lb *LeakyBucket) Name() string {
	return "leaky_bucket"
}

func (lb *LeakyBucket) leak() {
	now := time.Now()
	elapsed := now.Sub(lb.lastLeak).Seconds()
	lb.lastLeak = now

	lb.water -= elapsed * lb.rate
	if lb.water < 0 {
		lb.water = 0
	}
}

// ConcurrencyLimiter limits concurrent requests
type ConcurrencyLimiter struct {
	max     int64
	current int64
	sem     chan struct{}
}

// NewConcurrencyLimiter creates a new ConcurrencyLimiter
func NewConcurrencyLimiter(max int64) *ConcurrencyLimiter {
	return &ConcurrencyLimiter{
		max: max,
		sem: make(chan struct{}, max),
	}
}

// Acquire acquires a slot
func (cl *ConcurrencyLimiter) Acquire() bool {
	select {
	case cl.sem <- struct{}{}:
		atomic.AddInt64(&cl.current, 1)
		return true
	default:
		return false
	}
}

// AcquireWithTimeout acquires with timeout
func (cl *ConcurrencyLimiter) AcquireWithTimeout(timeout time.Duration) bool {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case cl.sem <- struct{}{}:
		atomic.AddInt64(&cl.current, 1)
		return true
	case <-timer.C:
		return false
	}
}

// Release releases a slot
func (cl *ConcurrencyLimiter) Release() {
	select {
	case <-cl.sem:
		atomic.AddInt64(&cl.current, -1)
	default:
	}
}

// Name returns the name
func (cl *ConcurrencyLimiter) Name() string {
	return "concurrency"
}

// Current returns the current concurrency
func (cl *ConcurrencyLimiter) Current() int64 {
	return atomic.LoadInt64(&cl.current)
}

// AutoConcurrencyLimiter implements adaptive concurrency limiting
// based on Little's Law and latency measurements
type AutoConcurrencyLimiter struct {
	mu            sync.Mutex
	maxConcurrency int64
	minConcurrency int64
	current       int64
	sem           chan struct{}

	// Statistics for adaptation
	windowSize    time.Duration
	windowStart   time.Time
	requestCount  int64
	totalLatency  int64 // in microseconds
	minLatency    int64 // minimum latency observed

	// Adaptation parameters
	alpha         float64 // smoothing factor
	beta          float64 // gradient factor
	targetLatency float64 // target latency in microseconds
}

// NewAutoConcurrencyLimiter creates a new AutoConcurrencyLimiter
func NewAutoConcurrencyLimiter(initialMax int64) *AutoConcurrencyLimiter {
	cl := &AutoConcurrencyLimiter{
		maxConcurrency: initialMax,
		minConcurrency: 1,
		sem:            make(chan struct{}, initialMax),
		windowSize:     time.Second,
		windowStart:    time.Now(),
		minLatency:     1000000, // 1 second initial
		alpha:          0.5,
		beta:           0.8,
		targetLatency:  1000, // 1ms target
	}
	return cl
}

// Acquire acquires a slot
func (cl *AutoConcurrencyLimiter) Acquire() bool {
	select {
	case cl.sem <- struct{}{}:
		atomic.AddInt64(&cl.current, 1)
		return true
	default:
		return false
	}
}

// AcquireWithTimeout acquires with timeout
func (cl *AutoConcurrencyLimiter) AcquireWithTimeout(timeout time.Duration) bool {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case cl.sem <- struct{}{}:
		atomic.AddInt64(&cl.current, 1)
		return true
	case <-timer.C:
		return false
	}
}

// Release releases a slot and updates statistics
func (cl *AutoConcurrencyLimiter) Release() {
	select {
	case <-cl.sem:
		atomic.AddInt64(&cl.current, -1)
	default:
	}
}

// ReleaseWithLatency releases and records latency
func (cl *AutoConcurrencyLimiter) ReleaseWithLatency(latencyUs int64) {
	cl.Release()

	cl.mu.Lock()
	defer cl.mu.Unlock()

	cl.requestCount++
	cl.totalLatency += latencyUs

	if latencyUs < cl.minLatency {
		cl.minLatency = latencyUs
	}

	// Check if window has elapsed
	if time.Since(cl.windowStart) >= cl.windowSize {
		cl.adapt()
		cl.windowStart = time.Now()
		cl.requestCount = 0
		cl.totalLatency = 0
	}
}

// adapt adjusts concurrency based on observed latency
func (cl *AutoConcurrencyLimiter) adapt() {
	if cl.requestCount == 0 {
		return
	}

	avgLatency := float64(cl.totalLatency) / float64(cl.requestCount)

	// Calculate gradient
	gradient := (avgLatency - cl.targetLatency) / cl.targetLatency

	// Adjust max concurrency
	newMax := float64(cl.maxConcurrency) * (1 - cl.beta*gradient)

	// Apply smoothing
	newMax = cl.alpha*newMax + (1-cl.alpha)*float64(cl.maxConcurrency)

	// Clamp to valid range
	if newMax < float64(cl.minConcurrency) {
		newMax = float64(cl.minConcurrency)
	}

	cl.maxConcurrency = int64(newMax)

	// Resize semaphore if needed (simplified)
	// In production, this would need more careful handling
}

// Name returns the name
func (cl *AutoConcurrencyLimiter) Name() string {
	return "auto_concurrency"
}

// Current returns current concurrency
func (cl *AutoConcurrencyLimiter) Current() int64 {
	return atomic.LoadInt64(&cl.current)
}

// MaxConcurrency returns max concurrency
func (cl *AutoConcurrencyLimiter) MaxConcurrency() int64 {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	return cl.maxConcurrency
}
