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

// Package circuit provides circuit breaker implementations
package circuit

import (
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// CircuitState represents the state of a circuit breaker
type CircuitState int32

const (
	StateClosed CircuitState = iota
	StateOpen
	StateHalfOpen
)

func (s CircuitState) String() string {
	switch s {
	case StateClosed:
		return "CLOSED"
	case StateOpen:
		return "OPEN"
	case StateHalfOpen:
		return "HALF_OPEN"
	default:
		return "UNKNOWN"
	}
}

// CircuitBreakerOptions contains options for circuit breaker
type CircuitBreakerOptions struct {
	// Failure threshold to open circuit
	FailureThreshold int
	// Success threshold to close circuit when half-open
	SuccessThreshold int
	// Timeout duration for open state
	OpenTimeout time.Duration
	// Window size for tracking requests
	WindowSize int
	// Failure rate threshold (0-1)
	FailureRateThreshold float64
	// Minimum requests before calculating failure rate
	MinimumRequests int
	// Half-open max concurrent requests
	HalfOpenMaxConcurrent int
}

// DefaultCircuitBreakerOptions returns default options
func DefaultCircuitBreakerOptions() *CircuitBreakerOptions {
	return &CircuitBreakerOptions{
		FailureThreshold:      5,
		SuccessThreshold:      3,
		OpenTimeout:           time.Second * 30,
		WindowSize:            100,
		FailureRateThreshold:  0.5,
		MinimumRequests:       10,
		HalfOpenMaxConcurrent: 3,
	}
}

// CircuitBreaker implements the circuit breaker pattern
type CircuitBreaker struct {
	mu              sync.RWMutex
	name            string
	state           CircuitState
	options         *CircuitBreakerOptions
	
	// Counters
	failures        int64
	successes       int64
	consecutiveFails int64
	consecutiveSucc int64
	
	// Half-open state
	halfOpenCount   int32
	
	// Timing
	lastStateChange time.Time
	openUntil       time.Time
	
	// Sliding window
	windowBuckets   []windowBucket
	currentBucket   int
	lastBucketTime  time.Time
	bucketDuration  time.Duration
	
	// Callbacks
	onStateChange   func(from, to CircuitState)
}

type windowBucket struct {
	successes int64
	failures  int64
	timestamp time.Time
}

// NewCircuitBreaker creates a new circuit breaker
func NewCircuitBreaker(name string, opts *CircuitBreakerOptions) *CircuitBreaker {
	if opts == nil {
		opts = DefaultCircuitBreakerOptions()
	}
	
	numBuckets := 10
	bucketDuration := time.Duration(opts.WindowSize) * time.Millisecond / time.Duration(numBuckets)
	
	cb := &CircuitBreaker{
		name:           name,
		state:          StateClosed,
		options:        opts,
		lastStateChange: time.Now(),
		windowBuckets:  make([]windowBucket, numBuckets),
		bucketDuration: bucketDuration,
		lastBucketTime: time.Now(),
	}
	
	return cb
}

// Name returns the circuit breaker name
func (cb *CircuitBreaker) Name() string {
	return cb.name
}

// State returns the current state
func (cb *CircuitBreaker) State() CircuitState {
	return CircuitState(atomic.LoadInt32((*int32)(&cb.state)))
}

// SetOnStateChange sets the state change callback
func (cb *CircuitBreaker) SetOnStateChange(callback func(from, to CircuitState)) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.onStateChange = callback
}

// Allow checks if a request should be allowed
func (cb *CircuitBreaker) Allow() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	
	switch cb.state {
	case StateClosed:
		return true
		
	case StateOpen:
		if time.Now().After(cb.openUntil) {
			cb.transitionTo(StateHalfOpen)
			return cb.tryHalfOpen()
		}
		return false
		
	case StateHalfOpen:
		return cb.tryHalfOpen()
	}
	
	return false
}

func (cb *CircuitBreaker) tryHalfOpen() bool {
	current := atomic.LoadInt32(&cb.halfOpenCount)
	if int(current) >= cb.options.HalfOpenMaxConcurrent {
		return false
	}
	atomic.AddInt32(&cb.halfOpenCount, 1)
	return true
}

// RecordSuccess records a successful request
func (cb *CircuitBreaker) RecordSuccess() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	
	atomic.AddInt64(&cb.successes, 1)
	cb.consecutiveSucc++
	cb.consecutiveFails = 0
	
	cb.recordToWindow(true)
	
	switch cb.state {
	case StateHalfOpen:
		atomic.AddInt32(&cb.halfOpenCount, -1)
		if cb.consecutiveSucc >= int64(cb.options.SuccessThreshold) {
			cb.transitionTo(StateClosed)
		}
	}
}

// RecordFailure records a failed request
func (cb *CircuitBreaker) RecordFailure() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	
	atomic.AddInt64(&cb.failures, 1)
	cb.consecutiveFails++
	cb.consecutiveSucc = 0
	
	cb.recordToWindow(false)
	
	switch cb.state {
	case StateClosed:
		if cb.shouldOpen() {
			cb.transitionTo(StateOpen)
		}
		
	case StateHalfOpen:
		atomic.AddInt32(&cb.halfOpenCount, -1)
		cb.transitionTo(StateOpen)
	}
}

func (cb *CircuitBreaker) recordToWindow(success bool) {
	now := time.Now()
	
	// Advance buckets if needed
	elapsed := now.Sub(cb.lastBucketTime)
	bucketsToAdvance := int(elapsed / cb.bucketDuration)
	
	if bucketsToAdvance > 0 {
		if bucketsToAdvance > len(cb.windowBuckets) {
			bucketsToAdvance = len(cb.windowBuckets)
		}
		
		for i := 0; i < bucketsToAdvance; i++ {
			cb.currentBucket = (cb.currentBucket + 1) % len(cb.windowBuckets)
			cb.windowBuckets[cb.currentBucket] = windowBucket{timestamp: now}
		}
		cb.lastBucketTime = now
	}
	
	// Record to current bucket
	if success {
		cb.windowBuckets[cb.currentBucket].successes++
	} else {
		cb.windowBuckets[cb.currentBucket].failures++
	}
}

func (cb *CircuitBreaker) shouldOpen() bool {
	// Check consecutive failures
	if cb.consecutiveFails >= int64(cb.options.FailureThreshold) {
		return true
	}
	
	// Check failure rate
	var totalSucc, totalFail int64
	for _, bucket := range cb.windowBuckets {
		totalSucc += bucket.successes
		totalFail += bucket.failures
	}
	
	total := totalSucc + totalFail
	if total < int64(cb.options.MinimumRequests) {
		return false
	}
	
	failureRate := float64(totalFail) / float64(total)
	return failureRate >= cb.options.FailureRateThreshold
}

func (cb *CircuitBreaker) transitionTo(newState CircuitState) {
	oldState := cb.state
	cb.state = newState
	cb.lastStateChange = time.Now()
	
	switch newState {
	case StateOpen:
		cb.openUntil = time.Now().Add(cb.options.OpenTimeout)
		cb.consecutiveSucc = 0
		
	case StateHalfOpen:
		atomic.StoreInt32(&cb.halfOpenCount, 0)
		cb.consecutiveSucc = 0
		cb.consecutiveFails = 0
		
	case StateClosed:
		cb.consecutiveFails = 0
		// Clear window
		for i := range cb.windowBuckets {
			cb.windowBuckets[i] = windowBucket{}
		}
	}
	
	if cb.onStateChange != nil && oldState != newState {
		go cb.onStateChange(oldState, newState)
	}
}

// Stats returns circuit breaker statistics
func (cb *CircuitBreaker) Stats() (successes, failures int64, failureRate float64) {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	
	successes = atomic.LoadInt64(&cb.successes)
	failures = atomic.LoadInt64(&cb.failures)
	
	total := successes + failures
	if total > 0 {
		failureRate = float64(failures) / float64(total)
	}
	return
}

// Reset resets the circuit breaker
func (cb *CircuitBreaker) Reset() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	
	cb.state = StateClosed
	cb.failures = 0
	cb.successes = 0
	cb.consecutiveFails = 0
	cb.consecutiveSucc = 0
	cb.halfOpenCount = 0
	cb.lastStateChange = time.Now()
	
	for i := range cb.windowBuckets {
		cb.windowBuckets[i] = windowBucket{}
	}
}

// CircuitBreakerGroup manages multiple circuit breakers by key
type CircuitBreakerGroup struct {
	mu       sync.RWMutex
	breakers map[string]*CircuitBreaker
	options  *CircuitBreakerOptions
}

// NewCircuitBreakerGroup creates a new circuit breaker group
func NewCircuitBreakerGroup(opts *CircuitBreakerOptions) *CircuitBreakerGroup {
	if opts == nil {
		opts = DefaultCircuitBreakerOptions()
	}
	return &CircuitBreakerGroup{
		breakers: make(map[string]*CircuitBreaker),
		options:  opts,
	}
}

// Get returns or creates a circuit breaker for the given key
func (g *CircuitBreakerGroup) Get(key string) *CircuitBreaker {
	g.mu.RLock()
	cb, ok := g.breakers[key]
	g.mu.RUnlock()
	
	if ok {
		return cb
	}
	
	g.mu.Lock()
	defer g.mu.Unlock()
	
	cb, ok = g.breakers[key]
	if !ok {
		cb = NewCircuitBreaker(key, g.options)
		g.breakers[key] = cb
	}
	return cb
}

// Remove removes a circuit breaker
func (g *CircuitBreakerGroup) Remove(key string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.breakers, key)
}

// All returns all circuit breakers
func (g *CircuitBreakerGroup) All() map[string]*CircuitBreaker {
	g.mu.RLock()
	defer g.mu.RUnlock()
	
	result := make(map[string]*CircuitBreaker, len(g.breakers))
	for k, v := range g.breakers {
		result[k] = v
	}
	return result
}

// ErrCircuitOpen is returned when circuit is open
var ErrCircuitOpen = errors.New("circuit breaker is open")

// Execute executes a function with circuit breaker protection
func (cb *CircuitBreaker) Execute(fn func() error) error {
	if !cb.Allow() {
		return ErrCircuitOpen
	}
	
	err := fn()
	if err != nil {
		cb.RecordFailure()
		return err
	}
	
	cb.RecordSuccess()
	return nil
}

// ExecuteWithFallback executes with fallback on circuit open or failure
func (cb *CircuitBreaker) ExecuteWithFallback(fn func() error, fallback func() error) error {
	if !cb.Allow() {
		if fallback != nil {
			return fallback()
		}
		return ErrCircuitOpen
	}
	
	err := fn()
	if err != nil {
		cb.RecordFailure()
		if fallback != nil {
			return fallback()
		}
		return err
	}
	
	cb.RecordSuccess()
	return nil
}

// AdaptiveCircuitBreaker adjusts thresholds based on load
type AdaptiveCircuitBreaker struct {
	*CircuitBreaker
	mu               sync.Mutex
	baseOptions      *CircuitBreakerOptions
	currentLoad      float64
	loadSamples      []float64
	maxSamples       int
}

// NewAdaptiveCircuitBreaker creates an adaptive circuit breaker
func NewAdaptiveCircuitBreaker(name string, opts *CircuitBreakerOptions) *AdaptiveCircuitBreaker {
	if opts == nil {
		opts = DefaultCircuitBreakerOptions()
	}
	return &AdaptiveCircuitBreaker{
		CircuitBreaker: NewCircuitBreaker(name, opts),
		baseOptions:    opts,
		maxSamples:     100,
	}
}

// RecordLoad records current system load
func (acb *AdaptiveCircuitBreaker) RecordLoad(load float64) {
	acb.mu.Lock()
	defer acb.mu.Unlock()
	
	acb.loadSamples = append(acb.loadSamples, load)
	if len(acb.loadSamples) > acb.maxSamples {
		acb.loadSamples = acb.loadSamples[1:]
	}
	
	// Calculate average load
	var sum float64
	for _, l := range acb.loadSamples {
		sum += l
	}
	acb.currentLoad = sum / float64(len(acb.loadSamples))
	
	// Adjust thresholds based on load
	acb.adjustThresholds()
}

func (acb *AdaptiveCircuitBreaker) adjustThresholds() {
	// Under high load, be more aggressive about opening
	// Under low load, be more lenient
	loadFactor := acb.currentLoad
	if loadFactor < 0.3 {
		// Low load - more lenient
		acb.options.FailureThreshold = int(float64(acb.baseOptions.FailureThreshold) * 1.5)
		acb.options.FailureRateThreshold = acb.baseOptions.FailureRateThreshold * 1.2
	} else if loadFactor > 0.7 {
		// High load - more aggressive
		acb.options.FailureThreshold = int(float64(acb.baseOptions.FailureThreshold) * 0.7)
		acb.options.FailureRateThreshold = acb.baseOptions.FailureRateThreshold * 0.8
	} else {
		// Normal load - use base settings
		acb.options.FailureThreshold = acb.baseOptions.FailureThreshold
		acb.options.FailureRateThreshold = acb.baseOptions.FailureRateThreshold
	}
}

// ProbabilisticCircuitBreaker uses probabilistic rejection
type ProbabilisticCircuitBreaker struct {
	mu             sync.Mutex
	name           string
	k              float64  // Multiplier for rejection probability
	requestCount   int64
	acceptedCount  int64
	rejectProb     float64
	halfLifeMs     int64
	lastDecayTime  time.Time
	rng            *rand.Rand
}

// NewProbabilisticCircuitBreaker creates a probabilistic circuit breaker
// k is the multiplier - higher k means more aggressive rejection
func NewProbabilisticCircuitBreaker(name string, k float64, halfLifeMs int64) *ProbabilisticCircuitBreaker {
	if k <= 0 {
		k = 2.0
	}
	return &ProbabilisticCircuitBreaker{
		name:          name,
		k:             k,
		halfLifeMs:    halfLifeMs,
		lastDecayTime: time.Now(),
		rng:           rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// Allow checks if request should be allowed
func (pcb *ProbabilisticCircuitBreaker) Allow() bool {
	pcb.mu.Lock()
	defer pcb.mu.Unlock()
	
	pcb.decayCounters()
	
	// Calculate rejection probability based on success rate
	if pcb.requestCount > 0 {
		successRate := float64(pcb.acceptedCount) / float64(pcb.requestCount)
		// Probability of rejection = max(0, (requests - K * accepts) / (requests + 1))
		pcb.rejectProb = (float64(pcb.requestCount) - pcb.k*float64(pcb.acceptedCount)) / 
			(float64(pcb.requestCount) + 1)
		if pcb.rejectProb < 0 {
			pcb.rejectProb = 0
		}
		// Consider success rate
		if successRate > 0.9 {
			pcb.rejectProb = 0
		}
	}
	
	pcb.requestCount++
	
	if pcb.rejectProb > 0 && pcb.rng.Float64() < pcb.rejectProb {
		return false
	}
	
	return true
}

// RecordSuccess records a successful request
func (pcb *ProbabilisticCircuitBreaker) RecordSuccess() {
	pcb.mu.Lock()
	defer pcb.mu.Unlock()
	pcb.acceptedCount++
}

// RecordFailure records a failed request
func (pcb *ProbabilisticCircuitBreaker) RecordFailure() {
	// Failures are already counted in request count but not accepted
}

func (pcb *ProbabilisticCircuitBreaker) decayCounters() {
	if pcb.halfLifeMs <= 0 {
		return
	}
	
	now := time.Now()
	elapsed := now.Sub(pcb.lastDecayTime).Milliseconds()
	if elapsed <= 0 {
		return
	}
	
	// Exponential decay
	decayFactor := 1.0 - float64(elapsed)/float64(pcb.halfLifeMs)*0.5
	if decayFactor < 0 {
		decayFactor = 0
	}
	
	pcb.requestCount = int64(float64(pcb.requestCount) * decayFactor)
	pcb.acceptedCount = int64(float64(pcb.acceptedCount) * decayFactor)
	pcb.lastDecayTime = now
}

// RejectProbability returns current rejection probability
func (pcb *ProbabilisticCircuitBreaker) RejectProbability() float64 {
	pcb.mu.Lock()
	defer pcb.mu.Unlock()
	return pcb.rejectProb
}
