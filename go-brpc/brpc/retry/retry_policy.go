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

// Package retry provides retry policies for RPC calls
package retry

import (
	"math/rand"
	"sync"
	"time"

	"github.com/apache/brpc/go-brpc/brpc/controller"
	"github.com/apache/brpc/go-brpc/brpc/errno"
)

// RetryPolicy defines when and how an RPC should be retried
type RetryPolicy interface {
	// DoRetry returns true if the RPC should be retried
	DoRetry(cntl *controller.Controller) bool

	// GetBackoffTimeMs returns the backoff time in milliseconds before retry
	GetBackoffTimeMs(cntl *controller.Controller) int32

	// CanRetryBackoffInPthread returns true if retry backoff can happen in pthread
	CanRetryBackoffInPthread() bool
}

// RpcRetryPolicy is the default retry policy
type RpcRetryPolicy struct{}

// NewRpcRetryPolicy creates a new RpcRetryPolicy
func NewRpcRetryPolicy() *RpcRetryPolicy {
	return &RpcRetryPolicy{}
}

// DoRetry implements RetryPolicy
func (p *RpcRetryPolicy) DoRetry(cntl *controller.Controller) bool {
	if cntl == nil {
		return false
	}

	errCode := cntl.ErrorCode()
	if errCode == 0 {
		// Don't retry successful RPC
		return false
	}

	// Retry on certain error codes
	switch errCode {
	case errno.ENOSERVICE,
		errno.ENOMETHOD,
		errno.EREQUEST,
		errno.EAUTH:
		// These are permanent failures, don't retry
		return false
	case errno.ERPCTIMEDOUT:
		// Timeout, may retry
		return true
	case errno.EFAILEDSOCKET,
		errno.EEOF,
		errno.ECONNRESET:
		// Connection issues, retry
		return true
	case errno.EOVERCROWDED:
		// Server overloaded, retry
		return true
	default:
		// Default: retry for unknown errors
		return true
	}
}

// GetBackoffTimeMs implements RetryPolicy
func (p *RpcRetryPolicy) GetBackoffTimeMs(cntl *controller.Controller) int32 {
	return 0 // No backoff by default
}

// CanRetryBackoffInPthread implements RetryPolicy
func (p *RpcRetryPolicy) CanRetryBackoffInPthread() bool {
	return false
}

// RpcRetryPolicyWithFixedBackoff adds fixed backoff to RpcRetryPolicy
type RpcRetryPolicyWithFixedBackoff struct {
	RpcRetryPolicy
	backoffTimeMs              int32
	noBackoffRemainingRpcTimeMs int32
	retryBackoffInPthread      bool
}

// NewRpcRetryPolicyWithFixedBackoff creates a new RpcRetryPolicyWithFixedBackoff
func NewRpcRetryPolicyWithFixedBackoff(backoffTimeMs, noBackoffRemainingRpcTimeMs int32, retryBackoffInPthread bool) *RpcRetryPolicyWithFixedBackoff {
	return &RpcRetryPolicyWithFixedBackoff{
		backoffTimeMs:              backoffTimeMs,
		noBackoffRemainingRpcTimeMs: noBackoffRemainingRpcTimeMs,
		retryBackoffInPthread:      retryBackoffInPthread,
	}
}

// GetBackoffTimeMs implements RetryPolicy
func (p *RpcRetryPolicyWithFixedBackoff) GetBackoffTimeMs(cntl *controller.Controller) int32 {
	if cntl == nil {
		return p.backoffTimeMs
	}

	// Check remaining RPC time
	remainingMs := cntl.GetRemainingTimeMs()
	if remainingMs >= 0 && remainingMs < int64(p.noBackoffRemainingRpcTimeMs) {
		return 0
	}

	return p.backoffTimeMs
}

// CanRetryBackoffInPthread implements RetryPolicy
func (p *RpcRetryPolicyWithFixedBackoff) CanRetryBackoffInPthread() bool {
	return p.retryBackoffInPthread
}

// RpcRetryPolicyWithJitteredBackoff adds jittered backoff to RpcRetryPolicy
type RpcRetryPolicyWithJitteredBackoff struct {
	RpcRetryPolicy
	minBackoffTimeMs           int32
	maxBackoffTimeMs           int32
	noBackoffRemainingRpcTimeMs int32
	retryBackoffInPthread      bool
	mu                         sync.Mutex
	rng                        *rand.Rand
}

// NewRpcRetryPolicyWithJitteredBackoff creates a new RpcRetryPolicyWithJitteredBackoff
func NewRpcRetryPolicyWithJitteredBackoff(minBackoffTimeMs, maxBackoffTimeMs, noBackoffRemainingRpcTimeMs int32, retryBackoffInPthread bool) *RpcRetryPolicyWithJitteredBackoff {
	return &RpcRetryPolicyWithJitteredBackoff{
		minBackoffTimeMs:           minBackoffTimeMs,
		maxBackoffTimeMs:           maxBackoffTimeMs,
		noBackoffRemainingRpcTimeMs: noBackoffRemainingRpcTimeMs,
		retryBackoffInPthread:      retryBackoffInPthread,
		rng:                        rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// GetBackoffTimeMs implements RetryPolicy
func (p *RpcRetryPolicyWithJitteredBackoff) GetBackoffTimeMs(cntl *controller.Controller) int32 {
	if cntl == nil {
		return p.getJitteredBackoff()
	}

	// Check remaining RPC time
	remainingMs := cntl.GetRemainingTimeMs()
	if remainingMs >= 0 && remainingMs < int64(p.noBackoffRemainingRpcTimeMs) {
		return 0
	}

	return p.getJitteredBackoff()
}

func (p *RpcRetryPolicyWithJitteredBackoff) getJitteredBackoff() int32 {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.maxBackoffTimeMs <= p.minBackoffTimeMs {
		return p.minBackoffTimeMs
	}

	return p.minBackoffTimeMs + int32(p.rng.Int31n(p.maxBackoffTimeMs-p.minBackoffTimeMs+1))
}

// CanRetryBackoffInPthread implements RetryPolicy
func (p *RpcRetryPolicyWithJitteredBackoff) CanRetryBackoffInPthread() bool {
	return p.retryBackoffInPthread
}

// ExponentialBackoffRetryPolicy implements exponential backoff
type ExponentialBackoffRetryPolicy struct {
	RpcRetryPolicy
	initialBackoffMs int32
	maxBackoffMs     int32
	multiplier       float64
	jitterFactor     float64
	mu               sync.Mutex
	rng              *rand.Rand
}

// NewExponentialBackoffRetryPolicy creates a new ExponentialBackoffRetryPolicy
func NewExponentialBackoffRetryPolicy(initialBackoffMs, maxBackoffMs int32, multiplier, jitterFactor float64) *ExponentialBackoffRetryPolicy {
	if multiplier <= 1 {
		multiplier = 2.0
	}
	if jitterFactor < 0 || jitterFactor > 1 {
		jitterFactor = 0.1
	}
	return &ExponentialBackoffRetryPolicy{
		initialBackoffMs: initialBackoffMs,
		maxBackoffMs:     maxBackoffMs,
		multiplier:       multiplier,
		jitterFactor:     jitterFactor,
		rng:              rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// GetBackoffTimeMs implements RetryPolicy
func (p *ExponentialBackoffRetryPolicy) GetBackoffTimeMs(cntl *controller.Controller) int32 {
	if cntl == nil {
		return p.initialBackoffMs
	}

	retryCount := cntl.RetryCount()
	if retryCount < 0 {
		retryCount = 0
	}

	// Calculate exponential backoff
	backoff := float64(p.initialBackoffMs)
	for i := 0; i < retryCount; i++ {
		backoff *= p.multiplier
		if backoff > float64(p.maxBackoffMs) {
			backoff = float64(p.maxBackoffMs)
			break
		}
	}

	// Add jitter
	p.mu.Lock()
	jitter := (p.rng.Float64()*2 - 1) * p.jitterFactor * backoff
	p.mu.Unlock()

	result := int32(backoff + jitter)
	if result < 0 {
		result = 0
	}
	if result > p.maxBackoffMs {
		result = p.maxBackoffMs
	}

	return result
}

// CanRetryBackoffInPthread implements RetryPolicy
func (p *ExponentialBackoffRetryPolicy) CanRetryBackoffInPthread() bool {
	return true
}

// DecorrelatedJitterBackoffPolicy implements AWS-style decorrelated jitter
type DecorrelatedJitterBackoffPolicy struct {
	RpcRetryPolicy
	baseMs       int32
	maxMs        int32
	lastBackoff  int32
	mu           sync.Mutex
	rng          *rand.Rand
}

// NewDecorrelatedJitterBackoffPolicy creates a new DecorrelatedJitterBackoffPolicy
func NewDecorrelatedJitterBackoffPolicy(baseMs, maxMs int32) *DecorrelatedJitterBackoffPolicy {
	return &DecorrelatedJitterBackoffPolicy{
		baseMs:      baseMs,
		maxMs:       maxMs,
		lastBackoff: baseMs,
		rng:         rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// GetBackoffTimeMs implements RetryPolicy
func (p *DecorrelatedJitterBackoffPolicy) GetBackoffTimeMs(cntl *controller.Controller) int32 {
	p.mu.Lock()
	defer p.mu.Unlock()

	// Decorrelated jitter: sleep = min(cap, random_between(base, sleep * 3))
	minSleep := p.baseMs
	maxSleep := p.lastBackoff * 3
	if maxSleep < minSleep {
		maxSleep = minSleep
	}

	sleep := minSleep + int32(p.rng.Int31n(maxSleep-minSleep+1))
	if sleep > p.maxMs {
		sleep = p.maxMs
	}

	p.lastBackoff = sleep
	return sleep
}

// Reset resets the backoff state
func (p *DecorrelatedJitterBackoffPolicy) Reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.lastBackoff = p.baseMs
}

// CanRetryBackoffInPthread implements RetryPolicy
func (p *DecorrelatedJitterBackoffPolicy) CanRetryBackoffInPthread() bool {
	return true
}

// HttpRetryPolicy is a custom retry policy for HTTP errors
type HttpRetryPolicy struct {
	RpcRetryPolicy
	retryableStatusCodes map[int]bool
}

// NewHttpRetryPolicy creates a new HttpRetryPolicy
func NewHttpRetryPolicy(retryableCodes ...int) *HttpRetryPolicy {
	codes := make(map[int]bool)
	for _, code := range retryableCodes {
		codes[code] = true
	}
	// Default retryable codes
	if len(codes) == 0 {
		codes[408] = true // Request Timeout
		codes[429] = true // Too Many Requests
		codes[500] = true // Internal Server Error
		codes[502] = true // Bad Gateway
		codes[503] = true // Service Unavailable
		codes[504] = true // Gateway Timeout
	}
	return &HttpRetryPolicy{
		retryableStatusCodes: codes,
	}
}

// DoRetry implements RetryPolicy
func (p *HttpRetryPolicy) DoRetry(cntl *controller.Controller) bool {
	if cntl == nil {
		return false
	}

	// Check HTTP status code
	httpCode := cntl.HttpStatusCode()
	if httpCode != 0 && p.retryableStatusCodes[httpCode] {
		return true
	}

	// Fall back to default retry logic
	return p.RpcRetryPolicy.DoRetry(cntl)
}

// DefaultRetryPolicy returns the default retry policy
func DefaultRetryPolicy() RetryPolicy {
	return NewRpcRetryPolicy()
}

// PerformBackoff performs the backoff wait
func PerformBackoff(policy RetryPolicy, cntl *controller.Controller) {
	if policy == nil {
		return
	}

	backoffMs := policy.GetBackoffTimeMs(cntl)
	if backoffMs <= 0 {
		return
	}

	time.Sleep(time.Duration(backoffMs) * time.Millisecond)
}

// BackupRequestPolicy defines when to send backup requests
type BackupRequestPolicy interface {
	// GetBackupRequestMs returns the time in milliseconds before sending backup request
	GetBackupRequestMs(cntl *controller.Controller) int32

	// DoBackup returns true if a backup request should be sent
	DoBackup(cntl *controller.Controller) bool

	// OnRPCEnd is called when RPC ends, for collecting statistics
	OnRPCEnd(cntl *controller.Controller)
}

// FixedBackupRequestPolicy sends backup request after fixed time
type FixedBackupRequestPolicy struct {
	backupRequestMs int32
}

// NewFixedBackupRequestPolicy creates a new FixedBackupRequestPolicy
func NewFixedBackupRequestPolicy(backupRequestMs int32) *FixedBackupRequestPolicy {
	return &FixedBackupRequestPolicy{
		backupRequestMs: backupRequestMs,
	}
}

// GetBackupRequestMs implements BackupRequestPolicy
func (p *FixedBackupRequestPolicy) GetBackupRequestMs(cntl *controller.Controller) int32 {
	return p.backupRequestMs
}

// DoBackup implements BackupRequestPolicy
func (p *FixedBackupRequestPolicy) DoBackup(cntl *controller.Controller) bool {
	return true
}

// OnRPCEnd implements BackupRequestPolicy
func (p *FixedBackupRequestPolicy) OnRPCEnd(cntl *controller.Controller) {
	// No-op for fixed policy
}

// AdaptiveBackupRequestPolicy adjusts backup request time based on latency
type AdaptiveBackupRequestPolicy struct {
	mu              sync.Mutex
	percentile      float64
	minBackupMs     int32
	maxBackupMs     int32
	latencies       []time.Duration
	maxSamples      int
	currentBackupMs int32
}

// NewAdaptiveBackupRequestPolicy creates a new AdaptiveBackupRequestPolicy
func NewAdaptiveBackupRequestPolicy(percentile float64, minBackupMs, maxBackupMs int32) *AdaptiveBackupRequestPolicy {
	if percentile <= 0 || percentile > 1 {
		percentile = 0.95 // Default P95
	}
	return &AdaptiveBackupRequestPolicy{
		percentile:      percentile,
		minBackupMs:     minBackupMs,
		maxBackupMs:     maxBackupMs,
		maxSamples:      1000,
		currentBackupMs: maxBackupMs,
	}
}

// GetBackupRequestMs implements BackupRequestPolicy
func (p *AdaptiveBackupRequestPolicy) GetBackupRequestMs(cntl *controller.Controller) int32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.currentBackupMs
}

// DoBackup implements BackupRequestPolicy
func (p *AdaptiveBackupRequestPolicy) DoBackup(cntl *controller.Controller) bool {
	return true
}

// OnRPCEnd implements BackupRequestPolicy
func (p *AdaptiveBackupRequestPolicy) OnRPCEnd(cntl *controller.Controller) {
	if cntl == nil {
		return
	}

	latency := cntl.Latency()
	if latency <= 0 {
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	// Add latency sample
	p.latencies = append(p.latencies, latency)
	if len(p.latencies) > p.maxSamples {
		p.latencies = p.latencies[1:]
	}

	// Recalculate backup time based on percentile
	if len(p.latencies) >= 10 {
		sorted := make([]time.Duration, len(p.latencies))
		copy(sorted, p.latencies)
		// Simple bubble sort for small arrays
		for i := 0; i < len(sorted)-1; i++ {
			for j := i + 1; j < len(sorted); j++ {
				if sorted[j] < sorted[i] {
					sorted[i], sorted[j] = sorted[j], sorted[i]
				}
			}
		}

		idx := int(float64(len(sorted)) * p.percentile)
		if idx >= len(sorted) {
			idx = len(sorted) - 1
		}

		backupMs := int32(sorted[idx].Milliseconds())
		if backupMs < p.minBackupMs {
			backupMs = p.minBackupMs
		}
		if backupMs > p.maxBackupMs {
			backupMs = p.maxBackupMs
		}
		p.currentBackupMs = backupMs
	}
}
