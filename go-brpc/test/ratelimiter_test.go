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

package test

import (
	"testing"
	"time"

	"github.com/apache/brpc/go-brpc/brpc/ratelimiter"
)

func TestTokenBucket(t *testing.T) {
	// 10 tokens per second, capacity 10
	tb := ratelimiter.NewTokenBucket(10, 10)

	// Should be able to acquire 10 tokens immediately
	for i := 0; i < 10; i++ {
		if !tb.Acquire() {
			t.Errorf("Failed to acquire token %d", i)
		}
	}

	// 11th should fail
	if tb.Acquire() {
		t.Error("Should not be able to acquire 11th token")
	}

	// Wait for refill
	time.Sleep(200 * time.Millisecond)

	// Should be able to acquire again
	if !tb.Acquire() {
		t.Error("Should be able to acquire after refill")
	}
}

func TestTokenBucketWithTimeout(t *testing.T) {
	tb := ratelimiter.NewTokenBucket(1, 1)

	// Acquire the only token
	tb.Acquire()

	// Try to acquire with short timeout - should fail
	if tb.AcquireWithTimeout(50 * time.Millisecond) {
		t.Error("Should not acquire with short timeout")
	}

	// Wait for refill
	time.Sleep(1100 * time.Millisecond)

	// Try with longer timeout - should succeed
	if !tb.AcquireWithTimeout(2 * time.Second) {
		t.Error("Should acquire with longer timeout")
	}
}

func TestSlidingWindowCounter(t *testing.T) {
	// 10 requests per second
	sw := ratelimiter.NewSlidingWindowCounter(10, time.Second)

	// Should allow 10 requests
	for i := 0; i < 10; i++ {
		if !sw.Acquire() {
			t.Errorf("Failed to acquire permit %d", i)
		}
	}

	// 11th should fail
	if sw.Acquire() {
		t.Error("Should not allow 11th request in window")
	}
}

func TestLeakyBucket(t *testing.T) {
	// Test basic leaky bucket behavior
	// Due to floating-point precision and timing, we test the leak functionality
	lb := ratelimiter.NewLeakyBucket(10, 5) // 10/s leak rate, capacity 5

	// Initial acquires should succeed (bucket is empty)
	if !lb.Acquire() {
		t.Error("First acquire should succeed")
	}

	// Fill the bucket with many rapid acquires
	successCount := 1
	for i := 0; i < 10; i++ {
		if lb.Acquire() {
			successCount++
		}
	}

	// Should have gotten roughly capacity number of successes
	// (allowing some margin for timing-based leakage)
	if successCount > 6 {
		t.Errorf("Got too many successes: %d, expected around 5", successCount)
	}

	// Test leak functionality - after waiting, should be able to acquire more
	time.Sleep(600 * time.Millisecond) // 10/s * 0.6s = 6 items leaked

	// Should be able to acquire again after leak
	if !lb.Acquire() {
		t.Error("Should allow after leak")
	}

	// Test with AcquireWithTimeout
	lb2 := ratelimiter.NewLeakyBucket(100, 1) // Fast leak, capacity 1
	lb2.Acquire()                              // Fill it

	// Should succeed with timeout (will wait for leak)
	if !lb2.AcquireWithTimeout(50 * time.Millisecond) {
		t.Error("AcquireWithTimeout should succeed after waiting for leak")
	}
}

func TestConcurrencyLimiter(t *testing.T) {
	cl := ratelimiter.NewConcurrencyLimiter(3)

	// Acquire 3 slots
	if !cl.Acquire() {
		t.Error("Should acquire 1st slot")
	}
	if !cl.Acquire() {
		t.Error("Should acquire 2nd slot")
	}
	if !cl.Acquire() {
		t.Error("Should acquire 3rd slot")
	}

	if cl.Current() != 3 {
		t.Errorf("Expected current 3, got %d", cl.Current())
	}

	// 4th should fail
	if cl.Acquire() {
		t.Error("Should not acquire 4th slot")
	}

	// Release one
	cl.Release()

	if cl.Current() != 2 {
		t.Errorf("Expected current 2, got %d", cl.Current())
	}

	// Should be able to acquire again
	if !cl.Acquire() {
		t.Error("Should acquire after release")
	}
}

func TestConcurrencyLimiterWithTimeout(t *testing.T) {
	cl := ratelimiter.NewConcurrencyLimiter(1)

	// Acquire the only slot
	cl.Acquire()

	// Try with timeout - should fail
	if cl.AcquireWithTimeout(50 * time.Millisecond) {
		t.Error("Should not acquire with timeout when full")
	}

	// Release and try again
	go func() {
		time.Sleep(100 * time.Millisecond)
		cl.Release()
	}()

	if !cl.AcquireWithTimeout(500 * time.Millisecond) {
		t.Error("Should acquire after release")
	}
}

func TestAutoConcurrencyLimiter(t *testing.T) {
	cl := ratelimiter.NewAutoConcurrencyLimiter(10)

	// Acquire and release with latency
	for i := 0; i < 10; i++ {
		if cl.Acquire() {
			// Simulate work
			time.Sleep(10 * time.Millisecond)
			cl.ReleaseWithLatency(10000) // 10ms in microseconds
		}
	}

	// Check current is 0 after all releases
	if cl.Current() != 0 {
		t.Errorf("Expected current 0, got %d", cl.Current())
	}
}

func TestRateLimiterNames(t *testing.T) {
	testCases := []struct {
		limiter ratelimiter.RateLimiter
		name    string
	}{
		{ratelimiter.NewTokenBucket(1, 1), "token_bucket"},
		{ratelimiter.NewSlidingWindowCounter(1, time.Second), "sliding_window"},
		{ratelimiter.NewLeakyBucket(1, 1), "leaky_bucket"},
		{ratelimiter.NewConcurrencyLimiter(1), "concurrency"},
		{ratelimiter.NewAutoConcurrencyLimiter(1), "auto_concurrency"},
	}

	for _, tc := range testCases {
		if tc.limiter.Name() != tc.name {
			t.Errorf("Expected name %s, got %s", tc.name, tc.limiter.Name())
		}
	}
}

func BenchmarkTokenBucketAcquire(b *testing.B) {
	tb := ratelimiter.NewTokenBucket(float64(b.N), float64(b.N))

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tb.Acquire()
	}
}

func BenchmarkConcurrencyLimiter(b *testing.B) {
	cl := ratelimiter.NewConcurrencyLimiter(int64(b.N))

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cl.Acquire()
		cl.Release()
	}
}
