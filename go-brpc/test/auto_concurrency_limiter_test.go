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

func TestAutoConcurrencyLimiter(t *testing.T) {
	opts := &ratelimiter.AutoConcurrencyLimiterOptions{
		MinConcurrency:    2,
		MaxConcurrency:    100,
		InitialConcurrency: 10,
		SampleIntervalMs:  100,
		Alpha:             0.5,
		Beta:              1.5,
	}
	
	limiter := ratelimiter.NewAutoConcurrencyLimiter(opts)
	defer limiter.Stop()
	
	// Initial max should be 10
	if limiter.MaxConcurrency() != 10 {
		t.Errorf("Expected initial max concurrency 10, got %d", limiter.MaxConcurrency())
	}
	
	// Acquire permits
	acquired := 0
	for i := 0; i < 15; i++ {
		if limiter.TryAcquire() {
			acquired++
		}
	}
	
	if acquired != 10 {
		t.Errorf("Expected to acquire 10, got %d", acquired)
	}
	
	if limiter.CurrentConcurrency() != 10 {
		t.Errorf("Expected current concurrency 10, got %d", limiter.CurrentConcurrency())
	}
	
	// Release with latency
	for i := 0; i < 10; i++ {
		limiter.Release(time.Millisecond * 10)
	}
	
	if limiter.CurrentConcurrency() != 0 {
		t.Errorf("Expected current concurrency 0, got %d", limiter.CurrentConcurrency())
	}
}

func TestAutoConcurrencyLimiterAdjustment(t *testing.T) {
	opts := &ratelimiter.AutoConcurrencyLimiterOptions{
		MinConcurrency:    5,
		MaxConcurrency:    50,
		InitialConcurrency: 20,
		SampleIntervalMs:  50,
		Alpha:             0.5,
		Beta:              1.5,
	}
	
	limiter := ratelimiter.NewAutoConcurrencyLimiter(opts)
	defer limiter.Stop()
	
	// Simulate some traffic with low latency
	for j := 0; j < 3; j++ {
		for i := 0; i < 20; i++ {
			if limiter.TryAcquire() {
				limiter.Release(time.Millisecond * 5)
			}
		}
		time.Sleep(time.Millisecond * 60) // Wait for adjustment
	}
	
	// Max concurrency should have adjusted
	newMax := limiter.MaxConcurrency()
	t.Logf("Max concurrency after low latency: %d", newMax)
}

func TestTimeoutConcurrencyLimiter(t *testing.T) {
	limiter := ratelimiter.NewTimeoutConcurrencyLimiter(5, 50, 0.1)
	defer limiter.Stop()
	
	// Acquire and release without timeout
	for i := 0; i < 100; i++ {
		if limiter.TryAcquire() {
			limiter.Release(false)
		}
	}
	
	// Max should stay high with no timeouts
	max := limiter.MaxConcurrency()
	if max < 5 {
		t.Errorf("Max concurrency should be at least 5, got %d", max)
	}
	
	// Simulate timeouts
	for i := 0; i < 50; i++ {
		if limiter.TryAcquire() {
			limiter.Release(true) // timeout
		}
	}
	
	// Max should decrease due to timeouts
	newMax := limiter.MaxConcurrency()
	t.Logf("Max concurrency after timeouts: %d", newMax)
}

func TestConstantConcurrencyLimiter(t *testing.T) {
	limiter := ratelimiter.NewConstantConcurrencyLimiter(5)
	
	// Acquire 5
	acquired := 0
	for i := 0; i < 10; i++ {
		if limiter.TryAcquire() {
			acquired++
		}
	}
	
	if acquired != 5 {
		t.Errorf("Expected to acquire 5, got %d", acquired)
	}
	
	// Release all
	for i := 0; i < 5; i++ {
		limiter.Release()
	}
	
	if limiter.CurrentConcurrency() != 0 {
		t.Errorf("Expected current 0, got %d", limiter.CurrentConcurrency())
	}
	
	// Update max
	limiter.SetMaxConcurrency(10)
	if limiter.MaxConcurrency() != 10 {
		t.Errorf("Expected max 10, got %d", limiter.MaxConcurrency())
	}
}

func TestAutoConcurrencyLimiterWithDefaultOptions(t *testing.T) {
	opts := ratelimiter.DefaultAutoConcurrencyLimiterOptions()
	if opts.MinConcurrency != 4 {
		t.Errorf("Expected min 4, got %d", opts.MinConcurrency)
	}
	if opts.MaxConcurrency != 1000 {
		t.Errorf("Expected max 1000, got %d", opts.MaxConcurrency)
	}
	
	limiter := ratelimiter.NewAutoConcurrencyLimiter(opts)
	defer limiter.Stop()
	
	if limiter.MaxConcurrency() != 20 { // InitialConcurrency
		t.Errorf("Expected initial 20, got %d", limiter.MaxConcurrency())
	}
}
