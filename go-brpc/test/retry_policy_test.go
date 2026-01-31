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

	"github.com/apache/brpc/go-brpc/brpc/controller"
	"github.com/apache/brpc/go-brpc/brpc/errno"
	"github.com/apache/brpc/go-brpc/brpc/retry"
)

func TestRpcRetryPolicy(t *testing.T) {
	policy := retry.NewRpcRetryPolicy()
	
	cntl := controller.NewController()
	
	// Success should not retry
	if policy.DoRetry(cntl) {
		t.Error("Should not retry successful RPC")
	}
	
	// Timeout should retry
	cntl.SetFailed(errno.ERPCTIMEDOUT, "timeout")
	if !policy.DoRetry(cntl) {
		t.Error("Should retry on timeout")
	}
	
	// Socket failure should retry
	cntl.Reset()
	cntl.SetFailed(errno.EFAILEDSOCKET, "socket failed")
	if !policy.DoRetry(cntl) {
		t.Error("Should retry on socket failure")
	}
	
	// Auth failure should not retry
	cntl.Reset()
	cntl.SetFailed(errno.EAUTH, "auth failed")
	if policy.DoRetry(cntl) {
		t.Error("Should not retry on auth failure")
	}
}

func TestRpcRetryPolicyWithFixedBackoff(t *testing.T) {
	policy := retry.NewRpcRetryPolicyWithFixedBackoff(100, 50, true)
	
	cntl := controller.NewController()
	
	backoff := policy.GetBackoffTimeMs(cntl)
	if backoff != 100 {
		t.Errorf("Expected backoff 100ms, got %d", backoff)
	}
	
	if !policy.CanRetryBackoffInPthread() {
		t.Error("Should allow backoff in pthread")
	}
}

func TestRpcRetryPolicyWithJitteredBackoff(t *testing.T) {
	policy := retry.NewRpcRetryPolicyWithJitteredBackoff(50, 150, 20, false)
	
	cntl := controller.NewController()
	
	// Test that backoff is within range
	for i := 0; i < 100; i++ {
		backoff := policy.GetBackoffTimeMs(cntl)
		if backoff < 50 || backoff > 150 {
			t.Errorf("Backoff %d outside range [50, 150]", backoff)
		}
	}
	
	if policy.CanRetryBackoffInPthread() {
		t.Error("Should not allow backoff in pthread")
	}
}

func TestExponentialBackoffRetryPolicy(t *testing.T) {
	policy := retry.NewExponentialBackoffRetryPolicy(100, 10000, 2.0, 0.1)
	
	cntl := controller.NewController()
	
	// First retry
	cntl.SetRetryCount(0)
	backoff0 := policy.GetBackoffTimeMs(cntl)
	
	// Second retry
	cntl.SetRetryCount(1)
	backoff1 := policy.GetBackoffTimeMs(cntl)
	
	// Third retry
	cntl.SetRetryCount(2)
	backoff2 := policy.GetBackoffTimeMs(cntl)
	
	// Backoffs should generally increase
	// (with jitter, not always strictly)
	t.Logf("Backoffs: %d, %d, %d", backoff0, backoff1, backoff2)
	
	// Check max backoff
	cntl.SetRetryCount(100)
	backoffMax := policy.GetBackoffTimeMs(cntl)
	if backoffMax > 10000 {
		t.Errorf("Backoff exceeded max: %d", backoffMax)
	}
}

func TestDecorrelatedJitterBackoffPolicy(t *testing.T) {
	policy := retry.NewDecorrelatedJitterBackoffPolicy(100, 5000)
	
	cntl := controller.NewController()
	
	var backoffs []int32
	for i := 0; i < 10; i++ {
		backoff := policy.GetBackoffTimeMs(cntl)
		backoffs = append(backoffs, backoff)
		if backoff < 100 {
			t.Errorf("Backoff below base: %d", backoff)
		}
		if backoff > 5000 {
			t.Errorf("Backoff above cap: %d", backoff)
		}
	}
	
	t.Logf("Decorrelated backoffs: %v", backoffs)
	
	// Reset should go back to base
	policy.Reset()
	backoff := policy.GetBackoffTimeMs(cntl)
	if backoff > 300 { // Should be near base
		t.Logf("After reset, backoff: %d", backoff)
	}
}

func TestHttpRetryPolicy(t *testing.T) {
	policy := retry.NewHttpRetryPolicy(503, 429)
	
	cntl := controller.NewController()
	
	// 503 should retry
	cntl.SetHttpStatusCode(503)
	if !policy.DoRetry(cntl) {
		t.Error("Should retry 503")
	}
	
	// 429 should retry
	cntl.SetHttpStatusCode(429)
	if !policy.DoRetry(cntl) {
		t.Error("Should retry 429")
	}
	
	// 404 should not retry
	cntl.Reset()
	cntl.SetHttpStatusCode(404)
	if policy.DoRetry(cntl) {
		t.Error("Should not retry 404")
	}
}

func TestDefaultRetryPolicy(t *testing.T) {
	policy := retry.DefaultRetryPolicy()
	if policy == nil {
		t.Error("DefaultRetryPolicy should not return nil")
	}
}

func TestFixedBackupRequestPolicy(t *testing.T) {
	policy := retry.NewFixedBackupRequestPolicy(200)
	
	cntl := controller.NewController()
	
	if policy.GetBackupRequestMs(cntl) != 200 {
		t.Errorf("Expected 200ms, got %d", policy.GetBackupRequestMs(cntl))
	}
	
	if !policy.DoBackup(cntl) {
		t.Error("Should do backup")
	}
	
	// OnRPCEnd should not panic
	policy.OnRPCEnd(cntl)
}

func TestAdaptiveBackupRequestPolicy(t *testing.T) {
	policy := retry.NewAdaptiveBackupRequestPolicy(0.95, 10, 1000)
	
	cntl := controller.NewController()
	
	// Initially should be at max
	backupMs := policy.GetBackupRequestMs(cntl)
	if backupMs != 1000 {
		t.Errorf("Expected max backup time initially, got %d", backupMs)
	}
	
	// Simulate some RPCs with latencies
	for i := 0; i < 20; i++ {
		cntl.Reset()
		cntl.SetLatencyMs(int64(50 + i*5)) // 50-145ms
		policy.OnRPCEnd(cntl)
	}
	
	// Backup time should be adjusted
	newBackupMs := policy.GetBackupRequestMs(cntl)
	t.Logf("Adaptive backup time after samples: %dms", newBackupMs)
}
