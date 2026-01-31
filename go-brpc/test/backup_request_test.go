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
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"go-brpc/brpc/retry"
)

func TestFixedBackupRequestPolicy(t *testing.T) {
	policy := retry.NewFixedBackupRequestPolicy(100 * time.Millisecond)

	delay := policy.GetBackupDelay()
	if delay != 100*time.Millisecond {
		t.Errorf("Expected 100ms, got %v", delay)
	}
}

func TestPercentileBackupRequestPolicy(t *testing.T) {
	policy := retry.NewPercentileBackupRequestPolicy(0.95, 10*time.Millisecond, 1*time.Second)

	// Add some latency samples
	for i := 0; i < 100; i++ {
		policy.AddLatency(time.Duration(i) * time.Millisecond)
	}

	delay := policy.GetBackupDelay()

	// 95th percentile of 0-99ms should be around 95ms
	if delay < 90*time.Millisecond || delay > 100*time.Millisecond {
		t.Errorf("Expected delay around 95ms, got %v", delay)
	}
}

func TestPercentileBackupRequestPolicyMinMax(t *testing.T) {
	policy := retry.NewPercentileBackupRequestPolicy(0.95, 50*time.Millisecond, 200*time.Millisecond)

	// Add very fast latencies
	for i := 0; i < 100; i++ {
		policy.AddLatency(1 * time.Millisecond)
	}

	delay := policy.GetBackupDelay()
	if delay != 50*time.Millisecond {
		t.Errorf("Expected min delay 50ms, got %v", delay)
	}

	// Reset with very slow latencies
	policy = retry.NewPercentileBackupRequestPolicy(0.95, 50*time.Millisecond, 200*time.Millisecond)
	for i := 0; i < 100; i++ {
		policy.AddLatency(500 * time.Millisecond)
	}

	delay = policy.GetBackupDelay()
	if delay != 200*time.Millisecond {
		t.Errorf("Expected max delay 200ms, got %v", delay)
	}
}

func TestBackupRequestExecutorFastPrimary(t *testing.T) {
	policy := retry.NewFixedBackupRequestPolicy(100 * time.Millisecond)
	executor := retry.NewBackupRequestExecutor(policy, 1)

	var primaryCalled, backupCalled atomic.Int32

	result := executor.Execute(context.Background(), func(ctx context.Context, isBackup bool) (interface{}, error) {
		if isBackup {
			backupCalled.Add(1)
		} else {
			primaryCalled.Add(1)
		}
		// Fast response
		return "success", nil
	})

	if result.Error != nil {
		t.Errorf("Unexpected error: %v", result.Error)
	}

	if result.Value != "success" {
		t.Errorf("Expected 'success', got %v", result.Value)
	}

	if result.IsBackup {
		t.Error("Should not be backup result")
	}

	// Wait a bit for backup to potentially fire
	time.Sleep(150 * time.Millisecond)

	if backupCalled.Load() > 0 {
		t.Log("Backup was called but result was from primary")
	}
}

func TestBackupRequestExecutorSlowPrimary(t *testing.T) {
	policy := retry.NewFixedBackupRequestPolicy(50 * time.Millisecond)
	executor := retry.NewBackupRequestExecutor(policy, 1)

	result := executor.Execute(context.Background(), func(ctx context.Context, isBackup bool) (interface{}, error) {
		if !isBackup {
			// Primary is slow
			time.Sleep(200 * time.Millisecond)
		}
		return isBackup, nil
	})

	if result.Error != nil {
		t.Errorf("Unexpected error: %v", result.Error)
	}

	// Backup should have responded first
	if !result.IsBackup {
		t.Error("Expected backup result (faster)")
	}
}

func TestBackupRequestExecutorContextCancel(t *testing.T) {
	policy := retry.NewFixedBackupRequestPolicy(50 * time.Millisecond)
	executor := retry.NewBackupRequestExecutor(policy, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	result := executor.Execute(ctx, func(ctx context.Context, isBackup bool) (interface{}, error) {
		time.Sleep(100 * time.Millisecond)
		return "done", nil
	})

	if result.Error != context.DeadlineExceeded {
		t.Errorf("Expected context deadline exceeded, got %v", result.Error)
	}
}

func TestHedgedRequestExecutor(t *testing.T) {
	executor := retry.NewHedgedRequestExecutor(3, 50*time.Millisecond)

	var callCount atomic.Int32

	result := executor.Execute(context.Background(), func(ctx context.Context, isBackup bool) (interface{}, error) {
		callCount.Add(1)
		if !isBackup {
			// First request is slow
			time.Sleep(200 * time.Millisecond)
		}
		return "done", nil
	})

	if result.Error != nil {
		t.Errorf("Unexpected error: %v", result.Error)
	}

	// Should complete successfully
	if result.Value != "done" {
		t.Errorf("Expected 'done', got %v", result.Value)
	}
}

func TestAdaptiveBackupPolicy(t *testing.T) {
	policy := retry.NewAdaptiveBackupPolicy(100*time.Millisecond, 0.9)

	// Initial delay
	delay := policy.GetBackupDelay()
	if delay != 100*time.Millisecond {
		t.Errorf("Expected 100ms initial delay, got %v", delay)
	}

	// Record some failures
	for i := 0; i < 100; i++ {
		policy.RecordResult(false, false)
	}

	// Delay should decrease (more aggressive backup)
	newDelay := policy.GetBackupDelay()
	if newDelay >= delay {
		t.Error("Delay should decrease after failures")
	}

	// Record some successes
	for i := 0; i < 200; i++ {
		policy.RecordResult(true, false)
	}

	// Delay might increase (less aggressive backup)
	// Note: This depends on implementation details
}

func TestBackupRequestWithError(t *testing.T) {
	policy := retry.NewFixedBackupRequestPolicy(50 * time.Millisecond)
	executor := retry.NewBackupRequestExecutor(policy, 1)

	expectedErr := errors.New("test error")

	result := executor.Execute(context.Background(), func(ctx context.Context, isBackup bool) (interface{}, error) {
		return nil, expectedErr
	})

	if result.Error != expectedErr {
		t.Errorf("Expected error '%v', got '%v'", expectedErr, result.Error)
	}
}

func TestDisabledBackupRequest(t *testing.T) {
	// Negative delay disables backup
	policy := &negativeDelayPolicy{}
	executor := retry.NewBackupRequestExecutor(policy, 1)

	var callCount atomic.Int32

	result := executor.Execute(context.Background(), func(ctx context.Context, isBackup bool) (interface{}, error) {
		callCount.Add(1)
		return "done", nil
	})

	if result.Error != nil {
		t.Errorf("Unexpected error: %v", result.Error)
	}

	time.Sleep(100 * time.Millisecond)

	// Only one call should be made (no backup)
	if callCount.Load() != 1 {
		t.Errorf("Expected 1 call, got %d", callCount.Load())
	}
}

type negativeDelayPolicy struct{}

func (p *negativeDelayPolicy) GetBackupDelay() time.Duration {
	return -1
}
