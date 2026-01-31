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
	"errors"
	"testing"
	"time"

	"github.com/apache/brpc/go-brpc/brpc/circuit"
)

func TestCircuitBreakerBasic(t *testing.T) {
	cb := circuit.NewCircuitBreaker("test", nil)
	
	// Initially closed
	if cb.State() != circuit.StateClosed {
		t.Errorf("Expected CLOSED state, got %s", cb.State())
	}
	
	// Should allow requests
	if !cb.Allow() {
		t.Error("Should allow requests when closed")
	}
	
	// Record successes
	for i := 0; i < 10; i++ {
		cb.RecordSuccess()
	}
	
	// Should still be closed
	if cb.State() != circuit.StateClosed {
		t.Errorf("Expected CLOSED state after successes")
	}
}

func TestCircuitBreakerOpen(t *testing.T) {
	opts := &circuit.CircuitBreakerOptions{
		FailureThreshold:      3,
		SuccessThreshold:      2,
		OpenTimeout:           time.Millisecond * 100,
		WindowSize:            100,
		FailureRateThreshold:  0.5,
		MinimumRequests:       5,
		HalfOpenMaxConcurrent: 2,
	}
	cb := circuit.NewCircuitBreaker("test", opts)
	
	// Record failures to open circuit
	for i := 0; i < 5; i++ {
		cb.RecordFailure()
	}
	
	// Should be open now
	if cb.State() != circuit.StateOpen {
		t.Errorf("Expected OPEN state after failures, got %s", cb.State())
	}
	
	// Should reject requests
	if cb.Allow() {
		t.Error("Should reject requests when open")
	}
	
	// Wait for timeout
	time.Sleep(time.Millisecond * 150)
	
	// Should transition to half-open and allow request
	if !cb.Allow() {
		t.Error("Should allow request after timeout (half-open)")
	}
	
	if cb.State() != circuit.StateHalfOpen {
		t.Errorf("Expected HALF_OPEN state, got %s", cb.State())
	}
}

func TestCircuitBreakerHalfOpen(t *testing.T) {
	opts := &circuit.CircuitBreakerOptions{
		FailureThreshold:      2,
		SuccessThreshold:      2,
		OpenTimeout:           time.Millisecond * 50,
		WindowSize:            100,
		FailureRateThreshold:  0.5,
		MinimumRequests:       3,
		HalfOpenMaxConcurrent: 3,
	}
	cb := circuit.NewCircuitBreaker("test", opts)
	
	// Open the circuit
	for i := 0; i < 3; i++ {
		cb.RecordFailure()
	}
	
	// Wait for timeout
	time.Sleep(time.Millisecond * 60)
	
	// Should be half-open
	cb.Allow()
	if cb.State() != circuit.StateHalfOpen {
		t.Errorf("Expected HALF_OPEN state")
	}
	
	// Record successes to close
	cb.RecordSuccess()
	cb.RecordSuccess()
	
	// Should be closed again
	if cb.State() != circuit.StateClosed {
		t.Errorf("Expected CLOSED state after recovery, got %s", cb.State())
	}
}

func TestCircuitBreakerExecute(t *testing.T) {
	cb := circuit.NewCircuitBreaker("test", nil)
	
	// Execute successful function
	err := cb.Execute(func() error {
		return nil
	})
	if err != nil {
		t.Errorf("Execute should succeed: %v", err)
	}
	
	// Execute failing function
	testErr := errors.New("test error")
	err = cb.Execute(func() error {
		return testErr
	})
	if err != testErr {
		t.Errorf("Execute should return error: %v", err)
	}
}

func TestCircuitBreakerExecuteWithFallback(t *testing.T) {
	opts := &circuit.CircuitBreakerOptions{
		FailureThreshold:      2,
		SuccessThreshold:      1,
		OpenTimeout:           time.Second,
		WindowSize:            100,
		FailureRateThreshold:  0.5,
		MinimumRequests:       1,
		HalfOpenMaxConcurrent: 1,
	}
	cb := circuit.NewCircuitBreaker("test", opts)
	
	// Open the circuit
	for i := 0; i < 3; i++ {
		cb.RecordFailure()
	}
	
	// Execute with fallback when open
	fallbackCalled := false
	err := cb.ExecuteWithFallback(
		func() error {
			return errors.New("should not be called")
		},
		func() error {
			fallbackCalled = true
			return nil
		},
	)
	
	if !fallbackCalled {
		t.Error("Fallback should be called when circuit is open")
	}
	if err != nil {
		t.Errorf("Fallback returned error: %v", err)
	}
}

func TestCircuitBreakerStats(t *testing.T) {
	cb := circuit.NewCircuitBreaker("test", nil)
	
	// Record some calls
	for i := 0; i < 10; i++ {
		cb.RecordSuccess()
	}
	for i := 0; i < 5; i++ {
		cb.RecordFailure()
	}
	
	successes, failures, rate := cb.Stats()
	if successes != 10 {
		t.Errorf("Expected 10 successes, got %d", successes)
	}
	if failures != 5 {
		t.Errorf("Expected 5 failures, got %d", failures)
	}
	expectedRate := 5.0 / 15.0
	if rate < expectedRate-0.01 || rate > expectedRate+0.01 {
		t.Errorf("Expected failure rate ~%.2f, got %.2f", expectedRate, rate)
	}
}

func TestCircuitBreakerReset(t *testing.T) {
	cb := circuit.NewCircuitBreaker("test", nil)
	
	// Record failures and open
	for i := 0; i < 10; i++ {
		cb.RecordFailure()
	}
	
	// Reset
	cb.Reset()
	
	// Should be closed again
	if cb.State() != circuit.StateClosed {
		t.Errorf("Expected CLOSED state after reset")
	}
	
	successes, failures, _ := cb.Stats()
	if successes != 0 || failures != 0 {
		t.Error("Stats should be reset")
	}
}

func TestCircuitBreakerGroup(t *testing.T) {
	group := circuit.NewCircuitBreakerGroup(nil)
	
	cb1 := group.Get("service1")
	cb2 := group.Get("service2")
	cb3 := group.Get("service1") // Same as cb1
	
	if cb1 != cb3 {
		t.Error("Same key should return same circuit breaker")
	}
	if cb1 == cb2 {
		t.Error("Different keys should return different circuit breakers")
	}
	
	all := group.All()
	if len(all) != 2 {
		t.Errorf("Expected 2 circuit breakers, got %d", len(all))
	}
	
	group.Remove("service1")
	all = group.All()
	if len(all) != 1 {
		t.Errorf("Expected 1 circuit breaker after removal, got %d", len(all))
	}
}

func TestCircuitBreakerStateCallback(t *testing.T) {
	opts := &circuit.CircuitBreakerOptions{
		FailureThreshold:      2,
		SuccessThreshold:      1,
		OpenTimeout:           time.Millisecond * 50,
		WindowSize:            100,
		FailureRateThreshold:  0.5,
		MinimumRequests:       1,
		HalfOpenMaxConcurrent: 1,
	}
	cb := circuit.NewCircuitBreaker("test", opts)
	
	stateChanges := make([]circuit.CircuitState, 0)
	cb.SetOnStateChange(func(from, to circuit.CircuitState) {
		stateChanges = append(stateChanges, to)
	})
	
	// Trigger state changes
	for i := 0; i < 3; i++ {
		cb.RecordFailure()
	}
	
	time.Sleep(time.Millisecond * 60)
	cb.Allow() // Transition to half-open
	cb.RecordSuccess()
	
	time.Sleep(time.Millisecond * 10) // Wait for callback
	
	if len(stateChanges) < 2 {
		t.Errorf("Expected at least 2 state changes, got %d", len(stateChanges))
	}
}

func TestProbabilisticCircuitBreaker(t *testing.T) {
	pcb := circuit.NewProbabilisticCircuitBreaker("test", 2.0, 1000)
	
	// Initially should allow most requests
	allowCount := 0
	for i := 0; i < 100; i++ {
		if pcb.Allow() {
			allowCount++
			pcb.RecordSuccess()
		}
	}
	
	if allowCount < 90 {
		t.Errorf("Expected most requests allowed initially, got %d", allowCount)
	}
	
	// Record failures
	for i := 0; i < 50; i++ {
		if pcb.Allow() {
			pcb.RecordFailure()
		}
	}
	
	// Rejection probability should increase
	prob := pcb.RejectProbability()
	if prob < 0 {
		t.Errorf("Rejection probability should be >= 0, got %f", prob)
	}
}
