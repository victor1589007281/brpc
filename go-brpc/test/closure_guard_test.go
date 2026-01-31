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

	"go-brpc/brpc/closure"
)

func TestClosureGuardBasic(t *testing.T) {
	called := false
	done := func() {
		called = true
	}

	func() {
		guard := closure.NewClosureGuard(done)
		defer guard.Run()
		// Do some work
	}()

	if !called {
		t.Error("Closure should be called on guard destruction")
	}
}

func TestClosureGuardReleased(t *testing.T) {
	called := false
	done := func() {
		called = true
	}

	func() {
		guard := closure.NewClosureGuard(done)
		guard.Release() // Release the closure
		defer guard.Run()
	}()

	if called {
		t.Error("Closure should not be called after release")
	}
}

func TestClosureGuardReset(t *testing.T) {
	called1 := false
	called2 := false

	done1 := func() { called1 = true }
	done2 := func() { called2 = true }

	func() {
		guard := closure.NewClosureGuard(done1)
		guard.Reset(done2) // Replace with new closure
		defer guard.Run()
	}()

	if called1 {
		t.Error("Original closure should not be called")
	}

	if !called2 {
		t.Error("New closure should be called")
	}
}

func TestClosureGuardResetNil(t *testing.T) {
	called := false
	done := func() { called = true }

	func() {
		guard := closure.NewClosureGuard(done)
		guard.Reset(nil) // Clear the closure
		defer guard.Run()
	}()

	if called {
		t.Error("Closure should not be called after reset to nil")
	}
}

func TestClosureGuardRunManually(t *testing.T) {
	count := 0
	done := func() { count++ }

	guard := closure.NewClosureGuard(done)
	guard.Run() // Run manually
	guard.Run() // Run again (should do nothing)

	if count != 1 {
		t.Errorf("Closure should be called exactly once, got %d", count)
	}
}

func TestClosureGuardPanic(t *testing.T) {
	called := false
	done := func() { called = true }

	defer func() {
		if !called {
			t.Error("Closure should be called even after panic")
		}
		recover() // Recover from panic
	}()

	guard := closure.NewClosureGuard(done)
	defer guard.Run()
	panic("test panic")
}

func TestClosureGuardWithError(t *testing.T) {
	var capturedErr error
	done := func(err error) {
		capturedErr = err
	}

	func() {
		guard := closure.NewClosureGuardWithError(done)
		guard.SetError(nil) // No error
		defer guard.Run()
	}()

	if capturedErr != nil {
		t.Errorf("Expected nil error, got %v", capturedErr)
	}
}

func TestClosureGuardWithErrorSet(t *testing.T) {
	var capturedErr error
	done := func(err error) {
		capturedErr = err
	}

	testErr := closure.NewError("test error")

	func() {
		guard := closure.NewClosureGuardWithError(done)
		guard.SetError(testErr)
		defer guard.Run()
	}()

	if capturedErr != testErr {
		t.Errorf("Expected test error, got %v", capturedErr)
	}
}

func TestClosureGuardMultipleReset(t *testing.T) {
	calls := []int{}

	func() {
		guard := closure.NewClosureGuard(func() { calls = append(calls, 1) })
		guard.Reset(func() { calls = append(calls, 2) })
		guard.Reset(func() { calls = append(calls, 3) })
		defer guard.Run()
	}()

	if len(calls) != 1 {
		t.Errorf("Expected 1 call, got %d", len(calls))
	}

	if calls[0] != 3 {
		t.Errorf("Expected last closure (3) to be called, got %d", calls[0])
	}
}

func TestNilClosureGuard(t *testing.T) {
	// Should not panic with nil closure
	guard := closure.NewClosureGuard(nil)
	guard.Run()
}
