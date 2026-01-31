package test

import (
	"go-brpc/brpc/concurrency"
	"testing"
)

func TestAdaptiveMaxConcurrencyUnlimited(t *testing.T) {
	amc := concurrency.NewAdaptiveMaxConcurrency()

	if !amc.IsUnlimited() {
		t.Error("Default should be unlimited")
	}
	if amc.Int() != 0 {
		t.Error("Unlimited should return 0")
	}
	if amc.Type() != concurrency.UnlimitedStr {
		t.Errorf("Expected type %s, got %s", concurrency.UnlimitedStr, amc.Type())
	}
}

func TestAdaptiveMaxConcurrencyFromInt(t *testing.T) {
	amc := concurrency.NewAdaptiveMaxConcurrencyFromInt(100)

	if amc.IsUnlimited() {
		t.Error("Should not be unlimited")
	}
	if amc.Int() != 100 {
		t.Errorf("Expected 100, got %d", amc.Int())
	}
	if amc.Type() != concurrency.ConstantStr {
		t.Errorf("Expected type %s, got %s", concurrency.ConstantStr, amc.Type())
	}
	if amc.Value() != "100" {
		t.Errorf("Expected value '100', got '%s'", amc.Value())
	}
}

func TestAdaptiveMaxConcurrencyFromString(t *testing.T) {
	tests := []struct {
		input        string
		expectedInt  int
		expectedType string
		unlimited    bool
	}{
		{"unlimited", 0, concurrency.UnlimitedStr, true},
		{"0", 0, concurrency.UnlimitedStr, true},
		{"", 0, concurrency.UnlimitedStr, true},
		{"100", 100, concurrency.ConstantStr, false},
		{"auto", -1, "user-defined", false},
	}

	for _, tt := range tests {
		amc := concurrency.NewAdaptiveMaxConcurrencyFromString(tt.input)
		if amc.Int() != tt.expectedInt {
			t.Errorf("Input %q: expected int %d, got %d", tt.input, tt.expectedInt, amc.Int())
		}
		if amc.Type() != tt.expectedType {
			t.Errorf("Input %q: expected type %s, got %s", tt.input, tt.expectedType, amc.Type())
		}
		if amc.IsUnlimited() != tt.unlimited {
			t.Errorf("Input %q: expected unlimited %v, got %v", tt.input, tt.unlimited, amc.IsUnlimited())
		}
	}
}

func TestAdaptiveMaxConcurrencySetInt(t *testing.T) {
	amc := concurrency.NewAdaptiveMaxConcurrency()
	amc.SetInt(50)

	if amc.Int() != 50 {
		t.Errorf("Expected 50, got %d", amc.Int())
	}

	amc.SetInt(0)
	if !amc.IsUnlimited() {
		t.Error("Setting 0 should make it unlimited")
	}
}

func TestAdaptiveMaxConcurrencyEquals(t *testing.T) {
	amc := concurrency.NewAdaptiveMaxConcurrencyFromString("unlimited")

	if !amc.Equals("unlimited") {
		t.Error("Should equal 'unlimited'")
	}
	if !amc.Equals("Unlimited") {
		t.Error("Should equal 'Unlimited' (case insensitive)")
	}
	if amc.Equals("100") {
		t.Error("Should not equal '100'")
	}
}

func TestSimpleConcurrencyLimiter(t *testing.T) {
	limiter := concurrency.NewSimpleConcurrencyLimiter(2)

	if limiter.MaxConcurrency() != 2 {
		t.Errorf("Expected max 2, got %d", limiter.MaxConcurrency())
	}

	// Acquire first
	if !limiter.Acquire() {
		t.Error("First acquire should succeed")
	}
	if limiter.CurrentConcurrency() != 1 {
		t.Errorf("Expected current 1, got %d", limiter.CurrentConcurrency())
	}

	// Acquire second
	if !limiter.Acquire() {
		t.Error("Second acquire should succeed")
	}
	if limiter.CurrentConcurrency() != 2 {
		t.Errorf("Expected current 2, got %d", limiter.CurrentConcurrency())
	}

	// Third should fail
	if limiter.Acquire() {
		t.Error("Third acquire should fail")
	}

	// Release and try again
	limiter.Release()
	if limiter.CurrentConcurrency() != 1 {
		t.Errorf("Expected current 1 after release, got %d", limiter.CurrentConcurrency())
	}

	if !limiter.Acquire() {
		t.Error("Acquire after release should succeed")
	}
}

func TestSimpleConcurrencyLimiterUnlimited(t *testing.T) {
	limiter := concurrency.NewSimpleConcurrencyLimiter(0)

	// With max 0, should always allow
	for i := 0; i < 100; i++ {
		if !limiter.Acquire() {
			t.Error("Unlimited limiter should always allow")
		}
	}
}
