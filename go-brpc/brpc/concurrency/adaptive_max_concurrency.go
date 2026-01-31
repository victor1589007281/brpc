// Package concurrency provides adaptive concurrency management.
package concurrency

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
)

// ConcurrencyType represents the type of concurrency limit.
type ConcurrencyType int

const (
	// ConcurrencyUnlimited means no limit.
	ConcurrencyUnlimited ConcurrencyType = iota
	// ConcurrencyConstant means a fixed limit.
	ConcurrencyConstant
	// ConcurrencyUserDefined means a custom limiter.
	ConcurrencyUserDefined
)

// String constants for concurrency types.
const (
	UnlimitedStr = "unlimited"
	ConstantStr  = "constant"
)

// TimeoutConcurrencyConf contains configuration for timeout-based concurrency limiting.
type TimeoutConcurrencyConf struct {
	TimeoutMs      int64
	MaxConcurrency int
}

// ConcurrencyLimiter is an interface for limiting concurrency.
type ConcurrencyLimiter interface {
	// Acquire attempts to acquire a slot. Returns true if successful.
	Acquire() bool
	// Release releases a slot.
	Release()
	// MaxConcurrency returns the maximum concurrency.
	MaxConcurrency() int
}

// AdaptiveMaxConcurrency manages dynamic concurrency limits.
type AdaptiveMaxConcurrency struct {
	mu             sync.RWMutex
	value          string
	maxConcurrency int
	timeoutConf    TimeoutConcurrencyConf
	limiter        ConcurrencyLimiter
	concType       ConcurrencyType
}

// NewAdaptiveMaxConcurrency creates a new AdaptiveMaxConcurrency.
func NewAdaptiveMaxConcurrency() *AdaptiveMaxConcurrency {
	return &AdaptiveMaxConcurrency{
		value:    UnlimitedStr,
		concType: ConcurrencyUnlimited,
	}
}

// NewAdaptiveMaxConcurrencyFromInt creates from an integer value.
func NewAdaptiveMaxConcurrencyFromInt(maxConcurrency int) *AdaptiveMaxConcurrency {
	amc := &AdaptiveMaxConcurrency{}
	amc.SetInt(maxConcurrency)
	return amc
}

// NewAdaptiveMaxConcurrencyFromString creates from a string value.
func NewAdaptiveMaxConcurrencyFromString(value string) *AdaptiveMaxConcurrency {
	amc := &AdaptiveMaxConcurrency{}
	amc.SetString(value)
	return amc
}

// NewAdaptiveMaxConcurrencyFromTimeoutConf creates from a timeout configuration.
func NewAdaptiveMaxConcurrencyFromTimeoutConf(conf TimeoutConcurrencyConf) *AdaptiveMaxConcurrency {
	amc := &AdaptiveMaxConcurrency{}
	amc.SetTimeoutConf(conf)
	return amc
}

// SetInt sets the concurrency from an integer.
func (amc *AdaptiveMaxConcurrency) SetInt(maxConcurrency int) {
	amc.mu.Lock()
	defer amc.mu.Unlock()

	amc.maxConcurrency = maxConcurrency
	if maxConcurrency <= 0 {
		amc.value = UnlimitedStr
		amc.concType = ConcurrencyUnlimited
	} else {
		amc.value = strconv.Itoa(maxConcurrency)
		amc.concType = ConcurrencyConstant
	}
}

// SetString sets the concurrency from a string.
func (amc *AdaptiveMaxConcurrency) SetString(value string) {
	amc.mu.Lock()
	defer amc.mu.Unlock()

	value = strings.TrimSpace(value)
	amc.value = value

	if strings.EqualFold(value, UnlimitedStr) || value == "" || value == "0" {
		amc.maxConcurrency = 0
		amc.concType = ConcurrencyUnlimited
	} else if n, err := strconv.Atoi(value); err == nil && n > 0 {
		amc.maxConcurrency = n
		amc.concType = ConcurrencyConstant
	} else {
		// User-defined type
		amc.maxConcurrency = -1
		amc.concType = ConcurrencyUserDefined
	}
}

// SetTimeoutConf sets the concurrency from a timeout configuration.
func (amc *AdaptiveMaxConcurrency) SetTimeoutConf(conf TimeoutConcurrencyConf) {
	amc.mu.Lock()
	defer amc.mu.Unlock()

	amc.timeoutConf = conf
	amc.maxConcurrency = -1
	amc.value = fmt.Sprintf("timeout:%d,max:%d", conf.TimeoutMs, conf.MaxConcurrency)
	amc.concType = ConcurrencyUserDefined
}

// SetConcurrencyLimiter sets a custom concurrency limiter.
func (amc *AdaptiveMaxConcurrency) SetConcurrencyLimiter(cl ConcurrencyLimiter) {
	amc.mu.Lock()
	defer amc.mu.Unlock()
	amc.limiter = cl
}

// Int returns the max concurrency as an integer.
// 0 for unlimited, >0 for constant, <0 for user-defined.
func (amc *AdaptiveMaxConcurrency) Int() int {
	amc.mu.RLock()
	defer amc.mu.RUnlock()
	return amc.maxConcurrency
}

// Value returns the string representation.
func (amc *AdaptiveMaxConcurrency) Value() string {
	amc.mu.RLock()
	defer amc.mu.RUnlock()
	return amc.value
}

// Type returns the concurrency type as a string.
func (amc *AdaptiveMaxConcurrency) Type() string {
	amc.mu.RLock()
	defer amc.mu.RUnlock()

	switch amc.concType {
	case ConcurrencyUnlimited:
		return UnlimitedStr
	case ConcurrencyConstant:
		return ConstantStr
	default:
		return "user-defined"
	}
}

// ConcType returns the concurrency type.
func (amc *AdaptiveMaxConcurrency) ConcType() ConcurrencyType {
	amc.mu.RLock()
	defer amc.mu.RUnlock()
	return amc.concType
}

// TimeoutConf returns the timeout configuration.
func (amc *AdaptiveMaxConcurrency) TimeoutConf() TimeoutConcurrencyConf {
	amc.mu.RLock()
	defer amc.mu.RUnlock()
	return amc.timeoutConf
}

// Limiter returns the custom limiter.
func (amc *AdaptiveMaxConcurrency) Limiter() ConcurrencyLimiter {
	amc.mu.RLock()
	defer amc.mu.RUnlock()
	return amc.limiter
}

// IsUnlimited returns true if concurrency is unlimited.
func (amc *AdaptiveMaxConcurrency) IsUnlimited() bool {
	amc.mu.RLock()
	defer amc.mu.RUnlock()
	return amc.concType == ConcurrencyUnlimited
}

// String implements fmt.Stringer.
func (amc *AdaptiveMaxConcurrency) String() string {
	return amc.Value()
}

// Equals checks if this equals a string value.
func (amc *AdaptiveMaxConcurrency) Equals(concurrency string) bool {
	amc.mu.RLock()
	defer amc.mu.RUnlock()
	return strings.EqualFold(amc.value, concurrency)
}

// SimpleConcurrencyLimiter is a basic concurrency limiter.
type SimpleConcurrencyLimiter struct {
	mu             sync.Mutex
	current        int
	maxConcurrency int
}

// NewSimpleConcurrencyLimiter creates a new simple limiter.
func NewSimpleConcurrencyLimiter(maxConcurrency int) *SimpleConcurrencyLimiter {
	return &SimpleConcurrencyLimiter{
		maxConcurrency: maxConcurrency,
	}
}

// Acquire attempts to acquire a slot.
func (l *SimpleConcurrencyLimiter) Acquire() bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.maxConcurrency <= 0 || l.current < l.maxConcurrency {
		l.current++
		return true
	}
	return false
}

// Release releases a slot.
func (l *SimpleConcurrencyLimiter) Release() {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.current > 0 {
		l.current--
	}
}

// MaxConcurrency returns the max concurrency.
func (l *SimpleConcurrencyLimiter) MaxConcurrency() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.maxConcurrency
}

// CurrentConcurrency returns the current concurrency.
func (l *SimpleConcurrencyLimiter) CurrentConcurrency() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.current
}
