// Package flags provides reloadable flag configuration.
package flags

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
)

// ValidatorFunc is a function that validates a flag value.
type ValidatorFunc[T any] func(name string, value T) bool

// Flag represents a reloadable configuration flag.
type Flag[T any] struct {
	mu        sync.RWMutex
	name      string
	value     T
	validator ValidatorFunc[T]
}

// NewFlag creates a new flag with an initial value.
func NewFlag[T any](name string, initialValue T) *Flag[T] {
	return &Flag[T]{
		name:  name,
		value: initialValue,
	}
}

// NewFlagWithValidator creates a new flag with a validator.
func NewFlagWithValidator[T any](name string, initialValue T, validator ValidatorFunc[T]) *Flag[T] {
	return &Flag[T]{
		name:      name,
		value:     initialValue,
		validator: validator,
	}
}

// Get returns the current value.
func (f *Flag[T]) Get() T {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.value
}

// Set sets the value if valid.
func (f *Flag[T]) Set(value T) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.validator != nil && !f.validator(f.name, value) {
		return false
	}
	f.value = value
	return true
}

// Name returns the flag name.
func (f *Flag[T]) Name() string {
	return f.name
}

// Common validators
func PassValidate[T any](name string, value T) bool {
	return true
}

func PositiveInteger(name string, value int) bool {
	return value > 0
}

func PositiveInteger32(name string, value int32) bool {
	return value > 0
}

func PositiveInteger64(name string, value int64) bool {
	return value > 0
}

func NonNegativeInteger(name string, value int) bool {
	return value >= 0
}

func NonNegativeInteger32(name string, value int32) bool {
	return value >= 0
}

func NonNegativeInteger64(name string, value int64) bool {
	return value >= 0
}

func PositiveDouble(name string, value float64) bool {
	return value > 0
}

func NonNegativeDouble(name string, value float64) bool {
	return value >= 0
}

// FlagRegistry manages all registered flags.
type FlagRegistry struct {
	mu    sync.RWMutex
	flags map[string]interface{}
}

// globalRegistry is the default flag registry.
var globalRegistry = &FlagRegistry{
	flags: make(map[string]interface{}),
}

// GetGlobalRegistry returns the global flag registry.
func GetGlobalRegistry() *FlagRegistry {
	return globalRegistry
}

// Register registers a flag in the registry.
func (r *FlagRegistry) Register(name string, flag interface{}) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.flags[name]; exists {
		return fmt.Errorf("flag %q already registered", name)
	}
	r.flags[name] = flag
	return nil
}

// Get returns a flag by name.
func (r *FlagRegistry) Get(name string) (interface{}, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	flag, ok := r.flags[name]
	return flag, ok
}

// List returns all flag names.
func (r *FlagRegistry) List() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	names := make([]string, 0, len(r.flags))
	for name := range r.flags {
		names = append(names, name)
	}
	return names
}

// SetFromString attempts to set a flag from a string value.
func (r *FlagRegistry) SetFromString(name, value string) error {
	r.mu.RLock()
	flag, ok := r.flags[name]
	r.mu.RUnlock()

	if !ok {
		return fmt.Errorf("flag %q not found", name)
	}

	switch f := flag.(type) {
	case *Flag[bool]:
		v := strings.ToLower(value) == "true" || value == "1"
		if !f.Set(v) {
			return fmt.Errorf("validation failed for flag %q", name)
		}
	case *Flag[int]:
		v, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("invalid int value for flag %q: %w", name, err)
		}
		if !f.Set(v) {
			return fmt.Errorf("validation failed for flag %q", name)
		}
	case *Flag[int32]:
		v, err := strconv.ParseInt(value, 10, 32)
		if err != nil {
			return fmt.Errorf("invalid int32 value for flag %q: %w", name, err)
		}
		if !f.Set(int32(v)) {
			return fmt.Errorf("validation failed for flag %q", name)
		}
	case *Flag[int64]:
		v, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid int64 value for flag %q: %w", name, err)
		}
		if !f.Set(v) {
			return fmt.Errorf("validation failed for flag %q", name)
		}
	case *Flag[uint32]:
		v, err := strconv.ParseUint(value, 10, 32)
		if err != nil {
			return fmt.Errorf("invalid uint32 value for flag %q: %w", name, err)
		}
		if !f.Set(uint32(v)) {
			return fmt.Errorf("validation failed for flag %q", name)
		}
	case *Flag[uint64]:
		v, err := strconv.ParseUint(value, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid uint64 value for flag %q: %w", name, err)
		}
		if !f.Set(v) {
			return fmt.Errorf("validation failed for flag %q", name)
		}
	case *Flag[float64]:
		v, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return fmt.Errorf("invalid float64 value for flag %q: %w", name, err)
		}
		if !f.Set(v) {
			return fmt.Errorf("validation failed for flag %q", name)
		}
	case *Flag[string]:
		if !f.Set(value) {
			return fmt.Errorf("validation failed for flag %q", name)
		}
	default:
		return fmt.Errorf("unsupported flag type for %q", name)
	}

	return nil
}

// Helper functions for global registry

// RegisterFlag registers a flag with the global registry.
func RegisterFlag[T any](name string, initialValue T, validator ValidatorFunc[T]) (*Flag[T], error) {
	flag := NewFlagWithValidator(name, initialValue, validator)
	if err := globalRegistry.Register(name, flag); err != nil {
		return nil, err
	}
	return flag, nil
}

// MustRegisterFlag registers a flag, panicking on error.
func MustRegisterFlag[T any](name string, initialValue T, validator ValidatorFunc[T]) *Flag[T] {
	flag, err := RegisterFlag(name, initialValue, validator)
	if err != nil {
		panic(err)
	}
	return flag
}

// GetFlag returns a flag from the global registry.
func GetFlag(name string) (interface{}, bool) {
	return globalRegistry.Get(name)
}

// SetFlag sets a flag value from string.
func SetFlag(name, value string) error {
	return globalRegistry.SetFromString(name, value)
}

// ListFlags returns all registered flag names.
func ListFlags() []string {
	return globalRegistry.List()
}
