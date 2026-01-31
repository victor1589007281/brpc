// Package shared provides reference-counted shared objects.
package shared

import (
	"sync/atomic"
)

// SharedObject is a base type for reference-counted objects.
type SharedObject struct {
	refCount int64
}

// IncRef increments the reference count.
func (s *SharedObject) IncRef() int64 {
	return atomic.AddInt64(&s.refCount, 1)
}

// DecRef decrements the reference count and returns the new count.
func (s *SharedObject) DecRef() int64 {
	return atomic.AddInt64(&s.refCount, -1)
}

// RefCount returns the current reference count.
func (s *SharedObject) RefCount() int64 {
	return atomic.LoadInt64(&s.refCount)
}

// RefCountedInterface is an interface for reference-counted objects.
type RefCountedInterface interface {
	IncRef() int64
	DecRef() int64
	RefCount() int64
}

// IntrusivePtr is an intrusive smart pointer for reference-counted objects.
type IntrusivePtr[T RefCountedInterface] struct {
	ptr T
}

// NewIntrusivePtr creates a new IntrusivePtr.
func NewIntrusivePtr[T RefCountedInterface](obj T) *IntrusivePtr[T] {
	ip := &IntrusivePtr[T]{ptr: obj}
	if ip.ptr != nil {
		ip.ptr.IncRef()
	}
	return ip
}

// Get returns the underlying pointer.
func (ip *IntrusivePtr[T]) Get() T {
	return ip.ptr
}

// Reset sets a new pointer, decrementing the old one's ref count.
func (ip *IntrusivePtr[T]) Reset(obj T) {
	if ip.ptr != nil {
		ip.ptr.DecRef()
	}
	ip.ptr = obj
	if ip.ptr != nil {
		ip.ptr.IncRef()
	}
}

// Release releases ownership without decrementing ref count.
func (ip *IntrusivePtr[T]) Release() T {
	obj := ip.ptr
	var zero T
	ip.ptr = zero
	return obj
}

// Close decrements ref count and clears the pointer.
func (ip *IntrusivePtr[T]) Close() {
	if ip.ptr != nil {
		ip.ptr.DecRef()
	}
	var zero T
	ip.ptr = zero
}

// SharedRef provides a simpler reference counting mechanism.
type SharedRef struct {
	SharedObject
	destructor func()
}

// NewSharedRef creates a new SharedRef with a destructor.
func NewSharedRef(destructor func()) *SharedRef {
	sr := &SharedRef{destructor: destructor}
	sr.refCount = 1
	return sr
}

// AddRef increments the reference count.
func (sr *SharedRef) AddRef() {
	sr.IncRef()
}

// Release decrements the reference count and calls destructor when it reaches 0.
func (sr *SharedRef) Release() {
	if sr.DecRef() <= 0 {
		if sr.destructor != nil {
			sr.destructor()
		}
	}
}
