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

// Package closure provides RAII-style closure management
package closure

// Closure is a simple interface for a callable
type Closure interface {
	Run()
}

// ClosureFunc wraps a function as a Closure
type ClosureFunc func()

// Run implements Closure
func (f ClosureFunc) Run() {
	if f != nil {
		f()
	}
}

// ClosureGuard is a RAII guard that runs a closure on destruction.
// This is useful for ensuring cleanup happens even if a function returns early.
type ClosureGuard struct {
	done Closure
}

// NewClosureGuard creates a new ClosureGuard
func NewClosureGuard(done Closure) *ClosureGuard {
	return &ClosureGuard{done: done}
}

// NewClosureGuardFunc creates a new ClosureGuard from a function
func NewClosureGuardFunc(done func()) *ClosureGuard {
	return &ClosureGuard{done: ClosureFunc(done)}
}

// Run runs the closure and clears it
func (g *ClosureGuard) Run() {
	if g.done != nil {
		g.done.Run()
		g.done = nil
	}
}

// Reset runs any existing closure and sets a new one
func (g *ClosureGuard) Reset(done Closure) {
	if g.done != nil {
		g.done.Run()
	}
	g.done = done
}

// ResetFunc runs any existing closure and sets a new function
func (g *ClosureGuard) ResetFunc(done func()) {
	g.Reset(ClosureFunc(done))
}

// Release returns the closure and sets internal to nil
func (g *ClosureGuard) Release() Closure {
	done := g.done
	g.done = nil
	return done
}

// Empty returns true if there's no closure
func (g *ClosureGuard) Empty() bool {
	return g.done == nil
}

// Swap exchanges closure with another guard
func (g *ClosureGuard) Swap(other *ClosureGuard) {
	g.done, other.done = other.done, g.done
}

// DoClosureGuard is a helper for using ClosureGuard in defer
// Usage: defer DoClosureGuard(NewClosureGuardFunc(cleanup))()
func DoClosureGuard(g *ClosureGuard) func() {
	return g.Run
}

// DeferGuard creates a closure guard that will run when the returned function is called.
// This is a more idiomatic Go pattern using defer.
// Usage:
//   done := DeferGuard(func() { cleanup() })
//   defer done()
func DeferGuard(fn func()) func() {
	guard := NewClosureGuardFunc(fn)
	return func() {
		guard.Run()
	}
}

// OnceGuard ensures a closure runs exactly once
type OnceGuard struct {
	done Closure
	ran  bool
}

// NewOnceGuard creates a new OnceGuard
func NewOnceGuard(done Closure) *OnceGuard {
	return &OnceGuard{done: done}
}

// NewOnceGuardFunc creates a new OnceGuard from a function
func NewOnceGuardFunc(done func()) *OnceGuard {
	return &OnceGuard{done: ClosureFunc(done)}
}

// Run runs the closure once
func (g *OnceGuard) Run() {
	if !g.ran && g.done != nil {
		g.ran = true
		g.done.Run()
	}
}

// HasRun returns true if the closure has run
func (g *OnceGuard) HasRun() bool {
	return g.ran
}

// Reset resets the guard with a new closure
func (g *OnceGuard) Reset(done Closure) {
	g.done = done
	g.ran = false
}

// CallbackClosure wraps a callback with result
type CallbackClosure[T any] struct {
	callback func(T)
	result   T
}

// NewCallbackClosure creates a new CallbackClosure
func NewCallbackClosure[T any](callback func(T)) *CallbackClosure[T] {
	return &CallbackClosure[T]{callback: callback}
}

// SetResult sets the result
func (c *CallbackClosure[T]) SetResult(result T) {
	c.result = result
}

// Run implements Closure
func (c *CallbackClosure[T]) Run() {
	if c.callback != nil {
		c.callback(c.result)
	}
}
