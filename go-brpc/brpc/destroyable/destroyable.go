// Package destroyable provides interfaces for objects with explicit destruction.
package destroyable

import (
	"sync"
)

// Destroyable is an interface for objects that need explicit destruction.
type Destroyable interface {
	// Destroy cleans up the object's resources.
	Destroy()
}

// DestroyingPtr is a smart pointer that calls Destroy() instead of delete.
type DestroyingPtr struct {
	obj Destroyable
	mu  sync.Mutex
}

// NewDestroyingPtr creates a new DestroyingPtr.
func NewDestroyingPtr(obj Destroyable) *DestroyingPtr {
	return &DestroyingPtr{obj: obj}
}

// Get returns the underlying object.
func (p *DestroyingPtr) Get() Destroyable {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.obj
}

// Reset sets a new object, destroying the old one if present.
func (p *DestroyingPtr) Reset(obj Destroyable) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.obj != nil {
		p.obj.Destroy()
	}
	p.obj = obj
}

// Release releases ownership of the object without destroying it.
func (p *DestroyingPtr) Release() Destroyable {
	p.mu.Lock()
	defer p.mu.Unlock()

	obj := p.obj
	p.obj = nil
	return obj
}

// Close destroys the underlying object.
func (p *DestroyingPtr) Close() {
	p.Reset(nil)
}

// DestroyableFunc wraps a function as a Destroyable.
type DestroyableFunc func()

// Destroy implements Destroyable.
func (f DestroyableFunc) Destroy() {
	if f != nil {
		f()
	}
}

// DestroyableGroup manages multiple Destroyables.
type DestroyableGroup struct {
	mu    sync.Mutex
	items []Destroyable
}

// Add adds a destroyable to the group.
func (g *DestroyableGroup) Add(d Destroyable) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.items = append(g.items, d)
}

// DestroyAll destroys all items in reverse order.
func (g *DestroyableGroup) DestroyAll() {
	g.mu.Lock()
	defer g.mu.Unlock()

	for i := len(g.items) - 1; i >= 0; i-- {
		if g.items[i] != nil {
			g.items[i].Destroy()
		}
	}
	g.items = nil
}

// Destroy implements Destroyable for the group.
func (g *DestroyableGroup) Destroy() {
	g.DestroyAll()
}

// OnDestroy is a helper to run cleanup on defer.
type OnDestroy struct {
	fn   func()
	done bool
}

// NewOnDestroy creates a new OnDestroy helper.
func NewOnDestroy(fn func()) *OnDestroy {
	return &OnDestroy{fn: fn}
}

// Cancel prevents the cleanup from running.
func (o *OnDestroy) Cancel() {
	o.done = true
}

// Run runs the cleanup if not cancelled.
func (o *OnDestroy) Run() {
	if !o.done && o.fn != nil {
		o.fn()
		o.done = true
	}
}

// Destroy implements Destroyable.
func (o *OnDestroy) Destroy() {
	o.Run()
}
