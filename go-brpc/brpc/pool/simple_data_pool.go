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

// Package pool provides simple data pooling utilities
package pool

import (
	"sync"
	"sync/atomic"

	"go-brpc/brpc/factory"
)

// SimpleDataPoolStat contains pool statistics
type SimpleDataPoolStat struct {
	NFree    uint32
	NCreated uint32
}

// SimpleDataPool is a simple unbounded dynamic-size pool for reusing data
// It maximizes sharing by putting everything in a global list
type SimpleDataPool struct {
	mu       sync.Mutex
	pool     []interface{}
	capacity int
	nCreated atomic.Uint32
	factory  factory.DataFactory
}

// NewSimpleDataPool creates a new SimpleDataPool
func NewSimpleDataPool(factory factory.DataFactory) *SimpleDataPool {
	return &SimpleDataPool{
		pool:     make([]interface{}, 0),
		capacity: 0,
		factory:  factory,
	}
}

// Reset resets the pool with a new factory
func (p *SimpleDataPool) Reset(factory factory.DataFactory) {
	p.mu.Lock()
	defer p.mu.Unlock()

	// Destroy all existing data
	if p.factory != nil {
		for _, data := range p.pool {
			p.factory.DestroyData(data)
		}
	}

	p.pool = make([]interface{}, 0)
	p.capacity = 0
	p.nCreated.Store(0)
	p.factory = factory
}

// Reserve pre-allocates n items in the pool
func (p *SimpleDataPool) Reserve(n int) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.factory == nil {
		return
	}

	for i := 0; i < n; i++ {
		data := p.factory.CreateData()
		if data != nil {
			p.pool = append(p.pool, data)
			p.nCreated.Add(1)
		}
	}
	p.capacity = len(p.pool)
}

// Borrow borrows data from the pool
// Creates new data if pool is empty
func (p *SimpleDataPool) Borrow() interface{} {
	p.mu.Lock()

	if len(p.pool) > 0 {
		// Pop from pool
		data := p.pool[len(p.pool)-1]
		p.pool = p.pool[:len(p.pool)-1]
		p.mu.Unlock()
		return data
	}

	p.mu.Unlock()

	// Create new data
	if p.factory == nil {
		return nil
	}

	data := p.factory.CreateData()
	if data != nil {
		p.nCreated.Add(1)
	}
	return data
}

// Return returns data to the pool
func (p *SimpleDataPool) Return(data interface{}) {
	if data == nil {
		return
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	p.pool = append(p.pool, data)
}

// Stat returns pool statistics
func (p *SimpleDataPool) Stat() SimpleDataPoolStat {
	p.mu.Lock()
	nFree := uint32(len(p.pool))
	p.mu.Unlock()

	return SimpleDataPoolStat{
		NFree:    nFree,
		NCreated: p.nCreated.Load(),
	}
}

// Size returns the current number of free items in the pool
func (p *SimpleDataPool) Size() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.pool)
}

// Clear clears all items from the pool
func (p *SimpleDataPool) Clear() {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.factory != nil {
		for _, data := range p.pool {
			p.factory.DestroyData(data)
		}
	}

	p.pool = make([]interface{}, 0)
}

// TypedDataPool is a generic typed version of SimpleDataPool
type TypedDataPool[T any] struct {
	pool    *sync.Pool
	created atomic.Uint64
	factory func() T
	reset   func(T)
}

// NewTypedDataPool creates a new TypedDataPool
func NewTypedDataPool[T any](factory func() T, reset func(T)) *TypedDataPool[T] {
	p := &TypedDataPool[T]{
		factory: factory,
		reset:   reset,
	}
	p.pool = &sync.Pool{
		New: func() interface{} {
			p.created.Add(1)
			return factory()
		},
	}
	return p
}

// Get gets an item from the pool
func (p *TypedDataPool[T]) Get() T {
	return p.pool.Get().(T)
}

// Put returns an item to the pool
func (p *TypedDataPool[T]) Put(item T) {
	if p.reset != nil {
		p.reset(item)
	}
	p.pool.Put(item)
}

// Created returns the number of items created
func (p *TypedDataPool[T]) Created() uint64 {
	return p.created.Load()
}

// BufferPool is a specialized pool for byte slices
type BufferPool struct {
	pool *sync.Pool
	size int
}

// NewBufferPool creates a new BufferPool
func NewBufferPool(bufferSize int) *BufferPool {
	return &BufferPool{
		size: bufferSize,
		pool: &sync.Pool{
			New: func() interface{} {
				return make([]byte, bufferSize)
			},
		},
	}
}

// Get gets a buffer from the pool
func (p *BufferPool) Get() []byte {
	return p.pool.Get().([]byte)
}

// Put returns a buffer to the pool
func (p *BufferPool) Put(buf []byte) {
	if cap(buf) >= p.size {
		p.pool.Put(buf[:p.size])
	}
}

// ObjectPool is a generic object pool using sync.Pool
type ObjectPool[T any] struct {
	pool *sync.Pool
}

// NewObjectPool creates a new ObjectPool
func NewObjectPool[T any](factory func() T) *ObjectPool[T] {
	return &ObjectPool[T]{
		pool: &sync.Pool{
			New: func() interface{} {
				return factory()
			},
		},
	}
}

// Get gets an object from the pool
func (p *ObjectPool[T]) Get() T {
	return p.pool.Get().(T)
}

// Put returns an object to the pool
func (p *ObjectPool[T]) Put(obj T) {
	p.pool.Put(obj)
}
