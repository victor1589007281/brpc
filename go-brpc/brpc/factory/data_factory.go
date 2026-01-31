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

// Package factory provides factory patterns for object creation
package factory

import (
	"sync"
)

// DataFactory is an interface for creating and managing data instances.
// Implementations should be thread-safe.
type DataFactory interface {
	// CreateData creates a piece of data.
	// Returns the data, nil on error.
	CreateData() interface{}

	// DestroyData destroys data created by CreateData.
	DestroyData(data interface{})

	// ResetData resets the data before reuse.
	// Returns true if the data can be kept for future reuse,
	// false if the data should be destroyed immediately.
	ResetData(data interface{}) bool
}

// SimpleDataFactory is a basic implementation of DataFactory
type SimpleDataFactory struct {
	createFunc  func() interface{}
	destroyFunc func(interface{})
	resetFunc   func(interface{}) bool
}

// NewSimpleDataFactory creates a new SimpleDataFactory
func NewSimpleDataFactory(
	createFunc func() interface{},
	destroyFunc func(interface{}),
	resetFunc func(interface{}) bool,
) *SimpleDataFactory {
	if resetFunc == nil {
		resetFunc = func(interface{}) bool { return true }
	}
	return &SimpleDataFactory{
		createFunc:  createFunc,
		destroyFunc: destroyFunc,
		resetFunc:   resetFunc,
	}
}

// CreateData implements DataFactory
func (f *SimpleDataFactory) CreateData() interface{} {
	if f.createFunc != nil {
		return f.createFunc()
	}
	return nil
}

// DestroyData implements DataFactory
func (f *SimpleDataFactory) DestroyData(data interface{}) {
	if f.destroyFunc != nil {
		f.destroyFunc(data)
	}
}

// ResetData implements DataFactory
func (f *SimpleDataFactory) ResetData(data interface{}) bool {
	if f.resetFunc != nil {
		return f.resetFunc(data)
	}
	return true
}

// PooledDataFactory uses a pool for data reuse
type PooledDataFactory struct {
	factory DataFactory
	pool    *sync.Pool
}

// NewPooledDataFactory creates a new PooledDataFactory
func NewPooledDataFactory(factory DataFactory) *PooledDataFactory {
	return &PooledDataFactory{
		factory: factory,
		pool: &sync.Pool{
			New: func() interface{} {
				return factory.CreateData()
			},
		},
	}
}

// CreateData gets data from pool or creates new
func (f *PooledDataFactory) CreateData() interface{} {
	return f.pool.Get()
}

// DestroyData returns data to pool if reusable, destroys otherwise
func (f *PooledDataFactory) DestroyData(data interface{}) {
	if data == nil {
		return
	}
	if f.factory.ResetData(data) {
		f.pool.Put(data)
	} else {
		f.factory.DestroyData(data)
	}
}

// ResetData delegates to underlying factory
func (f *PooledDataFactory) ResetData(data interface{}) bool {
	return f.factory.ResetData(data)
}

// TypedDataFactory is a generic data factory
type TypedDataFactory[T any] struct {
	createFunc  func() *T
	destroyFunc func(*T)
	resetFunc   func(*T) bool
}

// NewTypedDataFactory creates a new TypedDataFactory
func NewTypedDataFactory[T any](
	createFunc func() *T,
	destroyFunc func(*T),
	resetFunc func(*T) bool,
) *TypedDataFactory[T] {
	if resetFunc == nil {
		resetFunc = func(*T) bool { return true }
	}
	return &TypedDataFactory[T]{
		createFunc:  createFunc,
		destroyFunc: destroyFunc,
		resetFunc:   resetFunc,
	}
}

// CreateData implements DataFactory
func (f *TypedDataFactory[T]) CreateData() interface{} {
	if f.createFunc != nil {
		return f.createFunc()
	}
	return new(T)
}

// DestroyData implements DataFactory
func (f *TypedDataFactory[T]) DestroyData(data interface{}) {
	if f.destroyFunc != nil {
		if typed, ok := data.(*T); ok {
			f.destroyFunc(typed)
		}
	}
}

// ResetData implements DataFactory
func (f *TypedDataFactory[T]) ResetData(data interface{}) bool {
	if f.resetFunc != nil {
		if typed, ok := data.(*T); ok {
			return f.resetFunc(typed)
		}
	}
	return true
}

// Create creates a typed instance
func (f *TypedDataFactory[T]) Create() *T {
	return f.CreateData().(*T)
}

// Destroy destroys a typed instance
func (f *TypedDataFactory[T]) Destroy(data *T) {
	f.DestroyData(data)
}

// Reset resets a typed instance
func (f *TypedDataFactory[T]) Reset(data *T) bool {
	return f.ResetData(data)
}
