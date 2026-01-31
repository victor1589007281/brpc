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

// Package excluded provides tracking of servers to avoid in selection
package excluded

import (
	"sync"
)

// SocketId represents a unique socket identifier
type SocketId uint64

// ExcludedServers remembers servers that should be avoided in selection.
// These servers are often selected in previous tries inside an RPC.
type ExcludedServers struct {
	mu       sync.Mutex
	servers  []SocketId
	capacity int
	head     int
	size     int
}

// NewExcludedServers creates a new ExcludedServers with the given capacity
func NewExcludedServers(capacity int) *ExcludedServers {
	if capacity <= 0 {
		capacity = 10
	}
	return &ExcludedServers{
		servers:  make([]SocketId, capacity),
		capacity: capacity,
	}
}

// Add adds a server to the excluded list.
// If the internal queue is full, the oldest entry is removed.
func (e *ExcludedServers) Add(id SocketId) {
	e.mu.Lock()
	defer e.mu.Unlock()
	
	// Don't add duplicates (check the last added)
	if e.size > 0 {
		lastIdx := (e.head + e.size - 1) % e.capacity
		if e.servers[lastIdx] == id {
			return
		}
	}
	
	if e.size < e.capacity {
		idx := (e.head + e.size) % e.capacity
		e.servers[idx] = id
		e.size++
	} else {
		// Queue is full, overwrite the oldest
		e.servers[e.head] = id
		e.head = (e.head + 1) % e.capacity
	}
}

// IsExcluded returns true if the server is in the excluded list
func (e *ExcludedServers) IsExcluded(id SocketId) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	
	for i := 0; i < e.size; i++ {
		idx := (e.head + i) % e.capacity
		if e.servers[idx] == id {
			return true
		}
	}
	return false
}

// Size returns the number of excluded servers
func (e *ExcludedServers) Size() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.size
}

// Clear clears all excluded servers
func (e *ExcludedServers) Clear() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.size = 0
	e.head = 0
}

// All returns all excluded server IDs
func (e *ExcludedServers) All() []SocketId {
	e.mu.Lock()
	defer e.mu.Unlock()
	
	result := make([]SocketId, e.size)
	for i := 0; i < e.size; i++ {
		idx := (e.head + i) % e.capacity
		result[i] = e.servers[idx]
	}
	return result
}

// IsExcludedStatic is a convenience function that handles nil
func IsExcludedStatic(e *ExcludedServers, id SocketId) bool {
	if e == nil {
		return false
	}
	return e.IsExcluded(id)
}

// ExcludedServersPool pools ExcludedServers instances
type ExcludedServersPool struct {
	pool     sync.Pool
	capacity int
}

// NewExcludedServersPool creates a new pool
func NewExcludedServersPool(capacity int) *ExcludedServersPool {
	return &ExcludedServersPool{
		capacity: capacity,
		pool: sync.Pool{
			New: func() interface{} {
				return NewExcludedServers(capacity)
			},
		},
	}
}

// Get gets an ExcludedServers from the pool
func (p *ExcludedServersPool) Get() *ExcludedServers {
	return p.pool.Get().(*ExcludedServers)
}

// Put returns an ExcludedServers to the pool
func (p *ExcludedServersPool) Put(e *ExcludedServers) {
	e.Clear()
	p.pool.Put(e)
}
