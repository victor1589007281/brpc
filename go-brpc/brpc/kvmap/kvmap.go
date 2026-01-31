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

// Package kvmap provides a key-value map for storing string metadata
package kvmap

import (
	"fmt"
	"strconv"
	"sync"
)

// KVMap stores key/value pairs as strings
type KVMap struct {
	mu      sync.RWMutex
	entries map[string]string
}

// New creates a new KVMap
func New() *KVMap {
	return &KVMap{
		entries: make(map[string]string),
	}
}

// Swap exchanges internal fields with another KVMap
func (m *KVMap) Swap(other *KVMap) {
	m.mu.Lock()
	other.mu.Lock()
	m.entries, other.entries = other.entries, m.entries
	other.mu.Unlock()
	m.mu.Unlock()
}

// Clear resets internal fields
func (m *KVMap) Clear() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries = make(map[string]string)
}

// Get returns the value of a key (case-sensitive)
// Returns nil if not found
func (m *KVMap) Get(key string) *string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	
	if val, ok := m.entries[key]; ok {
		return &val
	}
	return nil
}

// GetString returns the value of a key, or empty string if not found
func (m *KVMap) GetString(key string) string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.entries[key]
}

// GetInt returns the value as int, or 0 if not found or parse error
func (m *KVMap) GetInt(key string) int {
	m.mu.RLock()
	val, ok := m.entries[key]
	m.mu.RUnlock()
	
	if !ok {
		return 0
	}
	i, _ := strconv.Atoi(val)
	return i
}

// GetInt64 returns the value as int64, or 0 if not found or parse error
func (m *KVMap) GetInt64(key string) int64 {
	m.mu.RLock()
	val, ok := m.entries[key]
	m.mu.RUnlock()
	
	if !ok {
		return 0
	}
	i, _ := strconv.ParseInt(val, 10, 64)
	return i
}

// GetFloat64 returns the value as float64, or 0 if not found or parse error
func (m *KVMap) GetFloat64(key string) float64 {
	m.mu.RLock()
	val, ok := m.entries[key]
	m.mu.RUnlock()
	
	if !ok {
		return 0
	}
	f, _ := strconv.ParseFloat(val, 64)
	return f
}

// GetBool returns the value as bool, or false if not found
func (m *KVMap) GetBool(key string) bool {
	m.mu.RLock()
	val, ok := m.entries[key]
	m.mu.RUnlock()
	
	if !ok {
		return false
	}
	b, _ := strconv.ParseBool(val)
	return b
}

// Set sets the value of a key
func (m *KVMap) Set(key, value string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries[key] = value
}

// SetInt sets the value as int
func (m *KVMap) SetInt(key string, value int) {
	m.Set(key, strconv.Itoa(value))
}

// SetInt64 sets the value as int64
func (m *KVMap) SetInt64(key string, value int64) {
	m.Set(key, strconv.FormatInt(value, 10))
}

// SetFloat64 sets the value as float64
func (m *KVMap) SetFloat64(key string, value float64) {
	m.Set(key, strconv.FormatFloat(value, 'f', -1, 64))
}

// SetBool sets the value as bool
func (m *KVMap) SetBool(key string, value bool) {
	m.Set(key, strconv.FormatBool(value))
}

// SetAny sets the value using fmt.Sprint
func (m *KVMap) SetAny(key string, value interface{}) {
	m.Set(key, fmt.Sprint(value))
}

// Remove removes a key
func (m *KVMap) Remove(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.entries, key)
}

// Has returns true if the key exists
func (m *KVMap) Has(key string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.entries[key]
	return ok
}

// Count returns the number of entries
func (m *KVMap) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.entries)
}

// Keys returns all keys
func (m *KVMap) Keys() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	
	keys := make([]string, 0, len(m.entries))
	for k := range m.entries {
		keys = append(keys, k)
	}
	return keys
}

// Iterator iterates over all entries
func (m *KVMap) Iterator() map[string]string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	
	result := make(map[string]string, len(m.entries))
	for k, v := range m.entries {
		result[k] = v
	}
	return result
}

// Range calls fn for each entry. If fn returns false, iteration stops.
func (m *KVMap) Range(fn func(key, value string) bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	
	for k, v := range m.entries {
		if !fn(k, v) {
			break
		}
	}
}

// Clone creates a copy of the KVMap
func (m *KVMap) Clone() *KVMap {
	m.mu.RLock()
	defer m.mu.RUnlock()
	
	clone := &KVMap{
		entries: make(map[string]string, len(m.entries)),
	}
	for k, v := range m.entries {
		clone.entries[k] = v
	}
	return clone
}

// Merge merges another KVMap into this one
func (m *KVMap) Merge(other *KVMap) {
	if other == nil {
		return
	}
	
	other.mu.RLock()
	entries := make(map[string]string, len(other.entries))
	for k, v := range other.entries {
		entries[k] = v
	}
	other.mu.RUnlock()
	
	m.mu.Lock()
	for k, v := range entries {
		m.entries[k] = v
	}
	m.mu.Unlock()
}
