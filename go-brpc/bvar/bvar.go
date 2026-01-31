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

// Package bvar provides statistics variables similar to brpc's bvar
package bvar

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Var is the interface for all bvar types
type Var interface {
	// Name returns the variable name
	Name() string
	// Describe returns a description of the variable
	Describe() string
	// Value returns the current value as a string
	Value() string
}

// Registry stores all registered variables
type Registry struct {
	mu   sync.RWMutex
	vars map[string]Var
}

var defaultRegistry = &Registry{
	vars: make(map[string]Var),
}

// Register registers a variable
func Register(v Var) {
	defaultRegistry.mu.Lock()
	defer defaultRegistry.mu.Unlock()
	defaultRegistry.vars[v.Name()] = v
}

// Unregister unregisters a variable
func Unregister(name string) {
	defaultRegistry.mu.Lock()
	defer defaultRegistry.mu.Unlock()
	delete(defaultRegistry.vars, name)
}

// Get gets a variable by name
func Get(name string) Var {
	defaultRegistry.mu.RLock()
	defer defaultRegistry.mu.RUnlock()
	return defaultRegistry.vars[name]
}

// List lists all variables matching the pattern
func List(pattern string) []Var {
	defaultRegistry.mu.RLock()
	defer defaultRegistry.mu.RUnlock()

	var result []Var
	for name, v := range defaultRegistry.vars {
		if pattern == "" || strings.Contains(name, pattern) {
			result = append(result, v)
		}
	}

	// Sort by name
	sort.Slice(result, func(i, j int) bool {
		return result[i].Name() < result[j].Name()
	})

	return result
}

// DumpJSON dumps all variables as JSON
func DumpJSON(pattern string) ([]byte, error) {
	vars := List(pattern)
	result := make(map[string]string)
	for _, v := range vars {
		result[v.Name()] = v.Value()
	}
	return json.MarshalIndent(result, "", "  ")
}

// Adder is a thread-safe counter that can be incremented or decremented
type Adder struct {
	name    string
	value   int64
	desc    string
}

// NewAdder creates a new Adder
func NewAdder(name string, desc string) *Adder {
	a := &Adder{name: name, desc: desc}
	Register(a)
	return a
}

// Name returns the name
func (a *Adder) Name() string { return a.name }

// Describe returns the description
func (a *Adder) Describe() string { return a.desc }

// Value returns the value as string
func (a *Adder) Value() string {
	return fmt.Sprintf("%d", atomic.LoadInt64(&a.value))
}

// Add adds a value
func (a *Adder) Add(delta int64) {
	atomic.AddInt64(&a.value, delta)
}

// Sub subtracts a value
func (a *Adder) Sub(delta int64) {
	atomic.AddInt64(&a.value, -delta)
}

// Get gets the current value
func (a *Adder) Get() int64 {
	return atomic.LoadInt64(&a.value)
}

// Reset resets to zero
func (a *Adder) Reset() {
	atomic.StoreInt64(&a.value, 0)
}

// Maxer keeps track of the maximum value
type Maxer struct {
	name  string
	value int64
	desc  string
}

// NewMaxer creates a new Maxer
func NewMaxer(name string, desc string) *Maxer {
	m := &Maxer{name: name, value: math.MinInt64, desc: desc}
	Register(m)
	return m
}

// Name returns the name
func (m *Maxer) Name() string { return m.name }

// Describe returns the description
func (m *Maxer) Describe() string { return m.desc }

// Value returns the value as string
func (m *Maxer) Value() string {
	v := atomic.LoadInt64(&m.value)
	if v == math.MinInt64 {
		return "N/A"
	}
	return fmt.Sprintf("%d", v)
}

// Update updates with a new value
func (m *Maxer) Update(v int64) {
	for {
		old := atomic.LoadInt64(&m.value)
		if v <= old {
			return
		}
		if atomic.CompareAndSwapInt64(&m.value, old, v) {
			return
		}
	}
}

// Get gets the current value
func (m *Maxer) Get() int64 {
	return atomic.LoadInt64(&m.value)
}

// Reset resets to minimum
func (m *Maxer) Reset() {
	atomic.StoreInt64(&m.value, math.MinInt64)
}

// Miner keeps track of the minimum value
type Miner struct {
	name  string
	value int64
	desc  string
}

// NewMiner creates a new Miner
func NewMiner(name string, desc string) *Miner {
	m := &Miner{name: name, value: math.MaxInt64, desc: desc}
	Register(m)
	return m
}

// Name returns the name
func (m *Miner) Name() string { return m.name }

// Describe returns the description
func (m *Miner) Describe() string { return m.desc }

// Value returns the value as string
func (m *Miner) Value() string {
	v := atomic.LoadInt64(&m.value)
	if v == math.MaxInt64 {
		return "N/A"
	}
	return fmt.Sprintf("%d", v)
}

// Update updates with a new value
func (m *Miner) Update(v int64) {
	for {
		old := atomic.LoadInt64(&m.value)
		if v >= old {
			return
		}
		if atomic.CompareAndSwapInt64(&m.value, old, v) {
			return
		}
	}
}

// Get gets the current value
func (m *Miner) Get() int64 {
	return atomic.LoadInt64(&m.value)
}

// Reset resets to maximum
func (m *Miner) Reset() {
	atomic.StoreInt64(&m.value, math.MaxInt64)
}

// IntRecorder records int64 values and provides statistics
type IntRecorder struct {
	name  string
	desc  string
	mu    sync.Mutex
	sum   int64
	count int64
	min   int64
	max   int64
}

// NewIntRecorder creates a new IntRecorder
func NewIntRecorder(name string, desc string) *IntRecorder {
	r := &IntRecorder{
		name: name,
		desc: desc,
		min:  math.MaxInt64,
		max:  math.MinInt64,
	}
	Register(r)
	return r
}

// Name returns the name
func (r *IntRecorder) Name() string { return r.name }

// Describe returns the description
func (r *IntRecorder) Describe() string { return r.desc }

// Value returns statistics as string
func (r *IntRecorder) Value() string {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.count == 0 {
		return "N/A"
	}

	avg := float64(r.sum) / float64(r.count)
	return fmt.Sprintf("avg=%.2f min=%d max=%d count=%d", avg, r.min, r.max, r.count)
}

// Record records a value
func (r *IntRecorder) Record(v int64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.sum += v
	r.count++
	if v < r.min {
		r.min = v
	}
	if v > r.max {
		r.max = v
	}
}

// Average returns the average
func (r *IntRecorder) Average() float64 {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.count == 0 {
		return 0
	}
	return float64(r.sum) / float64(r.count)
}

// Count returns the count
func (r *IntRecorder) Count() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.count
}

// Reset resets the recorder
func (r *IntRecorder) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.sum = 0
	r.count = 0
	r.min = math.MaxInt64
	r.max = math.MinInt64
}

// LatencyRecorder records latencies
type LatencyRecorder struct {
	name  string
	desc  string
	mu    sync.Mutex
	sum   int64 // in microseconds
	count int64
	min   int64
	max   int64
	// Percentile tracking
	buckets []int64
}

// NewLatencyRecorder creates a new LatencyRecorder
func NewLatencyRecorder(name string, desc string) *LatencyRecorder {
	r := &LatencyRecorder{
		name:    name,
		desc:    desc,
		min:     math.MaxInt64,
		max:     math.MinInt64,
		buckets: make([]int64, 100), // Percentile buckets
	}
	Register(r)
	return r
}

// Name returns the name
func (r *LatencyRecorder) Name() string { return r.name }

// Describe returns the description
func (r *LatencyRecorder) Describe() string { return r.desc }

// Value returns statistics as string
func (r *LatencyRecorder) Value() string {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.count == 0 {
		return "N/A"
	}

	avg := float64(r.sum) / float64(r.count)
	return fmt.Sprintf("avg=%.2fus min=%dus max=%dus count=%d", avg, r.min, r.max, r.count)
}

// Record records a latency in microseconds
func (r *LatencyRecorder) Record(latencyUs int64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.sum += latencyUs
	r.count++
	if latencyUs < r.min {
		r.min = latencyUs
	}
	if latencyUs > r.max {
		r.max = latencyUs
	}

	// Update bucket for percentile calculation
	bucket := int(latencyUs / 1000) // 1ms buckets
	if bucket >= len(r.buckets) {
		bucket = len(r.buckets) - 1
	}
	r.buckets[bucket]++
}

// RecordDuration records a duration
func (r *LatencyRecorder) RecordDuration(d time.Duration) {
	r.Record(d.Microseconds())
}

// Average returns the average latency in microseconds
func (r *LatencyRecorder) Average() float64 {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.count == 0 {
		return 0
	}
	return float64(r.sum) / float64(r.count)
}

// Percentile returns the Nth percentile latency
func (r *LatencyRecorder) Percentile(n float64) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.count == 0 {
		return 0
	}

	target := int64(float64(r.count) * n / 100)
	cumulative := int64(0)
	for i, count := range r.buckets {
		cumulative += count
		if cumulative >= target {
			return int64(i) * 1000 // Convert bucket index to microseconds
		}
	}
	return r.max
}

// Reset resets the recorder
func (r *LatencyRecorder) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.sum = 0
	r.count = 0
	r.min = math.MaxInt64
	r.max = math.MinInt64
	for i := range r.buckets {
		r.buckets[i] = 0
	}
}

// PerSecond calculates per-second rate from an Adder
type PerSecond struct {
	name   string
	desc   string
	source *Adder
	mu     sync.Mutex
	lastTime time.Time
	lastValue int64
}

// NewPerSecond creates a new PerSecond
func NewPerSecond(name string, source *Adder, desc string) *PerSecond {
	p := &PerSecond{
		name:      name,
		desc:      desc,
		source:    source,
		lastTime:  time.Now(),
		lastValue: source.Get(),
	}
	Register(p)
	return p
}

// Name returns the name
func (p *PerSecond) Name() string { return p.name }

// Describe returns the description
func (p *PerSecond) Describe() string { return p.desc }

// Value returns the per-second rate
func (p *PerSecond) Value() string {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := time.Now()
	current := p.source.Get()
	elapsed := now.Sub(p.lastTime).Seconds()

	if elapsed < 0.001 {
		return "0"
	}

	rate := float64(current-p.lastValue) / elapsed
	p.lastTime = now
	p.lastValue = current

	return fmt.Sprintf("%.2f", rate)
}

// Status is a string status variable
type Status struct {
	name  string
	desc  string
	mu    sync.RWMutex
	value string
}

// NewStatus creates a new Status
func NewStatus(name string, desc string) *Status {
	s := &Status{name: name, desc: desc}
	Register(s)
	return s
}

// Name returns the name
func (s *Status) Name() string { return s.name }

// Describe returns the description
func (s *Status) Describe() string { return s.desc }

// Value returns the status
func (s *Status) Value() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.value
}

// Set sets the status
func (s *Status) Set(value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.value = value
}

// PassiveStatus is a status that's computed on demand
type PassiveStatus struct {
	name   string
	desc   string
	getter func() string
}

// NewPassiveStatus creates a new PassiveStatus
func NewPassiveStatus(name string, getter func() string, desc string) *PassiveStatus {
	p := &PassiveStatus{name: name, getter: getter, desc: desc}
	Register(p)
	return p
}

// Name returns the name
func (p *PassiveStatus) Name() string { return p.name }

// Describe returns the description
func (p *PassiveStatus) Describe() string { return p.desc }

// Value returns the computed value
func (p *PassiveStatus) Value() string {
	return p.getter()
}

// Window is a sliding window for time-series data
type Window struct {
	name      string
	desc      string
	mu        sync.Mutex
	size      int
	interval  time.Duration
	buckets   []int64
	timestamps []time.Time
	current   int
}

// NewWindow creates a new Window
func NewWindow(name string, size int, interval time.Duration, desc string) *Window {
	w := &Window{
		name:       name,
		desc:       desc,
		size:       size,
		interval:   interval,
		buckets:    make([]int64, size),
		timestamps: make([]time.Time, size),
	}
	Register(w)
	return w
}

// Name returns the name
func (w *Window) Name() string { return w.name }

// Describe returns the description
func (w *Window) Describe() string { return w.desc }

// Value returns the window sum
func (w *Window) Value() string {
	return fmt.Sprintf("%d", w.Sum())
}

// Add adds a value to the current bucket
func (w *Window) Add(delta int64) {
	w.mu.Lock()
	defer w.mu.Unlock()

	now := time.Now()
	w.rotate(now)
	w.buckets[w.current] += delta
}

// Sum returns the sum of all buckets
func (w *Window) Sum() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()

	now := time.Now()
	w.rotate(now)

	var sum int64
	for i := 0; i < w.size; i++ {
		if now.Sub(w.timestamps[i]) < w.interval*time.Duration(w.size) {
			sum += w.buckets[i]
		}
	}
	return sum
}

func (w *Window) rotate(now time.Time) {
	// Move to next bucket if interval has passed
	if now.Sub(w.timestamps[w.current]) >= w.interval {
		w.current = (w.current + 1) % w.size
		w.buckets[w.current] = 0
		w.timestamps[w.current] = now
	}
}
