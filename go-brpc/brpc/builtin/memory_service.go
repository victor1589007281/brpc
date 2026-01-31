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

package builtin

import (
	"encoding/json"
	"fmt"
	"net/http"
	"runtime"
	"time"
)

// MemoryStats contains memory statistics
type MemoryStats struct {
	// General statistics
	Alloc        uint64 `json:"alloc"`         // bytes allocated and not yet freed
	TotalAlloc   uint64 `json:"total_alloc"`   // bytes allocated (even if freed)
	Sys          uint64 `json:"sys"`           // bytes obtained from system
	Lookups      uint64 `json:"lookups"`       // number of pointer lookups
	Mallocs      uint64 `json:"mallocs"`       // number of mallocs
	Frees        uint64 `json:"frees"`         // number of frees
	
	// Heap statistics
	HeapAlloc    uint64 `json:"heap_alloc"`    // bytes allocated and not yet freed
	HeapSys      uint64 `json:"heap_sys"`      // bytes obtained from system
	HeapIdle     uint64 `json:"heap_idle"`     // bytes in idle spans
	HeapInuse    uint64 `json:"heap_inuse"`    // bytes in non-idle span
	HeapReleased uint64 `json:"heap_released"` // bytes released to the OS
	HeapObjects  uint64 `json:"heap_objects"`  // total number of allocated objects
	
	// Stack statistics
	StackInuse  uint64 `json:"stack_inuse"`   // bytes used by stack allocator
	StackSys    uint64 `json:"stack_sys"`     // bytes obtained from system for stack
	
	// Off-heap statistics
	MSpanInuse  uint64 `json:"mspan_inuse"`   // mspan structures
	MSpanSys    uint64 `json:"mspan_sys"`
	MCacheInuse uint64 `json:"mcache_inuse"`  // mcache structures
	MCacheSys   uint64 `json:"mcache_sys"`
	BuckHashSys uint64 `json:"buckhash_sys"`  // profiling bucket hash table
	GCSys       uint64 `json:"gc_sys"`        // GC metadata
	OtherSys    uint64 `json:"other_sys"`     // other system allocations
	
	// Garbage collector statistics
	NextGC       uint64  `json:"next_gc"`       // next collection will happen when HeapAlloc >= this
	LastGC       uint64  `json:"last_gc"`       // nanoseconds since 1970
	PauseTotalNs uint64  `json:"pause_total_ns"`
	NumGC        uint32  `json:"num_gc"`
	NumForcedGC  uint32  `json:"num_forced_gc"`
	GCCPUFraction float64 `json:"gc_cpu_fraction"`
	
	// Goroutine statistics
	NumGoroutine int    `json:"num_goroutine"`
	NumCPU       int    `json:"num_cpu"`
	
	// Collected at
	CollectedAt  time.Time `json:"collected_at"`
}

// MemoryService provides memory statistics
type MemoryService struct{}

// NewMemoryService creates a new MemoryService
func NewMemoryService() *MemoryService {
	return &MemoryService{}
}

// GetStats returns current memory statistics
func (s *MemoryService) GetStats() *MemoryStats {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	
	return &MemoryStats{
		Alloc:         m.Alloc,
		TotalAlloc:    m.TotalAlloc,
		Sys:           m.Sys,
		Lookups:       m.Lookups,
		Mallocs:       m.Mallocs,
		Frees:         m.Frees,
		HeapAlloc:     m.HeapAlloc,
		HeapSys:       m.HeapSys,
		HeapIdle:      m.HeapIdle,
		HeapInuse:     m.HeapInuse,
		HeapReleased:  m.HeapReleased,
		HeapObjects:   m.HeapObjects,
		StackInuse:    m.StackInuse,
		StackSys:      m.StackSys,
		MSpanInuse:    m.MSpanInuse,
		MSpanSys:      m.MSpanSys,
		MCacheInuse:   m.MCacheInuse,
		MCacheSys:     m.MCacheSys,
		BuckHashSys:   m.BuckHashSys,
		GCSys:         m.GCSys,
		OtherSys:      m.OtherSys,
		NextGC:        m.NextGC,
		LastGC:        m.LastGC,
		PauseTotalNs:  m.PauseTotalNs,
		NumGC:         m.NumGC,
		NumForcedGC:   m.NumForcedGC,
		GCCPUFraction: m.GCCPUFraction,
		NumGoroutine:  runtime.NumGoroutine(),
		NumCPU:        runtime.NumCPU(),
		CollectedAt:   time.Now(),
	}
}

// ForceGC forces a garbage collection
func (s *MemoryService) ForceGC() {
	runtime.GC()
}

// MemoryHandler returns an HTTP handler for memory info
func (s *MemoryService) MemoryHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Check for GC request
		if r.URL.Query().Get("gc") == "1" {
			s.ForceGC()
		}
		
		stats := s.GetStats()
		
		format := r.URL.Query().Get("format")
		
		if format == "json" || r.Header.Get("Accept") == "application/json" {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(stats)
			return
		}
		
		// HTML format
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		
		fmt.Fprintf(w, `<!DOCTYPE html>
<html>
<head>
<title>Memory Statistics</title>
<style>
body { font-family: Arial, sans-serif; margin: 20px; }
.section { margin-bottom: 30px; }
.section h2 { color: #333; border-bottom: 2px solid #4CAF50; padding-bottom: 10px; }
table { border-collapse: collapse; width: 100%%; max-width: 600px; }
th, td { border: 1px solid #ddd; padding: 8px; text-align: left; }
th { background-color: #4CAF50; color: white; width: 200px; }
.gc-btn { padding: 10px 20px; background: #ff5722; color: white; border: none; cursor: pointer; margin: 10px 0; }
.gc-btn:hover { background: #e64a19; }
</style>
</head>
<body>
<h1>Memory Statistics</h1>
<p>Collected at: %s</p>
<form method="GET"><button type="submit" name="gc" value="1" class="gc-btn">Force GC</button></form>

<div class="section">
<h2>General</h2>
<table>
<tr><th>Alloc</th><td>%s</td></tr>
<tr><th>Total Alloc</th><td>%s</td></tr>
<tr><th>Sys</th><td>%s</td></tr>
<tr><th>Mallocs</th><td>%d</td></tr>
<tr><th>Frees</th><td>%d</td></tr>
<tr><th>Live Objects</th><td>%d</td></tr>
</table>
</div>

<div class="section">
<h2>Heap</h2>
<table>
<tr><th>Heap Alloc</th><td>%s</td></tr>
<tr><th>Heap Sys</th><td>%s</td></tr>
<tr><th>Heap Idle</th><td>%s</td></tr>
<tr><th>Heap In-use</th><td>%s</td></tr>
<tr><th>Heap Released</th><td>%s</td></tr>
<tr><th>Heap Objects</th><td>%d</td></tr>
</table>
</div>

<div class="section">
<h2>Stack</h2>
<table>
<tr><th>Stack In-use</th><td>%s</td></tr>
<tr><th>Stack Sys</th><td>%s</td></tr>
</table>
</div>

<div class="section">
<h2>GC</h2>
<table>
<tr><th>Next GC</th><td>%s</td></tr>
<tr><th>Last GC</th><td>%s</td></tr>
<tr><th>Pause Total</th><td>%s</td></tr>
<tr><th>Num GC</th><td>%d</td></tr>
<tr><th>GC CPU Fraction</th><td>%.4f%%</td></tr>
</table>
</div>

<div class="section">
<h2>Runtime</h2>
<table>
<tr><th>Goroutines</th><td>%d</td></tr>
<tr><th>CPUs</th><td>%d</td></tr>
</table>
</div>

</body>
</html>`,
			stats.CollectedAt.Format(time.RFC3339),
			formatBytes(stats.Alloc),
			formatBytes(stats.TotalAlloc),
			formatBytes(stats.Sys),
			stats.Mallocs,
			stats.Frees,
			stats.Mallocs-stats.Frees,
			formatBytes(stats.HeapAlloc),
			formatBytes(stats.HeapSys),
			formatBytes(stats.HeapIdle),
			formatBytes(stats.HeapInuse),
			formatBytes(stats.HeapReleased),
			stats.HeapObjects,
			formatBytes(stats.StackInuse),
			formatBytes(stats.StackSys),
			formatBytes(stats.NextGC),
			time.Unix(0, int64(stats.LastGC)).Format(time.RFC3339),
			formatDuration(stats.PauseTotalNs),
			stats.NumGC,
			stats.GCCPUFraction*100,
			stats.NumGoroutine,
			stats.NumCPU,
		)
	}
}

func formatBytes(bytes uint64) string {
	const unit = 1024
	if bytes < unit {
		return fmt.Sprintf("%d B", bytes)
	}
	div, exp := uint64(unit), 0
	for n := bytes / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.2f %cB", float64(bytes)/float64(div), "KMGTPE"[exp])
}

func formatDuration(ns uint64) string {
	d := time.Duration(ns)
	if d < time.Microsecond {
		return fmt.Sprintf("%dns", ns)
	}
	if d < time.Millisecond {
		return fmt.Sprintf("%.2fμs", float64(ns)/1000)
	}
	if d < time.Second {
		return fmt.Sprintf("%.2fms", float64(ns)/1000000)
	}
	return fmt.Sprintf("%.2fs", float64(ns)/1000000000)
}
