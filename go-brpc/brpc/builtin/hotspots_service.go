// Package builtin provides built-in services for debugging and monitoring.
// This file implements HotspotsService for profiling.
package builtin

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"runtime/pprof"
	"strconv"
	"time"
)

// HotspotsService provides profiling endpoints.
type HotspotsService struct{}

// NewHotspotsService creates a new HotspotsService.
func NewHotspotsService() *HotspotsService {
	return &HotspotsService{}
}

// RegisterHandlers registers the hotspots HTTP handlers.
func (h *HotspotsService) RegisterHandlers(mux *http.ServeMux) {
	mux.HandleFunc("/hotspots/cpu", h.handleCPU)
	mux.HandleFunc("/hotspots/heap", h.handleHeap)
	mux.HandleFunc("/hotspots/growth", h.handleGrowth)
	mux.HandleFunc("/hotspots/contention", h.handleContention)
	mux.HandleFunc("/hotspots/goroutine", h.handleGoroutine)
	mux.HandleFunc("/hotspots/threadcreate", h.handleThreadCreate)
	mux.HandleFunc("/hotspots/block", h.handleBlock)
	mux.HandleFunc("/hotspots/mutex", h.handleMutex)
}

// handleCPU handles CPU profiling requests.
func (h *HotspotsService) handleCPU(w http.ResponseWriter, r *http.Request) {
	seconds := 30 // default
	if s := r.URL.Query().Get("seconds"); s != "" {
		if n, err := strconv.Atoi(s); err == nil && n > 0 {
			seconds = n
		}
	}

	// Limit max duration
	if seconds > 300 {
		seconds = 300
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", "attachment; filename=cpu.prof")

	if err := pprof.StartCPUProfile(w); err != nil {
		http.Error(w, fmt.Sprintf("Could not start CPU profile: %v", err), http.StatusInternalServerError)
		return
	}
	defer pprof.StopCPUProfile()

	time.Sleep(time.Duration(seconds) * time.Second)
}

// handleHeap handles heap profiling requests.
func (h *HotspotsService) handleHeap(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", "attachment; filename=heap.prof")

	runtime.GC() // get up-to-date statistics
	if err := pprof.WriteHeapProfile(w); err != nil {
		http.Error(w, fmt.Sprintf("Could not write heap profile: %v", err), http.StatusInternalServerError)
		return
	}
}

// handleGrowth handles memory growth analysis.
func (h *HotspotsService) handleGrowth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", "attachment; filename=allocs.prof")

	p := pprof.Lookup("allocs")
	if p == nil {
		http.Error(w, "Could not find allocs profile", http.StatusInternalServerError)
		return
	}
	p.WriteTo(w, 0)
}

// handleContention handles mutex contention profiling.
func (h *HotspotsService) handleContention(w http.ResponseWriter, r *http.Request) {
	seconds := 30
	if s := r.URL.Query().Get("seconds"); s != "" {
		if n, err := strconv.Atoi(s); err == nil && n > 0 {
			seconds = n
		}
	}

	// Limit max duration
	if seconds > 300 {
		seconds = 300
	}

	// Enable mutex profiling
	prevRate := runtime.SetMutexProfileFraction(1)
	time.Sleep(time.Duration(seconds) * time.Second)
	runtime.SetMutexProfileFraction(prevRate)

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", "attachment; filename=mutex.prof")

	p := pprof.Lookup("mutex")
	if p == nil {
		http.Error(w, "Could not find mutex profile", http.StatusInternalServerError)
		return
	}
	p.WriteTo(w, 0)
}

// handleGoroutine handles goroutine profiling.
func (h *HotspotsService) handleGoroutine(w http.ResponseWriter, r *http.Request) {
	debug := 1
	if d := r.URL.Query().Get("debug"); d != "" {
		if n, err := strconv.Atoi(d); err == nil {
			debug = n
		}
	}

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")

	p := pprof.Lookup("goroutine")
	if p == nil {
		http.Error(w, "Could not find goroutine profile", http.StatusInternalServerError)
		return
	}
	p.WriteTo(w, debug)
}

// handleThreadCreate handles thread creation profiling.
func (h *HotspotsService) handleThreadCreate(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", "attachment; filename=threadcreate.prof")

	p := pprof.Lookup("threadcreate")
	if p == nil {
		http.Error(w, "Could not find threadcreate profile", http.StatusInternalServerError)
		return
	}
	p.WriteTo(w, 0)
}

// handleBlock handles blocking profiling.
func (h *HotspotsService) handleBlock(w http.ResponseWriter, r *http.Request) {
	seconds := 30
	if s := r.URL.Query().Get("seconds"); s != "" {
		if n, err := strconv.Atoi(s); err == nil && n > 0 {
			seconds = n
		}
	}

	// Limit max duration
	if seconds > 300 {
		seconds = 300
	}

	// Enable block profiling
	runtime.SetBlockProfileRate(1)
	time.Sleep(time.Duration(seconds) * time.Second)
	runtime.SetBlockProfileRate(0)

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", "attachment; filename=block.prof")

	p := pprof.Lookup("block")
	if p == nil {
		http.Error(w, "Could not find block profile", http.StatusInternalServerError)
		return
	}
	p.WriteTo(w, 0)
}

// handleMutex handles mutex profiling.
func (h *HotspotsService) handleMutex(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", "attachment; filename=mutex.prof")

	p := pprof.Lookup("mutex")
	if p == nil {
		http.Error(w, "Could not find mutex profile", http.StatusInternalServerError)
		return
	}
	p.WriteTo(w, 0)
}

// CPUProfile captures CPU profile for the given duration.
func CPUProfile(duration time.Duration) ([]byte, error) {
	var buf bytes.Buffer
	if err := pprof.StartCPUProfile(&buf); err != nil {
		return nil, fmt.Errorf("could not start CPU profile: %w", err)
	}
	time.Sleep(duration)
	pprof.StopCPUProfile()
	return buf.Bytes(), nil
}

// HeapProfile captures heap profile.
func HeapProfile() ([]byte, error) {
	var buf bytes.Buffer
	runtime.GC()
	if err := pprof.WriteHeapProfile(&buf); err != nil {
		return nil, fmt.Errorf("could not write heap profile: %w", err)
	}
	return buf.Bytes(), nil
}

// GoroutineProfile captures goroutine profile.
func GoroutineProfile(debug int) ([]byte, error) {
	var buf bytes.Buffer
	p := pprof.Lookup("goroutine")
	if p == nil {
		return nil, fmt.Errorf("could not find goroutine profile")
	}
	p.WriteTo(&buf, debug)
	return buf.Bytes(), nil
}

// WriteProfile writes a named profile to the writer.
func WriteProfile(w io.Writer, name string, debug int) error {
	p := pprof.Lookup(name)
	if p == nil {
		return fmt.Errorf("profile %q not found", name)
	}
	return p.WriteTo(w, debug)
}

// GetProfileNames returns all available profile names.
func GetProfileNames() []string {
	profiles := pprof.Profiles()
	names := make([]string, len(profiles))
	for i, p := range profiles {
		names[i] = p.Name()
	}
	return names
}

// MemStats returns current memory statistics.
func MemStats() runtime.MemStats {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m
}

// HotspotsInfo contains hotspots information.
type HotspotsInfo struct {
	// Memory
	Alloc      uint64 `json:"alloc"`
	TotalAlloc uint64 `json:"total_alloc"`
	Sys        uint64 `json:"sys"`
	NumGC      uint32 `json:"num_gc"`

	// Goroutines
	NumGoroutine int `json:"num_goroutine"`
	NumCPU       int `json:"num_cpu"`
	NumCgoCall   int64 `json:"num_cgo_call"`
}

// GetHotspotsInfo returns current hotspots information.
func GetHotspotsInfo() *HotspotsInfo {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	return &HotspotsInfo{
		Alloc:        m.Alloc,
		TotalAlloc:   m.TotalAlloc,
		Sys:          m.Sys,
		NumGC:        m.NumGC,
		NumGoroutine: runtime.NumGoroutine(),
		NumCPU:       runtime.NumCPU(),
		NumCgoCall:   runtime.NumCgoCall(),
	}
}
