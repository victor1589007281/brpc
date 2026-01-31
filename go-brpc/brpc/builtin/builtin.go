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

// Package builtin provides built-in services for debugging and monitoring
package builtin

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"runtime"
	"runtime/pprof"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/apache/brpc/go-brpc/brpc/tracing"
	"github.com/apache/brpc/go-brpc/bvar"
)

// ServiceInfo holds information about a registered service
type ServiceInfo struct {
	Name        string
	FullName    string
	MethodCount int
	Methods     []string
}

// ServerStats holds server statistics
type ServerStats struct {
	StartTime        time.Time
	Uptime           time.Duration
	NumGoroutines    int
	NumCPU           int
	GoVersion        string
	GOOS             string
	GOARCH           string
	MemStats         runtime.MemStats
	Services         []ServiceInfo
	TotalConnections int64
	ActiveRequests   int64
}

var (
	serverStats ServerStats
	statsMu     sync.RWMutex
	startTime   = time.Now()
)

// UpdateStats updates server statistics
func UpdateStats(services []ServiceInfo, totalConns, activeReqs int64) {
	statsMu.Lock()
	defer statsMu.Unlock()

	serverStats.StartTime = startTime
	serverStats.Uptime = time.Since(startTime)
	serverStats.NumGoroutines = runtime.NumGoroutine()
	serverStats.NumCPU = runtime.NumCPU()
	serverStats.GoVersion = runtime.Version()
	serverStats.GOOS = runtime.GOOS
	serverStats.GOARCH = runtime.GOARCH
	runtime.ReadMemStats(&serverStats.MemStats)
	serverStats.Services = services
	serverStats.TotalConnections = totalConns
	serverStats.ActiveRequests = activeReqs
}

// GetStats returns current server statistics
func GetStats() ServerStats {
	statsMu.RLock()
	defer statsMu.RUnlock()
	return serverStats
}

// HealthService provides health check endpoint
type HealthService struct {
	customCheck func() error
}

// NewHealthService creates a new HealthService
func NewHealthService() *HealthService {
	return &HealthService{}
}

// SetCustomCheck sets a custom health check function
func (s *HealthService) SetCustomCheck(check func() error) {
	s.customCheck = check
}

// ServeHTTP handles health check requests
func (s *HealthService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.customCheck != nil {
		if err := s.customCheck(); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprintf(w, "unhealthy: %v", err)
			return
		}
	}

	w.WriteHeader(http.StatusOK)
	w.Write([]byte("OK"))
}

// StatusService provides server status endpoint
type StatusService struct{}

// NewStatusService creates a new StatusService
func NewStatusService() *StatusService {
	return &StatusService{}
}

// ServeHTTP handles status requests
func (s *StatusService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	stats := GetStats()

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprintf(w, `<!DOCTYPE html>
<html>
<head>
    <title>Server Status</title>
    <style>
        body { font-family: Arial, sans-serif; margin: 20px; }
        h1 { color: #333; }
        table { border-collapse: collapse; width: 100%%; margin-bottom: 20px; }
        th, td { border: 1px solid #ddd; padding: 8px; text-align: left; }
        th { background-color: #f4f4f4; }
        .section { margin-bottom: 30px; }
    </style>
</head>
<body>
    <h1>Server Status</h1>
    
    <div class="section">
        <h2>General Information</h2>
        <table>
            <tr><th>Property</th><th>Value</th></tr>
            <tr><td>Start Time</td><td>%s</td></tr>
            <tr><td>Uptime</td><td>%s</td></tr>
            <tr><td>Go Version</td><td>%s</td></tr>
            <tr><td>OS/Arch</td><td>%s/%s</td></tr>
            <tr><td>CPUs</td><td>%d</td></tr>
            <tr><td>Goroutines</td><td>%d</td></tr>
        </table>
    </div>
    
    <div class="section">
        <h2>Memory Statistics</h2>
        <table>
            <tr><th>Property</th><th>Value</th></tr>
            <tr><td>Alloc</td><td>%d MB</td></tr>
            <tr><td>TotalAlloc</td><td>%d MB</td></tr>
            <tr><td>Sys</td><td>%d MB</td></tr>
            <tr><td>NumGC</td><td>%d</td></tr>
            <tr><td>HeapObjects</td><td>%d</td></tr>
        </table>
    </div>
    
    <div class="section">
        <h2>Connections</h2>
        <table>
            <tr><th>Property</th><th>Value</th></tr>
            <tr><td>Total Connections</td><td>%d</td></tr>
            <tr><td>Active Requests</td><td>%d</td></tr>
        </table>
    </div>
    
    <div class="section">
        <h2>Services</h2>
        <table>
            <tr><th>Service</th><th>Methods</th></tr>
`,
		stats.StartTime.Format(time.RFC3339),
		stats.Uptime.String(),
		stats.GoVersion,
		stats.GOOS, stats.GOARCH,
		stats.NumCPU,
		stats.NumGoroutines,
		stats.MemStats.Alloc/1024/1024,
		stats.MemStats.TotalAlloc/1024/1024,
		stats.MemStats.Sys/1024/1024,
		stats.MemStats.NumGC,
		stats.MemStats.HeapObjects,
		stats.TotalConnections,
		stats.ActiveRequests,
	)

	for _, svc := range stats.Services {
		fmt.Fprintf(w, "            <tr><td>%s</td><td>%s</td></tr>\n",
			svc.FullName, strings.Join(svc.Methods, ", "))
	}

	fmt.Fprintf(w, `        </table>
    </div>
</body>
</html>`)
}

// VarsService provides bvar variables endpoint
type VarsService struct{}

// NewVarsService creates a new VarsService
func NewVarsService() *VarsService {
	return &VarsService{}
}

// ServeHTTP handles vars requests
func (s *VarsService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	format := r.URL.Query().Get("format")
	filter := r.URL.Query().Get("filter")

	vars := bvar.ListAll()

	// Apply filter
	if filter != "" {
		var filtered []bvar.VarInfo
		for _, v := range vars {
			if strings.Contains(v.Name, filter) {
				filtered = append(filtered, v)
			}
		}
		vars = filtered
	}

	// Sort by name
	sort.Slice(vars, func(i, j int) bool {
		return vars[i].Name < vars[j].Name
	})

	switch format {
	case "json":
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(vars)
	default:
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		for _, v := range vars {
			fmt.Fprintf(w, "%s : %s\n", v.Name, v.Value)
		}
	}
}

// PrometheusMetricsService provides Prometheus metrics endpoint
type PrometheusMetricsService struct{}

// NewPrometheusMetricsService creates a new PrometheusMetricsService
func NewPrometheusMetricsService() *PrometheusMetricsService {
	return &PrometheusMetricsService{}
}

// ServeHTTP handles Prometheus metrics requests
func (s *PrometheusMetricsService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	DumpPrometheusMetrics(w)
}

// DumpPrometheusMetrics writes Prometheus-formatted metrics
func DumpPrometheusMetrics(w http.ResponseWriter) {
	vars := bvar.ListAll()

	for _, v := range vars {
		// Convert bvar name to prometheus format
		name := GetMetricsName(v.Name)
		if name == "" {
			continue
		}

		// Write metric with optional help and type
		fmt.Fprintf(w, "# TYPE %s gauge\n", name)
		fmt.Fprintf(w, "%s %s\n", name, v.Value)
	}

	// Add Go runtime metrics
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)

	fmt.Fprintf(w, "# TYPE go_goroutines gauge\n")
	fmt.Fprintf(w, "go_goroutines %d\n", runtime.NumGoroutine())

	fmt.Fprintf(w, "# TYPE go_memstats_alloc_bytes gauge\n")
	fmt.Fprintf(w, "go_memstats_alloc_bytes %d\n", memStats.Alloc)

	fmt.Fprintf(w, "# TYPE go_memstats_sys_bytes gauge\n")
	fmt.Fprintf(w, "go_memstats_sys_bytes %d\n", memStats.Sys)

	fmt.Fprintf(w, "# TYPE go_memstats_heap_objects gauge\n")
	fmt.Fprintf(w, "go_memstats_heap_objects %d\n", memStats.HeapObjects)

	fmt.Fprintf(w, "# TYPE go_gc_duration_seconds summary\n")
	fmt.Fprintf(w, "go_gc_duration_seconds_count %d\n", memStats.NumGC)
}

// GetMetricsName converts a bvar name to prometheus format
func GetMetricsName(name string) string {
	// Replace invalid characters
	name = strings.ReplaceAll(name, ".", "_")
	name = strings.ReplaceAll(name, "-", "_")
	name = strings.ReplaceAll(name, "/", "_")

	// Remove leading underscores
	name = strings.TrimLeft(name, "_")

	// Add prefix if needed
	if len(name) > 0 && name[0] >= '0' && name[0] <= '9' {
		name = "brpc_" + name
	}

	return name
}

// RPCzService provides rpcz endpoint for tracing
type RPCzService struct{}

// NewRPCzService creates a new RPCzService
func NewRPCzService() *RPCzService {
	return &RPCzService{}
}

// ServeHTTP handles rpcz requests
func (s *RPCzService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	format := r.URL.Query().Get("format")
	maxScan := 100

	spans := tracing.ListSpans(time.Now().UnixMicro(), maxScan, nil)

	switch format {
	case "json":
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(spans)
	default:
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		fmt.Fprintf(w, `<!DOCTYPE html>
<html>
<head>
    <title>RPCz</title>
    <style>
        body { font-family: monospace; margin: 20px; }
        table { border-collapse: collapse; width: 100%%; }
        th, td { border: 1px solid #ddd; padding: 4px; text-align: left; font-size: 12px; }
        th { background-color: #f4f4f4; }
        .error { color: red; }
    </style>
</head>
<body>
    <h1>RPCz</h1>
    <table>
        <tr>
            <th>TraceID</th>
            <th>SpanID</th>
            <th>Method</th>
            <th>Start</th>
            <th>Duration</th>
            <th>Remote</th>
            <th>Request Size</th>
            <th>Response Size</th>
            <th>Error</th>
        </tr>
`)

		for _, span := range spans {
			durationUs := span.EndTimeUs - span.StartTimeUs
			errorClass := ""
			if span.ErrorCode != 0 {
				errorClass = " class=\"error\""
			}

			fmt.Fprintf(w, `        <tr%s>
            <td>%016x</td>
            <td>%016x</td>
            <td>%s</td>
            <td>%s</td>
            <td>%d us</td>
            <td>%s</td>
            <td>%d</td>
            <td>%d</td>
            <td>%d</td>
        </tr>
`,
				errorClass,
				span.TraceID,
				span.SpanID,
				span.FullMethodName,
				time.UnixMicro(span.StartTimeUs).Format("15:04:05.000"),
				durationUs,
				span.RemoteSide,
				span.RequestSize,
				span.ResponseSize,
				span.ErrorCode,
			)
		}

		fmt.Fprintf(w, `    </table>
</body>
</html>`)
	}
}

// PProfService provides pprof endpoints
type PProfService struct{}

// NewPProfService creates a new PProfService
func NewPProfService() *PProfService {
	return &PProfService{}
}

// ServeHTTP handles pprof requests
func (s *PProfService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/pprof/")

	switch path {
	case "", "index":
		s.indexHandler(w, r)
	case "cmdline":
		fmt.Fprintf(w, strings.Join(os.Args, "\x00"))
	case "profile":
		s.profileHandler(w, r)
	case "heap":
		pprof.Lookup("heap").WriteTo(w, 2)
	case "goroutine":
		pprof.Lookup("goroutine").WriteTo(w, 2)
	case "block":
		pprof.Lookup("block").WriteTo(w, 2)
	case "threadcreate":
		pprof.Lookup("threadcreate").WriteTo(w, 2)
	case "mutex":
		pprof.Lookup("mutex").WriteTo(w, 2)
	case "allocs":
		pprof.Lookup("allocs").WriteTo(w, 2)
	default:
		http.NotFound(w, r)
	}
}

func (s *PProfService) indexHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprintf(w, `<html>
<head>
    <title>pprof</title>
</head>
<body>
    <h1>pprof</h1>
    <ul>
        <li><a href="/pprof/heap">heap</a></li>
        <li><a href="/pprof/goroutine">goroutine</a></li>
        <li><a href="/pprof/block">block</a></li>
        <li><a href="/pprof/threadcreate">threadcreate</a></li>
        <li><a href="/pprof/mutex">mutex</a></li>
        <li><a href="/pprof/allocs">allocs</a></li>
        <li><a href="/pprof/profile?seconds=30">CPU profile (30s)</a></li>
    </ul>
</body>
</html>`)
}

func (s *PProfService) profileHandler(w http.ResponseWriter, r *http.Request) {
	seconds := 30
	if sec := r.URL.Query().Get("seconds"); sec != "" {
		fmt.Sscanf(sec, "%d", &seconds)
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	pprof.StartCPUProfile(w)
	time.Sleep(time.Duration(seconds) * time.Second)
	pprof.StopCPUProfile()
}

// FlagsService provides gflags-like flags endpoint
type FlagsService struct {
	flags map[string]interface{}
	mu    sync.RWMutex
}

// NewFlagsService creates a new FlagsService
func NewFlagsService() *FlagsService {
	return &FlagsService{
		flags: make(map[string]interface{}),
	}
}

// SetFlag sets a flag value
func (s *FlagsService) SetFlag(name string, value interface{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.flags[name] = value
}

// ServeHTTP handles flags requests
func (s *FlagsService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	format := r.URL.Query().Get("format")

	switch format {
	case "json":
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(s.flags)
	default:
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		for name, value := range s.flags {
			fmt.Fprintf(w, "%s=%v\n", name, value)
		}
	}
}

// VersionService provides version information endpoint
type VersionService struct {
	version   string
	buildInfo string
}

// NewVersionService creates a new VersionService
func NewVersionService(version, buildInfo string) *VersionService {
	return &VersionService{
		version:   version,
		buildInfo: buildInfo,
	}
}

// ServeHTTP handles version requests
func (s *VersionService) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	fmt.Fprintf(w, "Version: %s\n", s.version)
	fmt.Fprintf(w, "Build Info: %s\n", s.buildInfo)
	fmt.Fprintf(w, "Go Version: %s\n", runtime.Version())
}

// BuiltinServices holds all built-in services
type BuiltinServices struct {
	Health     *HealthService
	Status     *StatusService
	Vars       *VarsService
	Prometheus *PrometheusMetricsService
	RPCz       *RPCzService
	PProf      *PProfService
	Flags      *FlagsService
	Version    *VersionService
}

// NewBuiltinServices creates all built-in services
func NewBuiltinServices(version, buildInfo string) *BuiltinServices {
	return &BuiltinServices{
		Health:     NewHealthService(),
		Status:     NewStatusService(),
		Vars:       NewVarsService(),
		Prometheus: NewPrometheusMetricsService(),
		RPCz:       NewRPCzService(),
		PProf:      NewPProfService(),
		Flags:      NewFlagsService(),
		Version:    NewVersionService(version, buildInfo),
	}
}

// RegisterRoutes registers all built-in service routes
func (bs *BuiltinServices) RegisterRoutes(mux *http.ServeMux) {
	mux.Handle("/health", bs.Health)
	mux.Handle("/status", bs.Status)
	mux.Handle("/vars", bs.Vars)
	mux.Handle("/metrics", bs.Prometheus)
	mux.Handle("/rpcz", bs.RPCz)
	mux.Handle("/pprof/", bs.PProf)
	mux.Handle("/flags", bs.Flags)
	mux.Handle("/version", bs.Version)
}
