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

// Package health provides health check and reporting functionality
package health

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// Status represents health status
type Status int

const (
	StatusUnknown Status = iota
	StatusHealthy
	StatusUnhealthy
	StatusDegraded
)

// String returns string representation of status
func (s Status) String() string {
	switch s {
	case StatusHealthy:
		return "healthy"
	case StatusUnhealthy:
		return "unhealthy"
	case StatusDegraded:
		return "degraded"
	default:
		return "unknown"
	}
}

// HealthReport represents a health check report
type HealthReport struct {
	Status      Status            `json:"status"`
	Message     string            `json:"message,omitempty"`
	Components  map[string]Status `json:"components,omitempty"`
	Timestamp   time.Time         `json:"timestamp"`
	Version     string            `json:"version,omitempty"`
	Uptime      time.Duration     `json:"uptime,omitempty"`
	Details     map[string]any    `json:"details,omitempty"`
}

// HealthReporter is the interface for customizing health page
type HealthReporter interface {
	// GenerateReport generates a health report
	GenerateReport() *HealthReport
}

// HealthChecker checks health of a specific component
type HealthChecker interface {
	// Name returns the name of the component
	Name() string
	// Check performs health check and returns status
	Check() (Status, string)
}

// DefaultHealthReporter provides default health reporting
type DefaultHealthReporter struct {
	mu         sync.RWMutex
	checkers   []HealthChecker
	startTime  time.Time
	version    string
	details    map[string]any
}

// NewDefaultHealthReporter creates a new DefaultHealthReporter
func NewDefaultHealthReporter() *DefaultHealthReporter {
	return &DefaultHealthReporter{
		checkers:  make([]HealthChecker, 0),
		startTime: time.Now(),
		details:   make(map[string]any),
	}
}

// SetVersion sets the version string
func (r *DefaultHealthReporter) SetVersion(version string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.version = version
}

// AddChecker adds a health checker
func (r *DefaultHealthReporter) AddChecker(checker HealthChecker) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checkers = append(r.checkers, checker)
}

// SetDetail sets a detail field
func (r *DefaultHealthReporter) SetDetail(key string, value any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.details[key] = value
}

// GenerateReport generates a health report
func (r *DefaultHealthReporter) GenerateReport() *HealthReport {
	r.mu.RLock()
	defer r.mu.RUnlock()

	report := &HealthReport{
		Status:     StatusHealthy,
		Timestamp:  time.Now(),
		Version:    r.version,
		Uptime:     time.Since(r.startTime),
		Components: make(map[string]Status),
		Details:    make(map[string]any),
	}

	// Copy details
	for k, v := range r.details {
		report.Details[k] = v
	}

	// Check all components
	var messages []string
	for _, checker := range r.checkers {
		status, msg := checker.Check()
		report.Components[checker.Name()] = status

		if status == StatusUnhealthy {
			report.Status = StatusUnhealthy
			if msg != "" {
				messages = append(messages, fmt.Sprintf("%s: %s", checker.Name(), msg))
			}
		} else if status == StatusDegraded && report.Status == StatusHealthy {
			report.Status = StatusDegraded
			if msg != "" {
				messages = append(messages, fmt.Sprintf("%s: %s", checker.Name(), msg))
			}
		}
	}

	if len(messages) > 0 {
		report.Message = fmt.Sprintf("%v", messages)
	}

	return report
}

// FuncHealthChecker wraps a function as HealthChecker
type FuncHealthChecker struct {
	name    string
	checkFn func() (Status, string)
}

// NewFuncHealthChecker creates a new FuncHealthChecker
func NewFuncHealthChecker(name string, fn func() (Status, string)) *FuncHealthChecker {
	return &FuncHealthChecker{name: name, checkFn: fn}
}

// Name returns the checker name
func (c *FuncHealthChecker) Name() string {
	return c.name
}

// Check performs the health check
func (c *FuncHealthChecker) Check() (Status, string) {
	return c.checkFn()
}

// HealthHandler creates an HTTP handler for health checks
func HealthHandler(reporter HealthReporter) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		report := reporter.GenerateReport()

		w.Header().Set("Content-Type", "application/json")

		switch report.Status {
		case StatusHealthy:
			w.WriteHeader(http.StatusOK)
		case StatusDegraded:
			w.WriteHeader(http.StatusOK) // Still OK but degraded
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}

		json.NewEncoder(w).Encode(report)
	}
}

// SimpleHealthReporter always returns healthy status
type SimpleHealthReporter struct {
	status  Status
	message string
}

// NewSimpleHealthReporter creates a SimpleHealthReporter
func NewSimpleHealthReporter(status Status, message string) *SimpleHealthReporter {
	return &SimpleHealthReporter{status: status, message: message}
}

// GenerateReport returns a simple report
func (r *SimpleHealthReporter) GenerateReport() *HealthReport {
	return &HealthReport{
		Status:    r.status,
		Message:   r.message,
		Timestamp: time.Now(),
	}
}

// SetStatus updates the status
func (r *SimpleHealthReporter) SetStatus(status Status, message string) {
	r.status = status
	r.message = message
}

// DatabaseHealthChecker checks database connectivity
type DatabaseHealthChecker struct {
	name   string
	pingFn func() error
}

// NewDatabaseHealthChecker creates a database health checker
func NewDatabaseHealthChecker(name string, pingFn func() error) *DatabaseHealthChecker {
	return &DatabaseHealthChecker{name: name, pingFn: pingFn}
}

// Name returns the checker name
func (c *DatabaseHealthChecker) Name() string {
	return c.name
}

// Check checks database health
func (c *DatabaseHealthChecker) Check() (Status, string) {
	if err := c.pingFn(); err != nil {
		return StatusUnhealthy, err.Error()
	}
	return StatusHealthy, ""
}

// MemoryHealthChecker checks memory usage
type MemoryHealthChecker struct {
	threshold float64 // percentage threshold (0-1)
	getUsage  func() float64
}

// NewMemoryHealthChecker creates a memory health checker
func NewMemoryHealthChecker(threshold float64, getUsage func() float64) *MemoryHealthChecker {
	return &MemoryHealthChecker{threshold: threshold, getUsage: getUsage}
}

// Name returns the checker name
func (c *MemoryHealthChecker) Name() string {
	return "memory"
}

// Check checks memory health
func (c *MemoryHealthChecker) Check() (Status, string) {
	usage := c.getUsage()
	if usage > c.threshold {
		return StatusDegraded, fmt.Sprintf("memory usage %.1f%% exceeds threshold %.1f%%", usage*100, c.threshold*100)
	}
	return StatusHealthy, ""
}
