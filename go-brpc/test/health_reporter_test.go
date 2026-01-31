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

package test

import (
	"errors"
	"testing"

	"go-brpc/brpc/health"
)

func TestHealthStatus(t *testing.T) {
	if health.StatusHealthy.String() != "healthy" {
		t.Error("StatusHealthy should be 'healthy'")
	}

	if health.StatusUnhealthy.String() != "unhealthy" {
		t.Error("StatusUnhealthy should be 'unhealthy'")
	}

	if health.StatusDegraded.String() != "degraded" {
		t.Error("StatusDegraded should be 'degraded'")
	}
}

func TestDefaultHealthReporter(t *testing.T) {
	reporter := health.NewDefaultHealthReporter()
	reporter.SetVersion("1.0.0")

	report := reporter.GenerateReport()

	if report.Status != health.StatusHealthy {
		t.Error("Default report should be healthy")
	}

	if report.Version != "1.0.0" {
		t.Errorf("Expected version '1.0.0', got '%s'", report.Version)
	}

	if report.Uptime <= 0 {
		t.Error("Uptime should be positive")
	}
}

func TestHealthReporterWithCheckers(t *testing.T) {
	reporter := health.NewDefaultHealthReporter()

	// Add healthy checker
	reporter.AddChecker(health.NewFuncHealthChecker("component1", func() (health.Status, string) {
		return health.StatusHealthy, ""
	}))

	// Add unhealthy checker
	reporter.AddChecker(health.NewFuncHealthChecker("component2", func() (health.Status, string) {
		return health.StatusUnhealthy, "component failed"
	}))

	report := reporter.GenerateReport()

	if report.Status != health.StatusUnhealthy {
		t.Error("Report should be unhealthy when any component is unhealthy")
	}

	if report.Components["component1"] != health.StatusHealthy {
		t.Error("component1 should be healthy")
	}

	if report.Components["component2"] != health.StatusUnhealthy {
		t.Error("component2 should be unhealthy")
	}
}

func TestHealthReporterDegraded(t *testing.T) {
	reporter := health.NewDefaultHealthReporter()

	reporter.AddChecker(health.NewFuncHealthChecker("component1", func() (health.Status, string) {
		return health.StatusHealthy, ""
	}))

	reporter.AddChecker(health.NewFuncHealthChecker("component2", func() (health.Status, string) {
		return health.StatusDegraded, "degraded performance"
	}))

	report := reporter.GenerateReport()

	if report.Status != health.StatusDegraded {
		t.Error("Report should be degraded when any component is degraded")
	}
}

func TestSimpleHealthReporter(t *testing.T) {
	reporter := health.NewSimpleHealthReporter(health.StatusHealthy, "OK")

	report := reporter.GenerateReport()

	if report.Status != health.StatusHealthy {
		t.Error("Expected healthy status")
	}

	if report.Message != "OK" {
		t.Errorf("Expected message 'OK', got '%s'", report.Message)
	}

	reporter.SetStatus(health.StatusUnhealthy, "Failed")
	report = reporter.GenerateReport()

	if report.Status != health.StatusUnhealthy {
		t.Error("Expected unhealthy status after update")
	}
}

func TestDatabaseHealthChecker(t *testing.T) {
	// Test healthy database
	healthyChecker := health.NewDatabaseHealthChecker("db", func() error {
		return nil
	})

	status, msg := healthyChecker.Check()
	if status != health.StatusHealthy {
		t.Error("Should be healthy when ping succeeds")
	}
	if msg != "" {
		t.Error("Message should be empty when healthy")
	}

	// Test unhealthy database
	unhealthyChecker := health.NewDatabaseHealthChecker("db", func() error {
		return errors.New("connection refused")
	})

	status, msg = unhealthyChecker.Check()
	if status != health.StatusUnhealthy {
		t.Error("Should be unhealthy when ping fails")
	}
	if msg == "" {
		t.Error("Message should not be empty when unhealthy")
	}
}

func TestMemoryHealthChecker(t *testing.T) {
	// Test under threshold
	checker := health.NewMemoryHealthChecker(0.8, func() float64 {
		return 0.5 // 50% usage
	})

	status, _ := checker.Check()
	if status != health.StatusHealthy {
		t.Error("Should be healthy when under threshold")
	}

	// Test over threshold
	checker2 := health.NewMemoryHealthChecker(0.8, func() float64 {
		return 0.9 // 90% usage
	})

	status, msg := checker2.Check()
	if status != health.StatusDegraded {
		t.Error("Should be degraded when over threshold")
	}
	if msg == "" {
		t.Error("Message should explain the issue")
	}
}

func TestHealthReporterWithDetails(t *testing.T) {
	reporter := health.NewDefaultHealthReporter()
	reporter.SetDetail("build", "abc123")
	reporter.SetDetail("environment", "production")

	report := reporter.GenerateReport()

	if report.Details["build"] != "abc123" {
		t.Error("Should contain build detail")
	}

	if report.Details["environment"] != "production" {
		t.Error("Should contain environment detail")
	}
}
