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
	"testing"
	"time"

	"github.com/apache/brpc/go-brpc/bvar"
)

func TestAdder(t *testing.T) {
	adder := bvar.NewAdder("test_adder", "Test adder")

	if adder.Get() != 0 {
		t.Errorf("Expected initial value 0, got %d", adder.Get())
	}

	adder.Add(5)
	if adder.Get() != 5 {
		t.Errorf("Expected value 5, got %d", adder.Get())
	}

	adder.Add(3)
	if adder.Get() != 8 {
		t.Errorf("Expected value 8, got %d", adder.Get())
	}

	adder.Sub(2)
	if adder.Get() != 6 {
		t.Errorf("Expected value 6, got %d", adder.Get())
	}

	adder.Reset()
	if adder.Get() != 0 {
		t.Errorf("Expected value 0 after reset, got %d", adder.Get())
	}

	// Clean up
	bvar.Unregister("test_adder")
}

func TestMaxer(t *testing.T) {
	maxer := bvar.NewMaxer("test_maxer", "Test maxer")

	maxer.Update(10)
	if maxer.Get() != 10 {
		t.Errorf("Expected max 10, got %d", maxer.Get())
	}

	maxer.Update(5)
	if maxer.Get() != 10 {
		t.Errorf("Expected max still 10, got %d", maxer.Get())
	}

	maxer.Update(20)
	if maxer.Get() != 20 {
		t.Errorf("Expected max 20, got %d", maxer.Get())
	}

	// Clean up
	bvar.Unregister("test_maxer")
}

func TestMiner(t *testing.T) {
	miner := bvar.NewMiner("test_miner", "Test miner")

	miner.Update(10)
	if miner.Get() != 10 {
		t.Errorf("Expected min 10, got %d", miner.Get())
	}

	miner.Update(15)
	if miner.Get() != 10 {
		t.Errorf("Expected min still 10, got %d", miner.Get())
	}

	miner.Update(5)
	if miner.Get() != 5 {
		t.Errorf("Expected min 5, got %d", miner.Get())
	}

	// Clean up
	bvar.Unregister("test_miner")
}

func TestIntRecorder(t *testing.T) {
	recorder := bvar.NewIntRecorder("test_recorder", "Test recorder")

	recorder.Record(10)
	recorder.Record(20)
	recorder.Record(30)

	if recorder.Count() != 3 {
		t.Errorf("Expected count 3, got %d", recorder.Count())
	}

	avg := recorder.Average()
	if avg != 20 {
		t.Errorf("Expected average 20, got %.2f", avg)
	}

	recorder.Reset()
	if recorder.Count() != 0 {
		t.Errorf("Expected count 0 after reset, got %d", recorder.Count())
	}

	// Clean up
	bvar.Unregister("test_recorder")
}

func TestLatencyRecorder(t *testing.T) {
	recorder := bvar.NewLatencyRecorder("test_latency", "Test latency recorder")

	// Record some latencies in microseconds
	recorder.Record(100)   // 100us
	recorder.Record(200)   // 200us
	recorder.Record(300)   // 300us
	recorder.Record(1000)  // 1000us

	avg := recorder.Average()
	if avg != 400 {
		t.Errorf("Expected average 400us, got %.2f", avg)
	}

	// Record duration
	recorder.RecordDuration(500 * time.Microsecond)

	// Clean up
	bvar.Unregister("test_latency")
}

func TestStatus(t *testing.T) {
	status := bvar.NewStatus("test_status", "Test status")

	status.Set("running")
	if status.Value() != "running" {
		t.Errorf("Expected status 'running', got '%s'", status.Value())
	}

	status.Set("stopped")
	if status.Value() != "stopped" {
		t.Errorf("Expected status 'stopped', got '%s'", status.Value())
	}

	// Clean up
	bvar.Unregister("test_status")
}

func TestPassiveStatus(t *testing.T) {
	counter := 0
	status := bvar.NewPassiveStatus("test_passive", func() string {
		counter++
		return "computed"
	}, "Test passive status")

	// Value should be computed each time
	_ = status.Value()
	_ = status.Value()

	if counter != 2 {
		t.Errorf("Expected getter called 2 times, got %d", counter)
	}

	// Clean up
	bvar.Unregister("test_passive")
}

func TestWindow(t *testing.T) {
	window := bvar.NewWindow("test_window", 5, 100*time.Millisecond, "Test window")

	window.Add(10)
	window.Add(20)

	sum := window.Sum()
	if sum != 30 {
		t.Errorf("Expected sum 30, got %d", sum)
	}

	// Clean up
	bvar.Unregister("test_window")
}

func TestRegistry(t *testing.T) {
	// Create some vars
	adder := bvar.NewAdder("registry_test_adder", "Test")
	_ = bvar.NewMaxer("registry_test_maxer", "Test")

	// List all
	vars := bvar.List("")
	foundAdder := false
	foundMaxer := false
	for _, v := range vars {
		if v.Name() == "registry_test_adder" {
			foundAdder = true
		}
		if v.Name() == "registry_test_maxer" {
			foundMaxer = true
		}
	}

	if !foundAdder {
		t.Error("Adder not found in registry")
	}
	if !foundMaxer {
		t.Error("Maxer not found in registry")
	}

	// List with pattern
	vars = bvar.List("registry_test")
	if len(vars) < 2 {
		t.Errorf("Expected at least 2 vars matching pattern, got %d", len(vars))
	}

	// Get by name
	v := bvar.Get("registry_test_adder")
	if v == nil {
		t.Error("Failed to get var by name")
	}
	if v != adder {
		t.Error("Got wrong var")
	}

	// Clean up
	bvar.Unregister("registry_test_adder")
	bvar.Unregister("registry_test_maxer")
}

func TestPerSecond(t *testing.T) {
	adder := bvar.NewAdder("ps_test_adder", "Test")
	ps := bvar.NewPerSecond("ps_test_rate", adder, "Test rate")

	// Add some values
	adder.Add(100)
	time.Sleep(100 * time.Millisecond)
	adder.Add(100)

	// The rate calculation happens when Value() is called
	_ = ps.Value()

	// Clean up
	bvar.Unregister("ps_test_adder")
	bvar.Unregister("ps_test_rate")
}

func TestDumpJSON(t *testing.T) {
	// Create a var
	adder := bvar.NewAdder("json_test_adder", "Test")
	adder.Add(42)

	// Dump
	data, err := bvar.DumpJSON("json_test")
	if err != nil {
		t.Fatalf("DumpJSON failed: %v", err)
	}

	if len(data) == 0 {
		t.Error("DumpJSON returned empty data")
	}

	// Clean up
	bvar.Unregister("json_test_adder")
}

func TestConcurrentAccess(t *testing.T) {
	adder := bvar.NewAdder("concurrent_adder", "Test")

	// Concurrent adds
	done := make(chan bool)
	for i := 0; i < 10; i++ {
		go func() {
			for j := 0; j < 1000; j++ {
				adder.Add(1)
			}
			done <- true
		}()
	}

	// Wait for all goroutines
	for i := 0; i < 10; i++ {
		<-done
	}

	// Check result
	if adder.Get() != 10000 {
		t.Errorf("Expected 10000, got %d", adder.Get())
	}

	// Clean up
	bvar.Unregister("concurrent_adder")
}
