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
	"sync/atomic"
	"testing"
	"time"

	"go-brpc/brpc/task"
)

func TestPeriodicTaskExecution(t *testing.T) {
	var counter int32

	pt := task.NewPeriodicTask("test_task", 50*time.Millisecond, func() bool {
		atomic.AddInt32(&counter, 1)
		return true // Continue running
	})

	pt.Start()
	time.Sleep(180 * time.Millisecond)
	pt.Stop()

	count := atomic.LoadInt32(&counter)
	if count < 2 {
		t.Errorf("Expected at least 2 executions, got %d", count)
	}
}

func TestPeriodicTaskAutoStop(t *testing.T) {
	var counter int32

	pt := task.NewPeriodicTask("auto_stop_task", 50*time.Millisecond, func() bool {
		count := atomic.AddInt32(&counter, 1)
		return count < 3 // Stop after 3 executions
	})

	pt.Start()
	time.Sleep(300 * time.Millisecond)

	count := atomic.LoadInt32(&counter)
	if count != 3 {
		t.Errorf("Expected exactly 3 executions, got %d", count)
	}

	if pt.IsRunning() {
		t.Error("Task should have stopped automatically")
	}
}

func TestPeriodicTaskManager(t *testing.T) {
	manager := task.NewPeriodicTaskManager()

	var task1Counter, task2Counter int32

	manager.AddTask("task1", 50*time.Millisecond, func() bool {
		atomic.AddInt32(&task1Counter, 1)
		return true
	})

	manager.AddTask("task2", 50*time.Millisecond, func() bool {
		atomic.AddInt32(&task2Counter, 1)
		return true
	})

	manager.StartAll()
	time.Sleep(130 * time.Millisecond)
	manager.StopAll()

	count1 := atomic.LoadInt32(&task1Counter)
	count2 := atomic.LoadInt32(&task2Counter)

	if count1 < 1 || count2 < 1 {
		t.Errorf("Expected both tasks to run, got counts: %d, %d", count1, count2)
	}
}

func TestPeriodicTaskManagerRemove(t *testing.T) {
	manager := task.NewPeriodicTaskManager()

	var counter int32

	manager.AddTask("removable", 50*time.Millisecond, func() bool {
		atomic.AddInt32(&counter, 1)
		return true
	})

	manager.StartAll()
	time.Sleep(80 * time.Millisecond)

	manager.RemoveTask("removable")
	time.Sleep(100 * time.Millisecond)

	countAfterRemove := atomic.LoadInt32(&counter)

	// Wait more to ensure no more executions
	time.Sleep(100 * time.Millisecond)
	finalCount := atomic.LoadInt32(&counter)

	if finalCount > countAfterRemove+1 {
		t.Errorf("Task should have stopped after removal. Before: %d, After: %d", countAfterRemove, finalCount)
	}
}

func TestPeriodicTaskStartStop(t *testing.T) {
	var counter int32

	pt := task.NewPeriodicTask("start_stop", 50*time.Millisecond, func() bool {
		atomic.AddInt32(&counter, 1)
		return true
	})

	// Start
	pt.Start()
	time.Sleep(80 * time.Millisecond)

	// Stop
	pt.Stop()
	countAfterStop := atomic.LoadInt32(&counter)

	// Wait and verify no more executions
	time.Sleep(100 * time.Millisecond)
	finalCount := atomic.LoadInt32(&counter)

	if finalCount > countAfterStop {
		t.Errorf("Task should have stopped. Before stop: %d, After wait: %d", countAfterStop, finalCount)
	}

	// Restart
	pt.Start()
	time.Sleep(80 * time.Millisecond)
	pt.Stop()

	restartCount := atomic.LoadInt32(&counter)
	if restartCount <= finalCount {
		t.Error("Task should have restarted and executed")
	}
}

func TestPeriodicTaskGetInfo(t *testing.T) {
	pt := task.NewPeriodicTask("info_task", 100*time.Millisecond, func() bool {
		return true
	})

	if pt.Name() != "info_task" {
		t.Errorf("Expected name 'info_task', got %s", pt.Name())
	}

	if pt.Interval() != 100*time.Millisecond {
		t.Errorf("Expected interval 100ms, got %v", pt.Interval())
	}

	if pt.IsRunning() {
		t.Error("Task should not be running initially")
	}

	pt.Start()
	if !pt.IsRunning() {
		t.Error("Task should be running after start")
	}

	pt.Stop()
	if pt.IsRunning() {
		t.Error("Task should not be running after stop")
	}
}
