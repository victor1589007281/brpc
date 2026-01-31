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

// Package task provides periodic task scheduling
package task

import (
	"container/heap"
	"sync"
	"time"
)

// PeriodicTask is a task that can be scheduled to run periodically.
// Each call to OnTriggeringTask runs in a separate goroutine.
type PeriodicTask interface {
	// OnTriggeringTask is called when the task is triggered.
	// Returns true if the task should be scheduled again, along with the next run time.
	// Returns false if the task is completed.
	OnTriggeringTask() (reschedule bool, nextTime time.Time)

	// OnDestroyingTask is called when the task is being destroyed.
	OnDestroyingTask()
}

// scheduledTask wraps a task with its scheduled time
type scheduledTask struct {
	task     PeriodicTask
	runAt    time.Time
	index    int
}

// taskHeap implements heap.Interface for scheduled tasks
type taskHeap []*scheduledTask

func (h taskHeap) Len() int           { return len(h) }
func (h taskHeap) Less(i, j int) bool { return h[i].runAt.Before(h[j].runAt) }
func (h taskHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *taskHeap) Push(x interface{}) {
	n := len(*h)
	task := x.(*scheduledTask)
	task.index = n
	*h = append(*h, task)
}

func (h *taskHeap) Pop() interface{} {
	old := *h
	n := len(old)
	task := old[n-1]
	old[n-1] = nil
	task.index = -1
	*h = old[0 : n-1]
	return task
}

// PeriodicTaskManager manages periodic tasks
type PeriodicTaskManager struct {
	mu       sync.Mutex
	tasks    taskHeap
	running  bool
	stopChan chan struct{}
	wg       sync.WaitGroup
}

var (
	globalManager     *PeriodicTaskManager
	globalManagerOnce sync.Once
)

// GetGlobalManager returns the global periodic task manager
func GetGlobalManager() *PeriodicTaskManager {
	globalManagerOnce.Do(func() {
		globalManager = NewPeriodicTaskManager()
		globalManager.Start()
	})
	return globalManager
}

// NewPeriodicTaskManager creates a new PeriodicTaskManager
func NewPeriodicTaskManager() *PeriodicTaskManager {
	return &PeriodicTaskManager{
		tasks:    make(taskHeap, 0),
		stopChan: make(chan struct{}),
	}
}

// Start starts the task manager
func (m *PeriodicTaskManager) Start() {
	m.mu.Lock()
	if m.running {
		m.mu.Unlock()
		return
	}
	m.running = true
	m.stopChan = make(chan struct{})
	m.mu.Unlock()

	m.wg.Add(1)
	go m.run()
}

// Stop stops the task manager
func (m *PeriodicTaskManager) Stop() {
	m.mu.Lock()
	if !m.running {
		m.mu.Unlock()
		return
	}
	m.running = false
	close(m.stopChan)
	m.mu.Unlock()

	m.wg.Wait()

	// Destroy all remaining tasks
	m.mu.Lock()
	for _, st := range m.tasks {
		st.task.OnDestroyingTask()
	}
	m.tasks = make(taskHeap, 0)
	m.mu.Unlock()
}

// StartTaskAt schedules a task to run at the specified time
func (m *PeriodicTaskManager) StartTaskAt(task PeriodicTask, runAt time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()

	st := &scheduledTask{
		task:  task,
		runAt: runAt,
	}
	heap.Push(&m.tasks, st)
}

// StartTaskAfter schedules a task to run after the specified duration
func (m *PeriodicTaskManager) StartTaskAfter(task PeriodicTask, delay time.Duration) {
	m.StartTaskAt(task, time.Now().Add(delay))
}

// StartTaskNow schedules a task to run immediately
func (m *PeriodicTaskManager) StartTaskNow(task PeriodicTask) {
	m.StartTaskAt(task, time.Now())
}

func (m *PeriodicTaskManager) run() {
	defer m.wg.Done()

	timer := time.NewTimer(time.Hour) // Initial long timeout
	defer timer.Stop()

	for {
		m.mu.Lock()
		if len(m.tasks) == 0 {
			m.mu.Unlock()
			timer.Reset(time.Hour)
		} else {
			nextTask := m.tasks[0]
			delay := time.Until(nextTask.runAt)
			if delay <= 0 {
				// Task is ready to run
				heap.Pop(&m.tasks)
				m.mu.Unlock()

				// Run task in goroutine
				go m.executeTask(nextTask.task)
				continue
			}
			m.mu.Unlock()
			timer.Reset(delay)
		}

		select {
		case <-m.stopChan:
			return
		case <-timer.C:
			// Timer fired, loop to check tasks
		}
	}
}

func (m *PeriodicTaskManager) executeTask(task PeriodicTask) {
	defer func() {
		if r := recover(); r != nil {
			// Task panicked, destroy it
			task.OnDestroyingTask()
		}
	}()

	reschedule, nextTime := task.OnTriggeringTask()
	if reschedule {
		m.StartTaskAt(task, nextTime)
	} else {
		task.OnDestroyingTask()
	}
}

// TaskCount returns the number of pending tasks
func (m *PeriodicTaskManager) TaskCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.tasks)
}

// StartTaskAt is a convenience function using the global manager
func StartTaskAt(task PeriodicTask, runAt time.Time) {
	GetGlobalManager().StartTaskAt(task, runAt)
}

// FuncTask wraps a function as a PeriodicTask
type FuncTask struct {
	fn        func() (bool, time.Time)
	onDestroy func()
}

// NewFuncTask creates a new FuncTask
func NewFuncTask(fn func() (bool, time.Time), onDestroy func()) *FuncTask {
	return &FuncTask{
		fn:        fn,
		onDestroy: onDestroy,
	}
}

// OnTriggeringTask implements PeriodicTask
func (t *FuncTask) OnTriggeringTask() (bool, time.Time) {
	if t.fn != nil {
		return t.fn()
	}
	return false, time.Time{}
}

// OnDestroyingTask implements PeriodicTask
func (t *FuncTask) OnDestroyingTask() {
	if t.onDestroy != nil {
		t.onDestroy()
	}
}

// IntervalTask runs at fixed intervals
type IntervalTask struct {
	fn       func() bool
	interval time.Duration
}

// NewIntervalTask creates a task that runs at fixed intervals
func NewIntervalTask(interval time.Duration, fn func() bool) *IntervalTask {
	return &IntervalTask{
		fn:       fn,
		interval: interval,
	}
}

// OnTriggeringTask implements PeriodicTask
func (t *IntervalTask) OnTriggeringTask() (bool, time.Time) {
	if t.fn != nil {
		if t.fn() {
			return true, time.Now().Add(t.interval)
		}
	}
	return false, time.Time{}
}

// OnDestroyingTask implements PeriodicTask
func (t *IntervalTask) OnDestroyingTask() {}

// CronTask runs according to a schedule
type CronTask struct {
	fn       func() bool
	schedule Schedule
}

// Schedule defines when a task should run
type Schedule interface {
	Next(time.Time) time.Time
}

// NewCronTask creates a task that runs according to a schedule
func NewCronTask(schedule Schedule, fn func() bool) *CronTask {
	return &CronTask{
		fn:       fn,
		schedule: schedule,
	}
}

// OnTriggeringTask implements PeriodicTask
func (t *CronTask) OnTriggeringTask() (bool, time.Time) {
	if t.fn != nil {
		if t.fn() {
			return true, t.schedule.Next(time.Now())
		}
	}
	return false, time.Time{}
}

// OnDestroyingTask implements PeriodicTask
func (t *CronTask) OnDestroyingTask() {}

// FixedIntervalSchedule runs at fixed intervals
type FixedIntervalSchedule struct {
	interval time.Duration
}

// NewFixedIntervalSchedule creates a fixed interval schedule
func NewFixedIntervalSchedule(interval time.Duration) *FixedIntervalSchedule {
	return &FixedIntervalSchedule{interval: interval}
}

// Next implements Schedule
func (s *FixedIntervalSchedule) Next(now time.Time) time.Time {
	return now.Add(s.interval)
}

// DailySchedule runs at a specific time each day
type DailySchedule struct {
	hour   int
	minute int
	second int
}

// NewDailySchedule creates a daily schedule
func NewDailySchedule(hour, minute, second int) *DailySchedule {
	return &DailySchedule{
		hour:   hour,
		minute: minute,
		second: second,
	}
}

// Next implements Schedule
func (s *DailySchedule) Next(now time.Time) time.Time {
	next := time.Date(now.Year(), now.Month(), now.Day(),
		s.hour, s.minute, s.second, 0, now.Location())
	if next.Before(now) || next.Equal(now) {
		next = next.Add(24 * time.Hour)
	}
	return next
}
