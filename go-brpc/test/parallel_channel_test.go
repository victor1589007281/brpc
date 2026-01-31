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
	"context"
	"sync/atomic"
	"testing"

	"github.com/apache/brpc/go-brpc/brpc/channel"
	"github.com/apache/brpc/go-brpc/brpc/controller"
)

// MockChannel is a mock channel for testing
type MockChannel struct {
	callCount int32
	failOn    int32 // Fail when callCount reaches this value
	response  interface{}
}

func (m *MockChannel) CallMethod(ctx context.Context, cntl *controller.Controller, method string, request, response interface{}) error {
	atomic.AddInt32(&m.callCount, 1)
	if m.failOn > 0 && atomic.LoadInt32(&m.callCount) == m.failOn {
		return cntl.Error()
	}
	return nil
}

func (m *MockChannel) CheckHealth() error {
	return nil
}

func TestParallelChannelInit(t *testing.T) {
	pc := channel.NewParallelChannel()

	opts := &channel.ParallelChannelOptions{
		TimeoutMs:    1000,
		FailLimit:    2,
		SuccessLimit: -1,
	}

	err := pc.Init(opts)
	if err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	if pc.ChannelCount() != 0 {
		t.Error("Expected 0 channels initially")
	}
}

func TestParallelChannelAddChannel(t *testing.T) {
	pc := channel.NewParallelChannel()
	pc.Init(nil)

	mock1 := &MockChannel{}
	mock2 := &MockChannel{}

	err := pc.AddChannel(mock1, channel.DoesNotOwnChannel, nil, nil)
	if err != nil {
		t.Fatalf("AddChannel failed: %v", err)
	}

	err = pc.AddChannel(mock2, channel.DoesNotOwnChannel, nil, nil)
	if err != nil {
		t.Fatalf("AddChannel failed: %v", err)
	}

	if pc.ChannelCount() != 2 {
		t.Errorf("Expected 2 channels, got %d", pc.ChannelCount())
	}
}

func TestParallelChannelReset(t *testing.T) {
	pc := channel.NewParallelChannel()
	pc.Init(nil)

	mock := &MockChannel{}
	pc.AddChannel(mock, channel.DoesNotOwnChannel, nil, nil)

	pc.Reset()

	if pc.ChannelCount() != 0 {
		t.Error("Expected 0 channels after reset")
	}
}

func TestSubCall(t *testing.T) {
	// Test normal SubCall
	sc := channel.NewSubCall("method", "request", "response", 0)
	if sc.IsBad() {
		t.Error("Normal SubCall should not be bad")
	}
	if sc.IsSkip() {
		t.Error("Normal SubCall should not be skip")
	}

	// Test bad SubCall
	bad := channel.BadSubCall()
	if !bad.IsBad() {
		t.Error("Bad SubCall should be bad")
	}

	// Test skip SubCall
	skip := channel.SkipSubCall()
	if !skip.IsSkip() {
		t.Error("Skip SubCall should be skip")
	}
}

func TestDefaultCallMapper(t *testing.T) {
	mapper := &channel.DefaultCallMapper{}

	result := mapper.Map(0, 3, "TestMethod", "request", "response")
	if result == nil {
		t.Fatal("Map returned nil")
	}
	if result.Method != "TestMethod" {
		t.Errorf("Expected method 'TestMethod', got '%s'", result.Method)
	}
}

func TestDefaultResponseMerger(t *testing.T) {
	merger := &channel.DefaultResponseMerger{}

	result := merger.Merge("response", "subResponse")
	if result != channel.Merged {
		t.Errorf("Expected Merged result, got %v", result)
	}
}

func TestSelectiveChannelInit(t *testing.T) {
	sc := channel.NewSelectiveChannel()

	err := sc.Init("round_robin", nil)
	if err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	if !sc.Initialized() {
		t.Error("Channel should be initialized")
	}
}

func TestSelectiveChannelAddRemove(t *testing.T) {
	sc := channel.NewSelectiveChannel()
	sc.Init("round_robin", nil)

	mock := &MockChannel{}
	handle, err := sc.AddChannel(mock)
	if err != nil {
		t.Fatalf("AddChannel failed: %v", err)
	}

	if sc.ChannelCount() != 1 {
		t.Errorf("Expected 1 channel, got %d", sc.ChannelCount())
	}

	sc.RemoveAndDestroyChannel(handle)

	if sc.ChannelCount() != 0 {
		t.Errorf("Expected 0 channels after remove, got %d", sc.ChannelCount())
	}
}

func TestPartitionParser(t *testing.T) {
	parser := &channel.DefaultPartitionParser{}

	// Valid partition tag
	partition, err := parser.ParseFromTag("1/3")
	if err != nil {
		t.Fatalf("ParseFromTag failed: %v", err)
	}

	if partition.Index != 1 {
		t.Errorf("Expected index 1, got %d", partition.Index)
	}

	if partition.NumPartitionKinds != 3 {
		t.Errorf("Expected 3 partition kinds, got %d", partition.NumPartitionKinds)
	}

	// Invalid partition tag
	_, err = parser.ParseFromTag("invalid")
	if err == nil {
		t.Error("Expected error for invalid tag")
	}
}

func TestPartitionChannelCreate(t *testing.T) {
	pc := channel.NewPartitionChannel()
	if pc == nil {
		t.Fatal("NewPartitionChannel returned nil")
	}
}

func TestDynamicPartitionChannelCreate(t *testing.T) {
	dpc := channel.NewDynamicPartitionChannel()
	if dpc == nil {
		t.Fatal("NewDynamicPartitionChannel returned nil")
	}
}
