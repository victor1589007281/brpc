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

	"go-brpc/brpc/dump"
)

func TestSampledRequest(t *testing.T) {
	req := dump.NewSampledRequest()
	req.MetaServiceName = "TestService"
	req.MetaMethodName = "Echo"
	req.MetaLogID = 12345
	req.Request = []byte("hello")
	req.Response = []byte("world")
	req.RequestTime = time.Now()
	req.ResponseTime = time.Now().Add(10 * time.Millisecond)

	// Test serialization
	data, err := req.Serialize()
	if err != nil {
		t.Fatalf("Failed to serialize: %v", err)
	}

	// Test deserialization
	req2 := dump.NewSampledRequest()
	err = req2.Deserialize(data)
	if err != nil {
		t.Fatalf("Failed to deserialize: %v", err)
	}

	if req2.MetaServiceName != "TestService" {
		t.Errorf("Expected TestService, got %s", req2.MetaServiceName)
	}

	if req2.MetaMethodName != "Echo" {
		t.Errorf("Expected Echo, got %s", req2.MetaMethodName)
	}

	if req2.MetaLogID != 12345 {
		t.Errorf("Expected 12345, got %d", req2.MetaLogID)
	}
}

func TestSampleIterator(t *testing.T) {
	requests := []*dump.SampledRequest{
		{MetaServiceName: "Service1", MetaMethodName: "Method1"},
		{MetaServiceName: "Service2", MetaMethodName: "Method2"},
		{MetaServiceName: "Service3", MetaMethodName: "Method3"},
	}

	iter := dump.NewSliceSampleIterator(requests)

	count := 0
	for iter.HasNext() {
		req := iter.Next()
		if req == nil {
			t.Error("Got nil request")
		}
		count++
	}

	if count != 3 {
		t.Errorf("Expected 3 requests, got %d", count)
	}
}

func TestSampleIteratorEmpty(t *testing.T) {
	iter := dump.NewSliceSampleIterator(nil)

	if iter.HasNext() {
		t.Error("Empty iterator should not have next")
	}

	req := iter.Next()
	if req != nil {
		t.Error("Empty iterator should return nil")
	}
}

func TestFileSampleIterator(t *testing.T) {
	// Create test file
	iter := dump.NewFileSampleIterator("/tmp/nonexistent_dump_file.bin")

	// Should handle non-existent file gracefully
	if iter.HasNext() {
		t.Error("Non-existent file should not have elements")
	}
}

func TestSampledRequestLatency(t *testing.T) {
	req := dump.NewSampledRequest()
	req.RequestTime = time.Now()
	req.ResponseTime = req.RequestTime.Add(50 * time.Millisecond)

	latency := req.Latency()
	if latency < 49*time.Millisecond || latency > 51*time.Millisecond {
		t.Errorf("Expected ~50ms latency, got %v", latency)
	}
}

func TestSampledRequestClone(t *testing.T) {
	req := dump.NewSampledRequest()
	req.MetaServiceName = "Original"
	req.Request = []byte("original data")

	clone := req.Clone()

	// Modify original
	req.MetaServiceName = "Modified"
	req.Request[0] = 'X'

	// Clone should be unaffected
	if clone.MetaServiceName != "Original" {
		t.Error("Clone should be independent")
	}
}

func TestRequestSampler(t *testing.T) {
	sampler := dump.NewRequestSampler(0.5) // 50% sampling rate

	sampled := 0
	total := 1000

	for i := 0; i < total; i++ {
		if sampler.ShouldSample() {
			sampled++
		}
	}

	// Should be roughly 50%
	ratio := float64(sampled) / float64(total)
	if ratio < 0.4 || ratio > 0.6 {
		t.Errorf("Expected ~50%% sampling, got %.2f%%", ratio*100)
	}
}

func TestRequestSamplerAlways(t *testing.T) {
	sampler := dump.NewRequestSampler(1.0) // 100% sampling

	for i := 0; i < 100; i++ {
		if !sampler.ShouldSample() {
			t.Error("100% sampler should always sample")
		}
	}
}

func TestRequestSamplerNever(t *testing.T) {
	sampler := dump.NewRequestSampler(0.0) // 0% sampling

	for i := 0; i < 100; i++ {
		if sampler.ShouldSample() {
			t.Error("0% sampler should never sample")
		}
	}
}
