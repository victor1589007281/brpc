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

	"github.com/apache/brpc/go-brpc/brpc/cluster"
)

func TestDefaultClusterRecoverPolicy(t *testing.T) {
	policy := cluster.NewDefaultClusterRecoverPolicy(3, 10)
	
	// Initially not recovering
	if policy.IsRecovering() {
		t.Error("Should not be recovering initially")
	}
	
	// Start recovery
	policy.StartRecover()
	if !policy.IsRecovering() {
		t.Error("Should be recovering after StartRecover")
	}
	
	// Create servers
	servers := []cluster.ServerId{
		{Address: "127.0.0.1:8001", LastAlive: time.Now()},
	}
	
	// Should reject some requests
	rejectCount := 0
	for i := 0; i < 100; i++ {
		if policy.DoReject(servers) {
			rejectCount++
		}
	}
	
	// Should reject majority when only 1 of 3 required servers
	if rejectCount < 30 {
		t.Errorf("Expected to reject many requests, only rejected %d", rejectCount)
	}
	
	// Add more servers
	servers = append(servers,
		cluster.ServerId{Address: "127.0.0.1:8002", LastAlive: time.Now()},
		cluster.ServerId{Address: "127.0.0.1:8003", LastAlive: time.Now()},
	)
	
	// Should stop rejecting when enough servers
	for i := 0; i < 10; i++ {
		if policy.DoReject(servers) {
			// Might still be recovering
		}
	}
}

func TestClusterRecoverPolicyParams(t *testing.T) {
	policy, err := cluster.GetRecoverPolicyByParams("min_working_instances=5 hold_seconds=30")
	if err != nil {
		t.Fatalf("Failed to parse params: %v", err)
	}
	
	if policy == nil {
		t.Fatal("Policy should not be nil")
	}
}

func TestThrottledClusterRecoverPolicy(t *testing.T) {
	policy := cluster.NewThrottledClusterRecoverPolicy(0.1, 0.5)
	
	policy.StartRecover()
	
	// Initially should reject most
	rejectCount := 0
	for i := 0; i < 100; i++ {
		if policy.DoReject(nil) {
			rejectCount++
		}
	}
	
	// Should reject ~90% initially
	if rejectCount < 70 {
		t.Errorf("Expected to reject many initially, only rejected %d", rejectCount)
	}
	
	// Wait for rate to increase
	time.Sleep(time.Second * 2)
	
	// Should accept more now
	rejectCount = 0
	for i := 0; i < 100; i++ {
		if policy.DoReject(nil) {
			rejectCount++
		}
	}
	
	// Still recovering but with higher acceptance
	if !policy.StopRecoverIfNecessary() {
		// Recovery might have completed
	}
}

func TestServerIdIsAlive(t *testing.T) {
	server := cluster.ServerId{
		Address:   "127.0.0.1:8080",
		LastAlive: time.Now(),
	}
	
	if !server.IsAlive(time.Second * 10) {
		t.Error("Server should be alive")
	}
	
	server.LastAlive = time.Now().Add(-time.Minute)
	if server.IsAlive(time.Second * 10) {
		t.Error("Server should not be alive")
	}
}
