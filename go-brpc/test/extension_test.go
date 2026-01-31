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

	"go-brpc/brpc/extension"
)

type MockLoadBalancer struct {
	name string
}

func (m *MockLoadBalancer) GetName() string {
	return m.name
}

func TestExtensionRegisterAndFind(t *testing.T) {
	ext := extension.NewExtension[*MockLoadBalancer]("test_lb")

	lb1 := &MockLoadBalancer{name: "round_robin"}
	lb2 := &MockLoadBalancer{name: "random"}

	// Register extensions
	err := ext.Register("round_robin", lb1)
	if err != nil {
		t.Fatalf("Failed to register round_robin: %v", err)
	}

	err = ext.Register("random", lb2)
	if err != nil {
		t.Fatalf("Failed to register random: %v", err)
	}

	// Find extensions
	found := ext.Find("round_robin")
	if found == nil {
		t.Fatal("Failed to find round_robin")
	}
	if found.GetName() != "round_robin" {
		t.Errorf("Expected round_robin, got %s", found.GetName())
	}

	found = ext.Find("random")
	if found == nil {
		t.Fatal("Failed to find random")
	}
	if found.GetName() != "random" {
		t.Errorf("Expected random, got %s", found.GetName())
	}

	// Find non-existent
	notFound := ext.Find("non_existent")
	if notFound != nil {
		t.Error("Should not find non_existent extension")
	}
}

func TestExtensionDuplicateRegister(t *testing.T) {
	ext := extension.NewExtension[*MockLoadBalancer]("test_dup")

	lb := &MockLoadBalancer{name: "test"}
	err := ext.Register("test", lb)
	if err != nil {
		t.Fatalf("Failed first register: %v", err)
	}

	// Attempt duplicate registration
	err = ext.Register("test", lb)
	if err == nil {
		t.Error("Should fail on duplicate registration")
	}
}

func TestExtensionList(t *testing.T) {
	ext := extension.NewExtension[*MockLoadBalancer]("test_list")

	ext.Register("a", &MockLoadBalancer{name: "a"})
	ext.Register("b", &MockLoadBalancer{name: "b"})
	ext.Register("c", &MockLoadBalancer{name: "c"})

	names := ext.List()
	if len(names) != 3 {
		t.Errorf("Expected 3 extensions, got %d", len(names))
	}

	nameMap := make(map[string]bool)
	for _, name := range names {
		nameMap[name] = true
	}

	for _, expected := range []string{"a", "b", "c"} {
		if !nameMap[expected] {
			t.Errorf("Expected to find %s in list", expected)
		}
	}
}

func TestExtensionUnregister(t *testing.T) {
	ext := extension.NewExtension[*MockLoadBalancer]("test_unreg")

	lb := &MockLoadBalancer{name: "test"}
	ext.Register("test", lb)

	// Unregister
	ext.Unregister("test")

	// Should not find after unregister
	found := ext.Find("test")
	if found != nil {
		t.Error("Should not find after unregister")
	}

	// Can re-register after unregister
	err := ext.Register("test", lb)
	if err != nil {
		t.Errorf("Should be able to re-register after unregister: %v", err)
	}
}

func TestExtensionFindOrNull(t *testing.T) {
	ext := extension.NewExtension[*MockLoadBalancer]("test_null")

	lb := &MockLoadBalancer{name: "test"}
	ext.Register("test", lb)

	found := ext.FindOrNull("test")
	if found == nil {
		t.Error("Should find registered extension")
	}

	notFound := ext.FindOrNull("non_existent")
	if notFound != nil {
		t.Error("Should return nil for non-existent")
	}
}
