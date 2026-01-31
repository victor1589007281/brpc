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

	"go-brpc/brpc/excluded"
)

func TestExcludedServersBasic(t *testing.T) {
	es := excluded.NewExcludedServers()

	// Initially empty
	if es.Size() != 0 {
		t.Errorf("Expected 0, got %d", es.Size())
	}

	// Add servers
	es.Add(1)
	es.Add(2)
	es.Add(3)

	if es.Size() != 3 {
		t.Errorf("Expected 3, got %d", es.Size())
	}

	// Check exclusion
	if !es.IsExcluded(1) {
		t.Error("Server 1 should be excluded")
	}

	if es.IsExcluded(4) {
		t.Error("Server 4 should not be excluded")
	}
}

func TestExcludedServersDuplicateAdd(t *testing.T) {
	es := excluded.NewExcludedServers()

	es.Add(1)
	es.Add(1)
	es.Add(1)

	if es.Size() != 1 {
		t.Errorf("Expected 1 (no duplicates), got %d", es.Size())
	}
}

func TestExcludedServersRemove(t *testing.T) {
	es := excluded.NewExcludedServers()

	es.Add(1)
	es.Add(2)

	es.Remove(1)

	if es.IsExcluded(1) {
		t.Error("Server 1 should no longer be excluded")
	}

	if !es.IsExcluded(2) {
		t.Error("Server 2 should still be excluded")
	}

	if es.Size() != 1 {
		t.Errorf("Expected 1, got %d", es.Size())
	}
}

func TestExcludedServersClear(t *testing.T) {
	es := excluded.NewExcludedServers()

	es.Add(1)
	es.Add(2)
	es.Add(3)

	es.Clear()

	if es.Size() != 0 {
		t.Errorf("Expected 0 after clear, got %d", es.Size())
	}

	if es.IsExcluded(1) {
		t.Error("No servers should be excluded after clear")
	}
}

func TestExcludedServersGetAll(t *testing.T) {
	es := excluded.NewExcludedServers()

	es.Add(10)
	es.Add(20)
	es.Add(30)

	all := es.GetAll()

	if len(all) != 3 {
		t.Errorf("Expected 3, got %d", len(all))
	}

	idMap := make(map[int64]bool)
	for _, id := range all {
		idMap[id] = true
	}

	for _, expected := range []int64{10, 20, 30} {
		if !idMap[expected] {
			t.Errorf("Expected %d to be in list", expected)
		}
	}
}

func TestExcludedServersCopy(t *testing.T) {
	es := excluded.NewExcludedServers()

	es.Add(1)
	es.Add(2)

	copy := es.Copy()

	// Modify original
	es.Add(3)
	es.Remove(1)

	// Copy should be unaffected
	if !copy.IsExcluded(1) {
		t.Error("Copy should still have server 1")
	}

	if copy.IsExcluded(3) {
		t.Error("Copy should not have server 3")
	}

	if copy.Size() != 2 {
		t.Errorf("Copy should have 2 servers, got %d", copy.Size())
	}
}

func TestExcludedServersAddAll(t *testing.T) {
	es := excluded.NewExcludedServers()
	es.Add(1)

	other := excluded.NewExcludedServers()
	other.Add(2)
	other.Add(3)

	es.AddAll(other)

	if es.Size() != 3 {
		t.Errorf("Expected 3 after AddAll, got %d", es.Size())
	}

	for _, id := range []int64{1, 2, 3} {
		if !es.IsExcluded(id) {
			t.Errorf("Expected %d to be excluded", id)
		}
	}
}

func TestExcludedServersEmpty(t *testing.T) {
	es := excluded.NewExcludedServers()

	if !es.Empty() {
		t.Error("Should be empty initially")
	}

	es.Add(1)

	if es.Empty() {
		t.Error("Should not be empty after add")
	}

	es.Remove(1)

	if !es.Empty() {
		t.Error("Should be empty after removing all")
	}
}

func TestExcludedServersFromList(t *testing.T) {
	es := excluded.NewExcludedServersFromList([]int64{100, 200, 300})

	if es.Size() != 3 {
		t.Errorf("Expected 3, got %d", es.Size())
	}

	for _, id := range []int64{100, 200, 300} {
		if !es.IsExcluded(id) {
			t.Errorf("Expected %d to be excluded", id)
		}
	}
}
