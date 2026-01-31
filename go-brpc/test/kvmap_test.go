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

	"go-brpc/brpc/kvmap"
)

func TestKVMapBasicOperations(t *testing.T) {
	kv := kvmap.NewKVMap()

	// Test Set and Get
	kv.Set("key1", "value1")
	kv.Set("key2", "value2")

	val, ok := kv.Get("key1")
	if !ok || val != "value1" {
		t.Errorf("Expected value1, got %s, ok=%v", val, ok)
	}

	val, ok = kv.Get("key2")
	if !ok || val != "value2" {
		t.Errorf("Expected value2, got %s, ok=%v", val, ok)
	}

	// Test non-existent key
	val, ok = kv.Get("nonexistent")
	if ok {
		t.Error("Should not find non-existent key")
	}
}

func TestKVMapDelete(t *testing.T) {
	kv := kvmap.NewKVMap()

	kv.Set("key", "value")
	kv.Delete("key")

	_, ok := kv.Get("key")
	if ok {
		t.Error("Should not find deleted key")
	}
}

func TestKVMapClear(t *testing.T) {
	kv := kvmap.NewKVMap()

	kv.Set("key1", "value1")
	kv.Set("key2", "value2")
	kv.Clear()

	if kv.Len() != 0 {
		t.Errorf("Expected 0 items after clear, got %d", kv.Len())
	}
}

func TestKVMapLen(t *testing.T) {
	kv := kvmap.NewKVMap()

	if kv.Len() != 0 {
		t.Errorf("Expected 0, got %d", kv.Len())
	}

	kv.Set("key1", "value1")
	if kv.Len() != 1 {
		t.Errorf("Expected 1, got %d", kv.Len())
	}

	kv.Set("key2", "value2")
	if kv.Len() != 2 {
		t.Errorf("Expected 2, got %d", kv.Len())
	}

	kv.Delete("key1")
	if kv.Len() != 1 {
		t.Errorf("Expected 1 after delete, got %d", kv.Len())
	}
}

func TestKVMapKeys(t *testing.T) {
	kv := kvmap.NewKVMap()

	kv.Set("a", "1")
	kv.Set("b", "2")
	kv.Set("c", "3")

	keys := kv.Keys()
	if len(keys) != 3 {
		t.Errorf("Expected 3 keys, got %d", len(keys))
	}

	keyMap := make(map[string]bool)
	for _, k := range keys {
		keyMap[k] = true
	}

	for _, expected := range []string{"a", "b", "c"} {
		if !keyMap[expected] {
			t.Errorf("Expected key %s not found", expected)
		}
	}
}

func TestKVMapValues(t *testing.T) {
	kv := kvmap.NewKVMap()

	kv.Set("a", "1")
	kv.Set("b", "2")
	kv.Set("c", "3")

	values := kv.Values()
	if len(values) != 3 {
		t.Errorf("Expected 3 values, got %d", len(values))
	}

	valMap := make(map[string]bool)
	for _, v := range values {
		valMap[v] = true
	}

	for _, expected := range []string{"1", "2", "3"} {
		if !valMap[expected] {
			t.Errorf("Expected value %s not found", expected)
		}
	}
}

func TestKVMapHas(t *testing.T) {
	kv := kvmap.NewKVMap()

	kv.Set("exists", "value")

	if !kv.Has("exists") {
		t.Error("Should have 'exists' key")
	}

	if kv.Has("notexists") {
		t.Error("Should not have 'notexists' key")
	}
}

func TestKVMapIterate(t *testing.T) {
	kv := kvmap.NewKVMap()

	kv.Set("a", "1")
	kv.Set("b", "2")
	kv.Set("c", "3")

	count := 0
	kv.Iterate(func(key, value string) bool {
		count++
		return true
	})

	if count != 3 {
		t.Errorf("Expected 3 iterations, got %d", count)
	}
}

func TestKVMapIterateEarlyStop(t *testing.T) {
	kv := kvmap.NewKVMap()

	kv.Set("a", "1")
	kv.Set("b", "2")
	kv.Set("c", "3")

	count := 0
	kv.Iterate(func(key, value string) bool {
		count++
		return count < 2 // Stop after 2
	})

	if count != 2 {
		t.Errorf("Expected 2 iterations (early stop), got %d", count)
	}
}

func TestKVMapOverwrite(t *testing.T) {
	kv := kvmap.NewKVMap()

	kv.Set("key", "original")
	kv.Set("key", "updated")

	val, _ := kv.Get("key")
	if val != "updated" {
		t.Errorf("Expected updated, got %s", val)
	}

	if kv.Len() != 1 {
		t.Errorf("Expected 1 item (overwrite), got %d", kv.Len())
	}
}

func TestKVMapCopy(t *testing.T) {
	kv := kvmap.NewKVMap()
	kv.Set("a", "1")
	kv.Set("b", "2")

	copy := kv.Copy()

	// Modify original
	kv.Set("a", "modified")
	kv.Set("c", "3")

	// Copy should be unaffected
	val, _ := copy.Get("a")
	if val != "1" {
		t.Errorf("Copy should be independent, got %s", val)
	}

	if copy.Has("c") {
		t.Error("Copy should not have new key 'c'")
	}
}

func TestKVMapSwap(t *testing.T) {
	kv1 := kvmap.NewKVMap()
	kv1.Set("a", "1")

	kv2 := kvmap.NewKVMap()
	kv2.Set("b", "2")

	kv1.Swap(kv2)

	if !kv1.Has("b") || kv1.Has("a") {
		t.Error("kv1 should now have kv2's contents")
	}

	if !kv2.Has("a") || kv2.Has("b") {
		t.Error("kv2 should now have kv1's contents")
	}
}
