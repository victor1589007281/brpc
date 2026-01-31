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

	"go-brpc/brpc/factory"
)

type TestData struct {
	ID    int
	Value string
}

type TestDataFactory struct {
	counter int
}

func (f *TestDataFactory) CreateData() interface{} {
	f.counter++
	return &TestData{
		ID:    f.counter,
		Value: "test",
	}
}

func (f *TestDataFactory) DestroyData(data interface{}) {
	// Cleanup if needed
}

func TestDataFactoryBasic(t *testing.T) {
	df := &TestDataFactory{}

	data := df.CreateData()
	if data == nil {
		t.Fatal("CreateData should return data")
	}

	td, ok := data.(*TestData)
	if !ok {
		t.Fatal("Should return TestData pointer")
	}

	if td.ID != 1 {
		t.Errorf("Expected ID 1, got %d", td.ID)
	}

	// Create another
	data2 := df.CreateData()
	td2 := data2.(*TestData)

	if td2.ID != 2 {
		t.Errorf("Expected ID 2, got %d", td2.ID)
	}
}

func TestPooledDataFactory(t *testing.T) {
	base := &TestDataFactory{}
	pooled := factory.NewPooledDataFactory(base, 5)

	// Get from pool (will create new since pool is empty)
	data := pooled.CreateData()
	if data == nil {
		t.Fatal("Should return data")
	}

	// Return to pool
	pooled.DestroyData(data)

	// Get from pool again (should reuse)
	data2 := pooled.CreateData()
	if data2 == nil {
		t.Fatal("Should return data from pool")
	}
}

func TestPooledDataFactoryMaxSize(t *testing.T) {
	base := &TestDataFactory{}
	pooled := factory.NewPooledDataFactory(base, 2)

	// Create and return 5 items
	items := make([]interface{}, 5)
	for i := 0; i < 5; i++ {
		items[i] = pooled.CreateData()
	}

	for _, item := range items {
		pooled.DestroyData(item)
	}

	// Pool should be capped at max size
	if pooled.Size() > 2 {
		t.Errorf("Pool size should be <= 2, got %d", pooled.Size())
	}
}

func TestSingletonDataFactory(t *testing.T) {
	base := &TestDataFactory{}
	singleton := factory.NewSingletonDataFactory(base)

	data1 := singleton.CreateData()
	data2 := singleton.CreateData()

	if data1 != data2 {
		t.Error("Singleton should return same instance")
	}
}

func TestFuncDataFactory(t *testing.T) {
	counter := 0
	fdf := factory.NewFuncDataFactory(
		func() interface{} {
			counter++
			return counter
		},
		func(data interface{}) {
			// Cleanup
		},
	)

	data1 := fdf.CreateData()
	if data1.(int) != 1 {
		t.Errorf("Expected 1, got %d", data1.(int))
	}

	data2 := fdf.CreateData()
	if data2.(int) != 2 {
		t.Errorf("Expected 2, got %d", data2.(int))
	}
}

func TestNilDataFactory(t *testing.T) {
	ndf := factory.NilDataFactory{}

	data := ndf.CreateData()
	if data != nil {
		t.Error("NilDataFactory should return nil")
	}

	// Should not panic
	ndf.DestroyData(nil)
}

func TestDataFactoryWithInit(t *testing.T) {
	initCalled := false
	base := &TestDataFactory{}

	withInit := factory.NewDataFactoryWithInit(base, func(data interface{}) {
		initCalled = true
		td := data.(*TestData)
		td.Value = "initialized"
	})

	data := withInit.CreateData()
	if !initCalled {
		t.Error("Init function should be called")
	}

	td := data.(*TestData)
	if td.Value != "initialized" {
		t.Errorf("Expected 'initialized', got '%s'", td.Value)
	}
}
