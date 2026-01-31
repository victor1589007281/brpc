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
	"go-brpc/brpc/pool"
)

type testObject struct {
	value int
}

type testObjectFactory struct {
	counter int
}

func (f *testObjectFactory) CreateData() interface{} {
	f.counter++
	return &testObject{value: f.counter}
}

func (f *testObjectFactory) DestroyData(data interface{}) {
	// No-op
}

func TestSimpleDataPoolBasic(t *testing.T) {
	fact := &testObjectFactory{}
	p := pool.NewSimpleDataPool(fact)

	// Borrow creates new object
	obj := p.Borrow().(*testObject)
	if obj == nil {
		t.Fatal("Borrow should return object")
	}

	if obj.value != 1 {
		t.Errorf("Expected value 1, got %d", obj.value)
	}

	// Return to pool
	p.Return(obj)

	if p.Size() != 1 {
		t.Errorf("Expected pool size 1, got %d", p.Size())
	}

	// Borrow again should return same object
	obj2 := p.Borrow().(*testObject)
	if obj2 != obj {
		t.Error("Should return pooled object")
	}

	if p.Size() != 0 {
		t.Error("Pool should be empty after borrow")
	}
}

func TestSimpleDataPoolReserve(t *testing.T) {
	fact := &testObjectFactory{}
	p := pool.NewSimpleDataPool(fact)

	p.Reserve(5)

	if p.Size() != 5 {
		t.Errorf("Expected 5 pre-allocated objects, got %d", p.Size())
	}

	stat := p.Stat()
	if stat.NCreated != 5 {
		t.Errorf("Expected 5 created, got %d", stat.NCreated)
	}
}

func TestSimpleDataPoolReset(t *testing.T) {
	fact := &testObjectFactory{}
	p := pool.NewSimpleDataPool(fact)

	p.Borrow()
	p.Borrow()

	newFact := &testObjectFactory{}
	p.Reset(newFact)

	if p.Size() != 0 {
		t.Error("Pool should be empty after reset")
	}

	obj := p.Borrow().(*testObject)
	if obj.value != 1 {
		t.Error("Should use new factory after reset")
	}
}

func TestSimpleDataPoolStat(t *testing.T) {
	fact := &testObjectFactory{}
	p := pool.NewSimpleDataPool(fact)

	obj1 := p.Borrow()
	obj2 := p.Borrow()
	p.Return(obj1)

	stat := p.Stat()

	if stat.NCreated != 2 {
		t.Errorf("Expected 2 created, got %d", stat.NCreated)
	}

	if stat.NFree != 1 {
		t.Errorf("Expected 1 free, got %d", stat.NFree)
	}

	p.Return(obj2)
	stat = p.Stat()

	if stat.NFree != 2 {
		t.Errorf("Expected 2 free, got %d", stat.NFree)
	}
}

func TestSimpleDataPoolClear(t *testing.T) {
	fact := &testObjectFactory{}
	p := pool.NewSimpleDataPool(fact)

	p.Reserve(3)
	p.Clear()

	if p.Size() != 0 {
		t.Errorf("Expected size 0 after clear, got %d", p.Size())
	}
}

func TestTypedDataPool(t *testing.T) {
	p := pool.NewTypedDataPool(
		func() *testObject { return &testObject{value: 42} },
		func(obj *testObject) { obj.value = 0 },
	)

	obj := p.Get()
	if obj.value != 42 {
		t.Errorf("Expected value 42, got %d", obj.value)
	}

	p.Put(obj)

	obj2 := p.Get()
	if obj2.value != 0 {
		t.Errorf("Expected reset value 0, got %d", obj2.value)
	}
}

func TestBufferPool(t *testing.T) {
	p := pool.NewBufferPool(1024)

	buf := p.Get()
	if len(buf) != 1024 {
		t.Errorf("Expected buffer size 1024, got %d", len(buf))
	}

	// Modify buffer
	buf[0] = 'A'
	buf[1] = 'B'

	p.Put(buf)

	buf2 := p.Get()
	if cap(buf2) < 1024 {
		t.Errorf("Expected buffer capacity >= 1024, got %d", cap(buf2))
	}
}

func TestObjectPool(t *testing.T) {
	p := pool.NewObjectPool(func() *testObject {
		return &testObject{value: 100}
	})

	obj := p.Get()
	if obj.value != 100 {
		t.Errorf("Expected value 100, got %d", obj.value)
	}

	obj.value = 200
	p.Put(obj)

	// Note: sync.Pool doesn't guarantee returning same object
	obj2 := p.Get()
	if obj2 == nil {
		t.Error("Should get object from pool")
	}
}

func TestPooledDataFactoryFromFactoryPackage(t *testing.T) {
	base := &testObjectFactory{}
	pooled := factory.NewPooledDataFactory(base, 5)

	obj := pooled.CreateData().(*testObject)
	if obj == nil {
		t.Fatal("Should create object")
	}

	pooled.DestroyData(obj)

	if pooled.Size() != 1 {
		t.Errorf("Expected pool size 1, got %d", pooled.Size())
	}

	obj2 := pooled.CreateData().(*testObject)
	if obj2 != obj {
		t.Error("Should reuse pooled object")
	}
}
