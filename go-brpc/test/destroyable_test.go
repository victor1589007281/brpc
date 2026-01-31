package test

import (
	"go-brpc/brpc/destroyable"
	"testing"
)

type mockDestroyable struct {
	destroyed bool
}

func (m *mockDestroyable) Destroy() {
	m.destroyed = true
}

func TestDestroyingPtr(t *testing.T) {
	mock := &mockDestroyable{}
	ptr := destroyable.NewDestroyingPtr(mock)

	if ptr.Get() != mock {
		t.Error("Get should return the object")
	}

	ptr.Close()
	if !mock.destroyed {
		t.Error("Close should destroy the object")
	}
}

func TestDestroyingPtrReset(t *testing.T) {
	mock1 := &mockDestroyable{}
	mock2 := &mockDestroyable{}

	ptr := destroyable.NewDestroyingPtr(mock1)
	ptr.Reset(mock2)

	if !mock1.destroyed {
		t.Error("Reset should destroy the old object")
	}
	if mock2.destroyed {
		t.Error("New object should not be destroyed")
	}
	if ptr.Get() != mock2 {
		t.Error("Get should return the new object")
	}
}

func TestDestroyingPtrRelease(t *testing.T) {
	mock := &mockDestroyable{}
	ptr := destroyable.NewDestroyingPtr(mock)

	released := ptr.Release()
	if released != mock {
		t.Error("Release should return the object")
	}
	if mock.destroyed {
		t.Error("Released object should not be destroyed")
	}
	if ptr.Get() != nil {
		t.Error("Ptr should be nil after release")
	}
}

func TestDestroyableFunc(t *testing.T) {
	called := false
	df := destroyable.DestroyableFunc(func() {
		called = true
	})

	df.Destroy()
	if !called {
		t.Error("DestroyableFunc should call the function")
	}
}

func TestDestroyableGroup(t *testing.T) {
	destroyed := make([]int, 0)
	group := &destroyable.DestroyableGroup{}

	for i := 0; i < 3; i++ {
		idx := i
		group.Add(destroyable.DestroyableFunc(func() {
			destroyed = append(destroyed, idx)
		}))
	}

	group.DestroyAll()

	if len(destroyed) != 3 {
		t.Errorf("Expected 3 destroyed, got %d", len(destroyed))
	}

	// Check reverse order
	for i, v := range destroyed {
		expected := 2 - i
		if v != expected {
			t.Errorf("Expected %d at position %d, got %d", expected, i, v)
		}
	}
}

func TestOnDestroy(t *testing.T) {
	called := false
	od := destroyable.NewOnDestroy(func() {
		called = true
	})

	od.Run()
	if !called {
		t.Error("OnDestroy should run the function")
	}

	// Running again should be idempotent
	called = false
	od.Run()
	if called {
		t.Error("OnDestroy should not run twice")
	}
}

func TestOnDestroyCancel(t *testing.T) {
	called := false
	od := destroyable.NewOnDestroy(func() {
		called = true
	})

	od.Cancel()
	od.Run()

	if called {
		t.Error("Cancelled OnDestroy should not run")
	}
}
