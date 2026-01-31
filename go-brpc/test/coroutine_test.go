package test

import (
	"context"
	"errors"
	"go-brpc/brpc/coroutine"
	"testing"
	"time"
)

func TestAwaitableComplete(t *testing.T) {
	a := coroutine.NewAwaitable[int]()

	go func() {
		time.Sleep(10 * time.Millisecond)
		a.Complete(42)
	}()

	result, err := a.Await()
	if err != nil {
		t.Fatalf("Await failed: %v", err)
	}
	if result != 42 {
		t.Errorf("Expected 42, got %d", result)
	}
}

func TestAwaitableCompleteWithError(t *testing.T) {
	a := coroutine.NewAwaitable[int]()
	expectedErr := errors.New("test error")

	go func() {
		time.Sleep(10 * time.Millisecond)
		a.CompleteWithError(expectedErr)
	}()

	_, err := a.Await()
	if err != expectedErr {
		t.Errorf("Expected error %v, got %v", expectedErr, err)
	}
}

func TestAwaitableIsReady(t *testing.T) {
	a := coroutine.NewAwaitable[string]()

	if a.IsReady() {
		t.Error("Should not be ready initially")
	}

	a.Complete("done")

	if !a.IsReady() {
		t.Error("Should be ready after completion")
	}
}

func TestAwaitableWithTimeout(t *testing.T) {
	a := coroutine.NewAwaitable[int]()

	// Should timeout
	_, err := a.AwaitWithTimeout(10 * time.Millisecond)
	if err != coroutine.ErrTimeout {
		t.Errorf("Expected timeout error, got %v", err)
	}

	// Complete and try again
	a.Complete(100)
	result, err := a.AwaitWithTimeout(10 * time.Millisecond)
	if err != nil {
		t.Fatalf("Should not error after completion: %v", err)
	}
	if result != 100 {
		t.Errorf("Expected 100, got %d", result)
	}
}

func TestAwaitableWithContext(t *testing.T) {
	a := coroutine.NewAwaitable[int]()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	_, err := a.AwaitWithContext(ctx)
	if err != context.DeadlineExceeded {
		t.Errorf("Expected deadline exceeded, got %v", err)
	}
}

func TestAwaitableOnComplete(t *testing.T) {
	a := coroutine.NewAwaitable[int]()
	called := make(chan int, 1)

	a.OnComplete(func(result int, err error) {
		called <- result
	})

	a.Complete(55)

	select {
	case v := <-called:
		if v != 55 {
			t.Errorf("Expected 55, got %d", v)
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("OnComplete callback not called")
	}
}

func TestAwaitableDone(t *testing.T) {
	done := coroutine.NewAwaitableDone()

	go func() {
		time.Sleep(10 * time.Millisecond)
		done.Run()
	}()

	err := done.Await()
	if err != nil {
		t.Fatalf("Await failed: %v", err)
	}
}

func TestAwaitableDoneWithError(t *testing.T) {
	done := coroutine.NewAwaitableDone()
	expectedErr := errors.New("RPC failed")

	go func() {
		time.Sleep(10 * time.Millisecond)
		done.RunWithError(expectedErr)
	}()

	err := done.Await()
	if err != expectedErr {
		t.Errorf("Expected error %v, got %v", expectedErr, err)
	}
}

func TestCoroutineBasic(t *testing.T) {
	result := 0
	c := coroutine.NewCoroutine(func(ctx context.Context) error {
		result = 42
		return nil
	})

	err := c.Join()
	if err != nil {
		t.Fatalf("Join failed: %v", err)
	}
	if result != 42 {
		t.Errorf("Expected result 42, got %d", result)
	}
}

func TestCoroutineWithError(t *testing.T) {
	expectedErr := errors.New("coroutine error")
	c := coroutine.NewCoroutine(func(ctx context.Context) error {
		return expectedErr
	})

	err := c.Join()
	if err != expectedErr {
		t.Errorf("Expected error %v, got %v", expectedErr, err)
	}
}

func TestCoroutineIsDone(t *testing.T) {
	c := coroutine.NewCoroutine(func(ctx context.Context) error {
		time.Sleep(50 * time.Millisecond)
		return nil
	})

	if c.IsDone() {
		t.Error("Should not be done immediately")
	}

	c.Join()

	if !c.IsDone() {
		t.Error("Should be done after join")
	}
}

func TestCoroutineCancel(t *testing.T) {
	cancelled := false
	c := coroutine.NewCoroutine(func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			cancelled = true
			return ctx.Err()
		case <-time.After(time.Second):
			return nil
		}
	})

	c.Cancel()
	c.Join()

	if !cancelled {
		t.Error("Coroutine should have been cancelled")
	}
}

func TestSleep(t *testing.T) {
	ctx := context.Background()
	start := time.Now()

	err := coroutine.Sleep(ctx, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("Sleep failed: %v", err)
	}

	elapsed := time.Since(start)
	if elapsed < 40*time.Millisecond {
		t.Errorf("Sleep too short: %v", elapsed)
	}
}

func TestSleepWithCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	err := coroutine.Sleep(ctx, time.Second)
	elapsed := time.Since(start)

	if err != context.Canceled {
		t.Errorf("Expected context.Canceled, got %v", err)
	}
	if elapsed > 100*time.Millisecond {
		t.Errorf("Sleep should have been cancelled quickly: %v", elapsed)
	}
}

func TestPromise(t *testing.T) {
	p := coroutine.NewPromise[int](func(resolve func(int), reject func(error)) {
		time.Sleep(10 * time.Millisecond)
		resolve(100)
	})

	result, err := p.Await()
	if err != nil {
		t.Fatalf("Await failed: %v", err)
	}
	if result != 100 {
		t.Errorf("Expected 100, got %d", result)
	}
}

func TestPromiseThen(t *testing.T) {
	thenCalled := false
	p := coroutine.NewPromise[int](func(resolve func(int), reject func(error)) {
		resolve(10)
	})

	p2 := p.Then(func(v int) error {
		thenCalled = true
		if v != 10 {
			t.Errorf("Expected 10 in then, got %d", v)
		}
		return nil
	})

	p2.Await()

	if !thenCalled {
		t.Error("Then should have been called")
	}
}

func TestWaitAll(t *testing.T) {
	a1 := coroutine.NewAwaitable[int]()
	a2 := coroutine.NewAwaitable[int]()
	a3 := coroutine.NewAwaitable[int]()

	go func() {
		a1.Complete(1)
		a2.Complete(2)
		a3.Complete(3)
	}()

	results, err := coroutine.WaitAll(a1, a2, a3)
	if err != nil {
		t.Fatalf("WaitAll failed: %v", err)
	}

	expected := []int{1, 2, 3}
	for i, v := range results {
		if v != expected[i] {
			t.Errorf("Result[%d]: expected %d, got %d", i, expected[i], v)
		}
	}
}

func TestWaitAny(t *testing.T) {
	a1 := coroutine.NewAwaitable[string]()
	a2 := coroutine.NewAwaitable[string]()

	go func() {
		time.Sleep(10 * time.Millisecond)
		a1.Complete("first")
	}()

	go func() {
		time.Sleep(50 * time.Millisecond)
		a2.Complete("second")
	}()

	result, idx, err := coroutine.WaitAny(a1, a2)
	if err != nil {
		t.Fatalf("WaitAny failed: %v", err)
	}
	if result != "first" || idx != 0 {
		t.Errorf("Expected 'first' at index 0, got '%s' at %d", result, idx)
	}
}
