// Package coroutine provides experimental coroutine support similar to brpc's C++20 coroutines.
// Note: Go has native goroutine support, so this package provides utilities
// to make async RPC patterns easier to work with.
package coroutine

import (
	"context"
	"sync"
	"time"
)

// Awaitable represents an async operation that can be awaited.
type Awaitable[T any] struct {
	mu       sync.Mutex
	done     bool
	result   T
	err      error
	doneChan chan struct{}
	awaiting []func(T, error)
}

// NewAwaitable creates a new Awaitable.
func NewAwaitable[T any]() *Awaitable[T] {
	return &Awaitable[T]{
		doneChan: make(chan struct{}),
	}
}

// Complete completes the awaitable with a result.
func (a *Awaitable[T]) Complete(result T) {
	a.mu.Lock()
	if a.done {
		a.mu.Unlock()
		return
	}
	a.done = true
	a.result = result
	close(a.doneChan)
	awaiting := a.awaiting
	a.awaiting = nil
	a.mu.Unlock()

	for _, fn := range awaiting {
		fn(result, nil)
	}
}

// CompleteWithError completes the awaitable with an error.
func (a *Awaitable[T]) CompleteWithError(err error) {
	a.mu.Lock()
	if a.done {
		a.mu.Unlock()
		return
	}
	a.done = true
	a.err = err
	close(a.doneChan)
	awaiting := a.awaiting
	a.awaiting = nil
	a.mu.Unlock()

	var zero T
	for _, fn := range awaiting {
		fn(zero, err)
	}
}

// IsReady returns true if the awaitable is complete.
func (a *Awaitable[T]) IsReady() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.done
}

// Await blocks until the awaitable is complete and returns the result.
func (a *Awaitable[T]) Await() (T, error) {
	<-a.doneChan
	return a.result, a.err
}

// AwaitWithTimeout awaits with a timeout.
func (a *Awaitable[T]) AwaitWithTimeout(timeout time.Duration) (T, error) {
	select {
	case <-a.doneChan:
		return a.result, a.err
	case <-time.After(timeout):
		var zero T
		return zero, ErrTimeout
	}
}

// AwaitWithContext awaits with a context.
func (a *Awaitable[T]) AwaitWithContext(ctx context.Context) (T, error) {
	select {
	case <-a.doneChan:
		return a.result, a.err
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	}
}

// OnComplete registers a callback to be called when complete.
func (a *Awaitable[T]) OnComplete(fn func(T, error)) {
	a.mu.Lock()
	if a.done {
		result := a.result
		err := a.err
		a.mu.Unlock()
		fn(result, err)
		return
	}
	a.awaiting = append(a.awaiting, fn)
	a.mu.Unlock()
}

// AwaitableDone is a Closure-like callback for RPC that can be awaited.
type AwaitableDone struct {
	awaitable *Awaitable[struct{}]
}

// NewAwaitableDone creates a new AwaitableDone.
func NewAwaitableDone() *AwaitableDone {
	return &AwaitableDone{
		awaitable: NewAwaitable[struct{}](),
	}
}

// Run is called when the RPC completes.
func (d *AwaitableDone) Run() {
	d.awaitable.Complete(struct{}{})
}

// RunWithError is called when the RPC fails.
func (d *AwaitableDone) RunWithError(err error) {
	d.awaitable.CompleteWithError(err)
}

// Await blocks until the RPC completes.
func (d *AwaitableDone) Await() error {
	_, err := d.awaitable.Await()
	return err
}

// AwaitWithTimeout awaits with a timeout.
func (d *AwaitableDone) AwaitWithTimeout(timeout time.Duration) error {
	_, err := d.awaitable.AwaitWithTimeout(timeout)
	return err
}

// AwaitWithContext awaits with a context.
func (d *AwaitableDone) AwaitWithContext(ctx context.Context) error {
	_, err := d.awaitable.AwaitWithContext(ctx)
	return err
}

// Coroutine manages a coroutine-like execution.
type Coroutine struct {
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

// NewCoroutine creates a new Coroutine.
func NewCoroutine(fn func(context.Context) error) *Coroutine {
	ctx, cancel := context.WithCancel(context.Background())
	c := &Coroutine{
		ctx:    ctx,
		cancel: cancel,
		done:   make(chan struct{}),
	}

	go func() {
		defer close(c.done)
		c.err = fn(ctx)
	}()

	return c
}

// NewDetachedCoroutine creates a detached coroutine that doesn't need to be joined.
func NewDetachedCoroutine(fn func(context.Context) error) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		defer cancel()
		fn(ctx)
	}()
}

// Join waits for the coroutine to complete.
func (c *Coroutine) Join() error {
	<-c.done
	return c.err
}

// JoinWithTimeout waits for the coroutine with a timeout.
func (c *Coroutine) JoinWithTimeout(timeout time.Duration) error {
	select {
	case <-c.done:
		return c.err
	case <-time.After(timeout):
		return ErrTimeout
	}
}

// Cancel cancels the coroutine.
func (c *Coroutine) Cancel() {
	c.cancel()
}

// IsDone returns true if the coroutine has completed.
func (c *Coroutine) IsDone() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// Sleep sleeps for the specified duration, but respects context cancellation.
func Sleep(ctx context.Context, duration time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(duration):
		return nil
	}
}

// Yield yields execution briefly (equivalent to time.Sleep(0) but clearer in intent).
func Yield() {
	time.Sleep(0)
}

// Promise is similar to a JavaScript Promise.
type Promise[T any] struct {
	awaitable *Awaitable[T]
}

// NewPromise creates a new Promise with an executor function.
func NewPromise[T any](executor func(resolve func(T), reject func(error))) *Promise[T] {
	p := &Promise[T]{
		awaitable: NewAwaitable[T](),
	}

	go executor(
		func(result T) {
			p.awaitable.Complete(result)
		},
		func(err error) {
			p.awaitable.CompleteWithError(err)
		},
	)

	return p
}

// Then chains a callback to be called when the promise resolves.
func (p *Promise[T]) Then(fn func(T) error) *Promise[T] {
	result := NewAwaitable[T]()
	
	p.awaitable.OnComplete(func(value T, err error) {
		if err != nil {
			result.CompleteWithError(err)
			return
		}
		if err := fn(value); err != nil {
			result.CompleteWithError(err)
		} else {
			result.Complete(value)
		}
	})

	return &Promise[T]{awaitable: result}
}

// Catch handles errors from the promise.
func (p *Promise[T]) Catch(fn func(error) error) *Promise[T] {
	result := NewAwaitable[T]()
	
	p.awaitable.OnComplete(func(value T, err error) {
		if err != nil {
			if newErr := fn(err); newErr != nil {
				result.CompleteWithError(newErr)
			} else {
				result.Complete(value)
			}
		} else {
			result.Complete(value)
		}
	})

	return &Promise[T]{awaitable: result}
}

// Await blocks until the promise is resolved.
func (p *Promise[T]) Await() (T, error) {
	return p.awaitable.Await()
}

// WaitAll waits for all awaitables to complete.
func WaitAll[T any](awaitables ...*Awaitable[T]) ([]T, error) {
	results := make([]T, len(awaitables))
	var firstErr error
	var mu sync.Mutex
	var wg sync.WaitGroup

	wg.Add(len(awaitables))
	for i, a := range awaitables {
		go func(idx int, aw *Awaitable[T]) {
			defer wg.Done()
			result, err := aw.Await()
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
			}
			results[idx] = result
		}(i, a)
	}

	wg.Wait()
	return results, firstErr
}

// WaitAny waits for any awaitable to complete.
func WaitAny[T any](awaitables ...*Awaitable[T]) (T, int, error) {
	resultChan := make(chan struct {
		result T
		idx    int
		err    error
	}, len(awaitables))

	for i, a := range awaitables {
		go func(idx int, aw *Awaitable[T]) {
			result, err := aw.Await()
			select {
			case resultChan <- struct {
				result T
				idx    int
				err    error
			}{result, idx, err}:
			default:
			}
		}(i, a)
	}

	first := <-resultChan
	return first.result, first.idx, first.err
}

// Errors
type CoroutineError string

func (e CoroutineError) Error() string { return string(e) }

const (
	ErrTimeout   CoroutineError = "operation timed out"
	ErrCancelled CoroutineError = "operation cancelled"
)
