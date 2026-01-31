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

package channel

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/brpc/go-brpc/brpc/controller"
	"github.com/apache/brpc/go-brpc/brpc/errno"
	"github.com/apache/brpc/go-brpc/brpc/loadbalancer"
	"github.com/apache/brpc/go-brpc/brpc/naming"
	"github.com/apache/brpc/go-brpc/brpc/options"
)

// ChannelHandle is a handle for identifying sub channels
type ChannelHandle uint64

// SelectiveChannel splits traffic to sub channels with load balancing
type SelectiveChannel struct {
	mu          sync.RWMutex
	options     options.ChannelOptions
	lb          loadbalancer.LoadBalancer
	subChannels map[ChannelHandle]ChannelBase
	nextHandle  uint64
	initialized bool
}

// NewSelectiveChannel creates a new SelectiveChannel
func NewSelectiveChannel() *SelectiveChannel {
	return &SelectiveChannel{
		subChannels: make(map[ChannelHandle]ChannelBase),
	}
}

// Init initializes the SelectiveChannel
func (sc *SelectiveChannel) Init(loadBalancerName string, opts *options.ChannelOptions) error {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	if opts != nil {
		sc.options = *opts
	} else {
		sc.options = *options.DefaultChannelOptions()
	}

	lb, err := loadbalancer.Create(loadBalancerName, "")
	if err != nil {
		return err
	}
	sc.lb = lb
	sc.initialized = true

	return nil
}

// Initialized returns whether the channel is initialized
func (sc *SelectiveChannel) Initialized() bool {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	return sc.initialized
}

// AddChannel adds a sub channel and returns its handle
func (sc *SelectiveChannel) AddChannel(subChannel ChannelBase) (ChannelHandle, error) {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	if !sc.initialized {
		return 0, errno.New(errno.EINVAL, "SelectiveChannel not initialized")
	}

	handle := ChannelHandle(atomic.AddUint64(&sc.nextHandle, 1))
	sc.subChannels[handle] = subChannel

	// Add to load balancer
	server := naming.ServerNode{
		Address: string(handle), // Use handle as address for internal tracking
		Weight:  100,
	}
	sc.lb.AddServer(server)

	return handle, nil
}

// RemoveAndDestroyChannel removes and destroys the sub channel
func (sc *SelectiveChannel) RemoveAndDestroyChannel(handle ChannelHandle) {
	sc.mu.Lock()
	defer sc.mu.Unlock()

	if subChannel, exists := sc.subChannels[handle]; exists {
		// Remove from load balancer
		server := naming.ServerNode{
			Address: string(handle),
		}
		sc.lb.RemoveServer(server)

		// Close the channel if it supports it
		if closer, ok := subChannel.(interface{ Close() error }); ok {
			closer.Close()
		}

		delete(sc.subChannels, handle)
	}
}

// CallMethod sends request by a sub channel with load balancing
func (sc *SelectiveChannel) CallMethod(ctx context.Context, cntl *controller.Controller, method string, request, response interface{}) error {
	sc.mu.RLock()
	if !sc.initialized {
		sc.mu.RUnlock()
		return errno.New(errno.EINVAL, "SelectiveChannel not initialized")
	}

	if len(sc.subChannels) == 0 {
		sc.mu.RUnlock()
		return errno.New(errno.ENOSERVER, "no sub channels available")
	}

	// Get timeout
	timeoutMs := sc.options.TimeoutMs
	if cntl.TimeoutMs() > 0 {
		timeoutMs = int32(cntl.TimeoutMs())
	}

	ctx, cancel := context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
	defer cancel()

	// Collect available channels
	handles := make([]ChannelHandle, 0, len(sc.subChannels))
	for h := range sc.subChannels {
		handles = append(handles, h)
	}
	sc.mu.RUnlock()

	// Retry logic
	maxRetry := int(sc.options.MaxRetry)
	if cntl.MaxRetry() > 0 {
		maxRetry = cntl.MaxRetry()
	}

	var lastErr error
	triedHandles := make(map[ChannelHandle]bool)

	for retry := 0; retry <= maxRetry; retry++ {
		// Select a channel that hasn't been tried
		var selectedHandle ChannelHandle
		found := false

		for _, h := range handles {
			if !triedHandles[h] {
				selectedHandle = h
				found = true
				break
			}
		}

		if !found {
			// All channels tried, use load balancer to select
			if len(handles) > 0 {
				selectedHandle = handles[retry%len(handles)]
			} else {
				break
			}
		}

		triedHandles[selectedHandle] = true

		sc.mu.RLock()
		subChannel, exists := sc.subChannels[selectedHandle]
		sc.mu.RUnlock()

		if !exists {
			continue
		}

		// Create sub controller
		subCntl := controller.NewController()
		subCntl.SetTimeoutMs(int64(timeoutMs))

		// Call the sub channel
		var err error
		if caller, ok := subChannel.(interface {
			CallMethod(ctx context.Context, cntl *controller.Controller, method string, request, response interface{}) error
		}); ok {
			err = caller.CallMethod(ctx, subCntl, method, request, response)
		} else {
			err = errno.New(errno.ENOMETHOD, "channel does not support CallMethod")
		}

		if err == nil {
			return nil
		}

		lastErr = err

		// Check if context is done
		select {
		case <-ctx.Done():
			cntl.SetFailed(ctx.Err())
			return ctx.Err()
		default:
		}

		// Check if error is retryable
		if brpcErr, ok := err.(*errno.Error); ok {
			if !errno.IsRetryable(brpcErr.Code) {
				break
			}
		}
	}

	if lastErr != nil {
		cntl.SetFailed(lastErr)
		return lastErr
	}

	err := errno.New(errno.EFAILEDSOCKET, "all sub channels failed")
	cntl.SetFailed(err)
	return err
}

// CheckHealth checks the health of all sub channels
func (sc *SelectiveChannel) CheckHealth() error {
	sc.mu.RLock()
	defer sc.mu.RUnlock()

	for _, subChannel := range sc.subChannels {
		if checker, ok := subChannel.(interface{ CheckHealth() error }); ok {
			if err := checker.CheckHealth(); err != nil {
				return err
			}
		}
	}
	return nil
}

// ChannelCount returns the number of sub channels
func (sc *SelectiveChannel) ChannelCount() int {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	return len(sc.subChannels)
}
