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
)

// SubCallFlag defines flags for sub calls
type SubCallFlag int

const (
	// DeleteRequest indicates the request should be deleted after use
	DeleteRequest SubCallFlag = 1 << iota
	// DeleteResponse indicates the response should be deleted after use
	DeleteResponse
	// SkipSubChannel indicates this sub channel should be skipped
	SkipSubChannel
)

// SubCall represents a sub call to a sub channel
type SubCall struct {
	Method   string
	Request  interface{}
	Response interface{}
	Flags    SubCallFlag
}

// NewSubCall creates a new SubCall
func NewSubCall(method string, request, response interface{}, flags SubCallFlag) *SubCall {
	return &SubCall{
		Method:   method,
		Request:  request,
		Response: response,
		Flags:    flags,
	}
}

// Bad returns a bad SubCall that causes the parallel call to fail
func BadSubCall() *SubCall {
	return &SubCall{}
}

// Skip returns a SubCall that skips the channel
func SkipSubCall() *SubCall {
	return &SubCall{Flags: SkipSubChannel}
}

// IsBad checks if this is a bad sub call
func (sc *SubCall) IsBad() bool {
	return sc.Request == nil || sc.Response == nil
}

// IsSkip checks if this sub channel should be skipped
func (sc *SubCall) IsSkip() bool {
	return sc.Flags&SkipSubChannel != 0
}

// CallMapper maps calls to ParallelChannel to sub channels
type CallMapper interface {
	// Map maps the call to a sub call for the given channel index
	Map(channelIndex, channelCount int, method string, request, response interface{}) *SubCall
}

// DefaultCallMapper broadcasts request to all sub channels
type DefaultCallMapper struct{}

// Map implements CallMapper
func (m *DefaultCallMapper) Map(channelIndex, channelCount int, method string, request, response interface{}) *SubCall {
	return NewSubCall(method, request, response, 0)
}

// ResponseMergerResult defines the result of response merging
type ResponseMergerResult int

const (
	// Merged indicates the response was merged successfully
	Merged ResponseMergerResult = iota
	// MergeFail indicates the sub_response was not merged and counts as failure
	MergeFail
	// MergeFailAll makes the call to ParallelChannel fail
	MergeFailAll
)

// ResponseMerger merges sub_response into response
type ResponseMerger interface {
	// Merge merges sub_response into response
	Merge(response, subResponse interface{}) ResponseMergerResult
}

// DefaultResponseMerger uses simple assignment for merging
type DefaultResponseMerger struct{}

// Merge implements ResponseMerger
func (m *DefaultResponseMerger) Merge(response, subResponse interface{}) ResponseMergerResult {
	// Default implementation: no-op, assume responses are collected separately
	return Merged
}

// ChannelOwnership defines ownership of sub channels
type ChannelOwnership int

const (
	// OwnsChannel indicates ParallelChannel owns the sub channel
	OwnsChannel ChannelOwnership = iota
	// DoesNotOwnChannel indicates ParallelChannel does not own the sub channel
	DoesNotOwnChannel
)

// SubChan represents a sub channel with its mapper and merger
type SubChan struct {
	Channel   ChannelBase
	Ownership ChannelOwnership
	Mapper    CallMapper
	Merger    ResponseMerger
}

// ParallelChannelOptions defines options for ParallelChannel
type ParallelChannelOptions struct {
	// TimeoutMs is the max duration of RPC over this Channel
	// Default: 500ms
	TimeoutMs int32

	// FailLimit is the max number of failed sub RPC before the whole RPC fails
	// Default: number of sub channels (all must fail)
	FailLimit int

	// SuccessLimit is the min number of successful sub RPC for success
	// Default: number of sub channels (all must succeed)
	SuccessLimit int
}

// DefaultParallelChannelOptions returns default options
func DefaultParallelChannelOptions() *ParallelChannelOptions {
	return &ParallelChannelOptions{
		TimeoutMs:    500,
		FailLimit:    -1,
		SuccessLimit: -1,
	}
}

// ParallelChannel accesses all sub channels simultaneously
type ParallelChannel struct {
	options ParallelChannelOptions
	chans   []SubChan
	mu      sync.RWMutex
}

// NewParallelChannel creates a new ParallelChannel
func NewParallelChannel() *ParallelChannel {
	return &ParallelChannel{
		options: *DefaultParallelChannelOptions(),
		chans:   make([]SubChan, 0),
	}
}

// Init initializes the ParallelChannel with options
func (pc *ParallelChannel) Init(options *ParallelChannelOptions) error {
	if options != nil {
		pc.options = *options
	}
	return nil
}

// AddChannel adds a sub channel
func (pc *ParallelChannel) AddChannel(channel ChannelBase, ownership ChannelOwnership, mapper CallMapper, merger ResponseMerger) error {
	pc.mu.Lock()
	defer pc.mu.Unlock()

	if mapper == nil {
		mapper = &DefaultCallMapper{}
	}
	if merger == nil {
		merger = &DefaultResponseMerger{}
	}

	pc.chans = append(pc.chans, SubChan{
		Channel:   channel,
		Ownership: ownership,
		Mapper:    mapper,
		Merger:    merger,
	})
	return nil
}

// ChannelCount returns the number of sub channels
func (pc *ParallelChannel) ChannelCount() int {
	pc.mu.RLock()
	defer pc.mu.RUnlock()
	return len(pc.chans)
}

// Reset resets the ParallelChannel
func (pc *ParallelChannel) Reset() {
	pc.mu.Lock()
	defer pc.mu.Unlock()

	for _, sc := range pc.chans {
		if sc.Ownership == OwnsChannel {
			if closer, ok := sc.Channel.(interface{ Close() error }); ok {
				closer.Close()
			}
		}
	}
	pc.chans = make([]SubChan, 0)
}

// subCallResult holds the result of a sub call
type subCallResult struct {
	Index    int
	Response interface{}
	Error    error
}

// CallMethod calls the method on all sub channels in parallel
func (pc *ParallelChannel) CallMethod(ctx context.Context, cntl *controller.Controller, method string, request, response interface{}) error {
	pc.mu.RLock()
	channels := make([]SubChan, len(pc.chans))
	copy(channels, pc.chans)
	pc.mu.RUnlock()

	if len(channels) == 0 {
		return errno.New(errno.EINVAL, "no sub channels")
	}

	// Set timeout
	timeoutMs := pc.options.TimeoutMs
	if cntl.TimeoutMs() > 0 {
		timeoutMs = int32(cntl.TimeoutMs())
	}

	ctx, cancel := context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
	defer cancel()

	// Determine fail and success limits
	failLimit := pc.options.FailLimit
	if failLimit < 0 {
		failLimit = len(channels)
	}

	successLimit := pc.options.SuccessLimit
	if successLimit < 0 {
		successLimit = len(channels)
	}

	// Create result channel
	resultCh := make(chan subCallResult, len(channels))

	var wg sync.WaitGroup
	var failCount int32
	var successCount int32
	var stopped int32

	// Launch all sub calls in parallel
	for i, sc := range channels {
		subCall := sc.Mapper.Map(i, len(channels), method, request, response)
		if subCall == nil || subCall.IsBad() {
			atomic.AddInt32(&failCount, 1)
			continue
		}
		if subCall.IsSkip() {
			continue
		}

		wg.Add(1)
		go func(idx int, ch SubChan, sc *SubCall) {
			defer wg.Done()

			if atomic.LoadInt32(&stopped) == 1 {
				return
			}

			// Create sub controller
			subCntl := controller.NewController()
			subCntl.SetTimeoutMs(int64(timeoutMs))

			// Call the sub channel
			var err error
			if caller, ok := ch.Channel.(interface {
				CallMethod(ctx context.Context, cntl *controller.Controller, method string, request, response interface{}) error
			}); ok {
				err = caller.CallMethod(ctx, subCntl, sc.Method, sc.Request, sc.Response)
			} else {
				err = errno.New(errno.ENOMETHOD, "channel does not support CallMethod")
			}

			select {
			case <-ctx.Done():
				return
			default:
				resultCh <- subCallResult{
					Index:    idx,
					Response: sc.Response,
					Error:    err,
				}
			}
		}(i, sc, subCall)
	}

	// Collect results
	go func() {
		wg.Wait()
		close(resultCh)
	}()

	var lastErr error
	responses := make([]interface{}, len(channels))

	for result := range resultCh {
		if result.Error != nil {
			atomic.AddInt32(&failCount, 1)
			lastErr = result.Error

			if int(atomic.LoadInt32(&failCount)) >= failLimit {
				atomic.StoreInt32(&stopped, 1)
				cntl.SetFailed(result.Error)
				return result.Error
			}
		} else {
			responses[result.Index] = result.Response
			atomic.AddInt32(&successCount, 1)

			// Merge response
			if result.Index < len(channels) {
				mergeResult := channels[result.Index].Merger.Merge(response, result.Response)
				if mergeResult == MergeFailAll {
					atomic.StoreInt32(&stopped, 1)
					err := errno.New(errno.EINTERNAL, "response merge failed all")
					cntl.SetFailed(err)
					return err
				} else if mergeResult == MergeFail {
					atomic.AddInt32(&failCount, 1)
				}
			}

			if int(atomic.LoadInt32(&successCount)) >= successLimit {
				atomic.StoreInt32(&stopped, 1)
				return nil
			}
		}
	}

	if int(atomic.LoadInt32(&failCount)) >= failLimit {
		if lastErr != nil {
			cntl.SetFailed(lastErr)
			return lastErr
		}
		err := errno.New(errno.EFAILEDSOCKET, "too many sub calls failed")
		cntl.SetFailed(err)
		return err
	}

	return nil
}

// Weight returns the minimum weight of sub channels
func (pc *ParallelChannel) Weight() int {
	pc.mu.RLock()
	defer pc.mu.RUnlock()

	if len(pc.chans) == 0 {
		return 0
	}

	minWeight := int(^uint(0) >> 1) // Max int
	for _, sc := range pc.chans {
		if weighter, ok := sc.Channel.(interface{ Weight() int }); ok {
			w := weighter.Weight()
			if w < minWeight {
				minWeight = w
			}
		}
	}
	return minWeight
}

// CheckHealth checks the health of all sub channels
func (pc *ParallelChannel) CheckHealth() error {
	pc.mu.RLock()
	defer pc.mu.RUnlock()

	for _, sc := range pc.chans {
		if checker, ok := sc.Channel.(interface{ CheckHealth() error }); ok {
			if err := checker.CheckHealth(); err != nil {
				return err
			}
		}
	}
	return nil
}
