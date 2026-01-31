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

// Package dump provides RPC request sampling and dumping
package dump

import (
	"encoding/binary"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// RpcDumpEnabled controls whether RPC dumping is enabled
var RpcDumpEnabled = false

// RpcDumpMeta contains metadata about a sampled request
type RpcDumpMeta struct {
	ServiceName   string
	MethodName    string
	LogID         uint64
	TraceID       uint64
	SpanID        uint64
	ParentSpanID  uint64
	RequestSize   int32
	StartTimeUs   int64
	ProtocolType  int32
	CompressType  int32
}

// SampledRequest represents a sampled RPC request
type SampledRequest struct {
	Request []byte
	Meta    RpcDumpMeta
}

// SpeedLimiter controls the sampling rate
type SpeedLimiter struct {
	maxSamplesPerSecond int64
	currentSamples      int64
	lastResetTime       int64
	mu                  sync.Mutex
}

// NewSpeedLimiter creates a new speed limiter
func NewSpeedLimiter(maxSamplesPerSecond int64) *SpeedLimiter {
	return &SpeedLimiter{
		maxSamplesPerSecond: maxSamplesPerSecond,
		lastResetTime:       time.Now().Unix(),
	}
}

// IsCollectable returns true if a sample can be collected
func (l *SpeedLimiter) IsCollectable() bool {
	now := time.Now().Unix()
	
	l.mu.Lock()
	defer l.mu.Unlock()
	
	if now != l.lastResetTime {
		l.currentSamples = 0
		l.lastResetTime = now
	}
	
	if l.currentSamples >= l.maxSamplesPerSecond {
		return false
	}
	
	l.currentSamples++
	return true
}

var globalSpeedLimiter = NewSpeedLimiter(100) // Default 100 samples per second

// SetMaxSamplesPerSecond sets the maximum samples per second
func SetMaxSamplesPerSecond(max int64) {
	globalSpeedLimiter = NewSpeedLimiter(max)
}

// AskToBeSampled returns a SampledRequest if sampling should occur
func AskToBeSampled() *SampledRequest {
	if !RpcDumpEnabled || !globalSpeedLimiter.IsCollectable() {
		return nil
	}
	return &SampledRequest{}
}

// RpcDumper manages dumping of sampled requests
type RpcDumper struct {
	mu           sync.Mutex
	dir          string
	maxFileSize  int64
	currentFile  *os.File
	currentSize  int64
	fileIndex    int32
	queue        chan *SampledRequest
	stopChan     chan struct{}
	wg           sync.WaitGroup
}

// NewRpcDumper creates a new RpcDumper
func NewRpcDumper(dir string, maxFileSize int64) *RpcDumper {
	return &RpcDumper{
		dir:         dir,
		maxFileSize: maxFileSize,
		queue:       make(chan *SampledRequest, 1000),
		stopChan:    make(chan struct{}),
	}
}

// Start starts the dumper
func (d *RpcDumper) Start() error {
	if err := os.MkdirAll(d.dir, 0755); err != nil {
		return err
	}
	
	d.wg.Add(1)
	go d.run()
	return nil
}

// Stop stops the dumper
func (d *RpcDumper) Stop() {
	close(d.stopChan)
	d.wg.Wait()
	
	d.mu.Lock()
	if d.currentFile != nil {
		d.currentFile.Close()
		d.currentFile = nil
	}
	d.mu.Unlock()
}

// Submit submits a sampled request for dumping
func (d *RpcDumper) Submit(sample *SampledRequest) {
	select {
	case d.queue <- sample:
	default:
		// Queue full, drop sample
	}
}

func (d *RpcDumper) run() {
	defer d.wg.Done()
	
	for {
		select {
		case <-d.stopChan:
			// Drain remaining samples
			for {
				select {
				case sample := <-d.queue:
					d.dump(sample)
				default:
					return
				}
			}
		case sample := <-d.queue:
			d.dump(sample)
		}
	}
}

func (d *RpcDumper) dump(sample *SampledRequest) {
	d.mu.Lock()
	defer d.mu.Unlock()
	
	// Rotate file if needed
	if d.currentFile == nil || d.currentSize >= d.maxFileSize {
		if d.currentFile != nil {
			d.currentFile.Close()
		}
		
		idx := atomic.AddInt32(&d.fileIndex, 1)
		filename := filepath.Join(d.dir, 
			time.Now().Format("20060102_150405") + "_" + 
			string(rune('0'+idx%10)) + ".dump")
		
		var err error
		d.currentFile, err = os.Create(filename)
		if err != nil {
			return
		}
		d.currentSize = 0
	}
	
	// Write sample
	data := d.serialize(sample)
	n, err := d.currentFile.Write(data)
	if err != nil {
		return
	}
	d.currentSize += int64(n)
}

func (d *RpcDumper) serialize(sample *SampledRequest) []byte {
	// Simple format: [meta_size:4][meta_data][request_size:4][request_data]
	metaSize := 8 + 8 + 8 + 8 + 4 + 8 + 4 + 4 + // Fixed size fields
		len(sample.Meta.ServiceName) + len(sample.Meta.MethodName) + 8 // Strings + length prefixes
	
	buf := make([]byte, 4+metaSize+4+len(sample.Request))
	offset := 0
	
	// Meta size
	binary.LittleEndian.PutUint32(buf[offset:], uint32(metaSize))
	offset += 4
	
	// Service name
	binary.LittleEndian.PutUint32(buf[offset:], uint32(len(sample.Meta.ServiceName)))
	offset += 4
	copy(buf[offset:], sample.Meta.ServiceName)
	offset += len(sample.Meta.ServiceName)
	
	// Method name
	binary.LittleEndian.PutUint32(buf[offset:], uint32(len(sample.Meta.MethodName)))
	offset += 4
	copy(buf[offset:], sample.Meta.MethodName)
	offset += len(sample.Meta.MethodName)
	
	// Fixed fields
	binary.LittleEndian.PutUint64(buf[offset:], sample.Meta.LogID)
	offset += 8
	binary.LittleEndian.PutUint64(buf[offset:], sample.Meta.TraceID)
	offset += 8
	binary.LittleEndian.PutUint64(buf[offset:], sample.Meta.SpanID)
	offset += 8
	binary.LittleEndian.PutUint64(buf[offset:], sample.Meta.ParentSpanID)
	offset += 8
	binary.LittleEndian.PutUint32(buf[offset:], uint32(sample.Meta.RequestSize))
	offset += 4
	binary.LittleEndian.PutUint64(buf[offset:], uint64(sample.Meta.StartTimeUs))
	offset += 8
	binary.LittleEndian.PutUint32(buf[offset:], uint32(sample.Meta.ProtocolType))
	offset += 4
	binary.LittleEndian.PutUint32(buf[offset:], uint32(sample.Meta.CompressType))
	offset += 4
	
	// Request size and data
	binary.LittleEndian.PutUint32(buf[offset:], uint32(len(sample.Request)))
	offset += 4
	copy(buf[offset:], sample.Request)
	
	return buf
}

// SampleIterator reads samples from dumped files
type SampleIterator struct {
	dir         string
	files       []string
	currentFile *os.File
	currentIdx  int
}

// NewSampleIterator creates a new SampleIterator
func NewSampleIterator(dir string) (*SampleIterator, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	
	var files []string
	for _, entry := range entries {
		if !entry.IsDir() && filepath.Ext(entry.Name()) == ".dump" {
			files = append(files, filepath.Join(dir, entry.Name()))
		}
	}
	
	return &SampleIterator{
		dir:        dir,
		files:      files,
		currentIdx: -1,
	}, nil
}

// Next reads the next sample
func (it *SampleIterator) Next() *SampledRequest {
	for {
		if it.currentFile == nil {
			it.currentIdx++
			if it.currentIdx >= len(it.files) {
				return nil
			}
			
			var err error
			it.currentFile, err = os.Open(it.files[it.currentIdx])
			if err != nil {
				continue
			}
		}
		
		sample, err := it.readSample()
		if err != nil {
			it.currentFile.Close()
			it.currentFile = nil
			continue
		}
		
		return sample
	}
}

func (it *SampleIterator) readSample() (*SampledRequest, error) {
	// Read meta size
	var metaSize uint32
	if err := binary.Read(it.currentFile, binary.LittleEndian, &metaSize); err != nil {
		return nil, err
	}
	
	sample := &SampledRequest{}
	
	// Read service name
	var strLen uint32
	if err := binary.Read(it.currentFile, binary.LittleEndian, &strLen); err != nil {
		return nil, err
	}
	strBuf := make([]byte, strLen)
	if _, err := io.ReadFull(it.currentFile, strBuf); err != nil {
		return nil, err
	}
	sample.Meta.ServiceName = string(strBuf)
	
	// Read method name
	if err := binary.Read(it.currentFile, binary.LittleEndian, &strLen); err != nil {
		return nil, err
	}
	strBuf = make([]byte, strLen)
	if _, err := io.ReadFull(it.currentFile, strBuf); err != nil {
		return nil, err
	}
	sample.Meta.MethodName = string(strBuf)
	
	// Read fixed fields
	binary.Read(it.currentFile, binary.LittleEndian, &sample.Meta.LogID)
	binary.Read(it.currentFile, binary.LittleEndian, &sample.Meta.TraceID)
	binary.Read(it.currentFile, binary.LittleEndian, &sample.Meta.SpanID)
	binary.Read(it.currentFile, binary.LittleEndian, &sample.Meta.ParentSpanID)
	binary.Read(it.currentFile, binary.LittleEndian, &sample.Meta.RequestSize)
	binary.Read(it.currentFile, binary.LittleEndian, &sample.Meta.StartTimeUs)
	binary.Read(it.currentFile, binary.LittleEndian, &sample.Meta.ProtocolType)
	binary.Read(it.currentFile, binary.LittleEndian, &sample.Meta.CompressType)
	
	// Read request size and data
	var reqSize uint32
	if err := binary.Read(it.currentFile, binary.LittleEndian, &reqSize); err != nil {
		return nil, err
	}
	sample.Request = make([]byte, reqSize)
	if _, err := io.ReadFull(it.currentFile, sample.Request); err != nil {
		return nil, err
	}
	
	return sample, nil
}

// Close closes the iterator
func (it *SampleIterator) Close() {
	if it.currentFile != nil {
		it.currentFile.Close()
	}
}

// RandomSampler provides random sampling
type RandomSampler struct {
	sampleRate float64
	rng        *rand.Rand
	mu         sync.Mutex
}

// NewRandomSampler creates a new random sampler
func NewRandomSampler(sampleRate float64) *RandomSampler {
	return &RandomSampler{
		sampleRate: sampleRate,
		rng:        rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// ShouldSample returns true if the request should be sampled
func (s *RandomSampler) ShouldSample() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rng.Float64() < s.sampleRate
}
