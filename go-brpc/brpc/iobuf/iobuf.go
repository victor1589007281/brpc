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

// Package iobuf provides high-performance zero-copy buffer implementation
package iobuf

import (
	"bytes"
	"io"
	"sync"
)

// Block represents a memory block in IOBuf
type Block struct {
	data   []byte
	offset int // Start offset in data
	length int // Used length
}

// BlockPool manages memory blocks for IOBuf
type BlockPool struct {
	mu        sync.Mutex
	blockSize int
	free      chan []byte
}

// DefaultBlockSize is the default block size (8KB)
const DefaultBlockSize = 8192

// Global block pool
var globalPool = NewBlockPool(DefaultBlockSize, 1024)

// NewBlockPool creates a new block pool
func NewBlockPool(blockSize, poolSize int) *BlockPool {
	bp := &BlockPool{
		blockSize: blockSize,
		free:      make(chan []byte, poolSize),
	}

	// Pre-allocate blocks
	for i := 0; i < poolSize/4; i++ {
		bp.free <- make([]byte, blockSize)
	}

	return bp
}

// Get gets a block from the pool
func (bp *BlockPool) Get() []byte {
	select {
	case block := <-bp.free:
		return block
	default:
		return make([]byte, bp.blockSize)
	}
}

// Put returns a block to the pool
func (bp *BlockPool) Put(block []byte) {
	if cap(block) < bp.blockSize {
		return
	}

	select {
	case bp.free <- block[:bp.blockSize]:
	default:
		// Pool full, discard
	}
}

// IOBuf is a high-performance, zero-copy buffer
type IOBuf struct {
	blocks    []Block
	totalLen  int
	readIndex int // Current read position (block index)
	readOff   int // Current read offset within block
}

// New creates a new empty IOBuf
func New() *IOBuf {
	return &IOBuf{
		blocks: make([]Block, 0, 4),
	}
}

// NewFromBytes creates an IOBuf from existing bytes
func NewFromBytes(data []byte) *IOBuf {
	buf := New()
	buf.Append(data)
	return buf
}

// Append appends data to the IOBuf
func (b *IOBuf) Append(data []byte) {
	if len(data) == 0 {
		return
	}

	// Try to append to the last block if there's space
	if len(b.blocks) > 0 {
		last := &b.blocks[len(b.blocks)-1]
		remaining := cap(last.data) - (last.offset + last.length)
		if remaining > 0 {
			toCopy := min(remaining, len(data))
			copy(last.data[last.offset+last.length:], data[:toCopy])
			last.length += toCopy
			b.totalLen += toCopy
			data = data[toCopy:]
		}
	}

	// Allocate new blocks for remaining data
	for len(data) > 0 {
		block := globalPool.Get()
		toCopy := min(len(block), len(data))
		copy(block, data[:toCopy])
		b.blocks = append(b.blocks, Block{
			data:   block,
			offset: 0,
			length: toCopy,
		})
		b.totalLen += toCopy
		data = data[toCopy:]
	}
}

// AppendIOBuf appends another IOBuf (zero-copy)
func (b *IOBuf) AppendIOBuf(other *IOBuf) {
	if other.Len() == 0 {
		return
	}

	// Share blocks (shallow copy)
	for _, block := range other.blocks {
		b.blocks = append(b.blocks, block)
		b.totalLen += block.length
	}
}

// Len returns the total length of data
func (b *IOBuf) Len() int {
	return b.totalLen - b.readProgress()
}

func (b *IOBuf) readProgress() int {
	progress := 0
	for i := 0; i < b.readIndex && i < len(b.blocks); i++ {
		progress += b.blocks[i].length
	}
	if b.readIndex < len(b.blocks) {
		progress += b.readOff
	}
	return progress
}

// Empty returns whether the buffer is empty
func (b *IOBuf) Empty() bool {
	return b.Len() == 0
}

// Read implements io.Reader
func (b *IOBuf) Read(p []byte) (int, error) {
	if b.Len() == 0 {
		return 0, io.EOF
	}

	n := 0
	for n < len(p) && b.readIndex < len(b.blocks) {
		block := &b.blocks[b.readIndex]
		available := block.length - b.readOff
		if available <= 0 {
			b.readIndex++
			b.readOff = 0
			continue
		}

		toCopy := min(available, len(p)-n)
		copy(p[n:], block.data[block.offset+b.readOff:block.offset+b.readOff+toCopy])
		n += toCopy
		b.readOff += toCopy

		if b.readOff >= block.length {
			b.readIndex++
			b.readOff = 0
		}
	}

	return n, nil
}

// Write implements io.Writer
func (b *IOBuf) Write(p []byte) (int, error) {
	b.Append(p)
	return len(p), nil
}

// WriteTo implements io.WriterTo
func (b *IOBuf) WriteTo(w io.Writer) (int64, error) {
	var total int64
	for i := b.readIndex; i < len(b.blocks); i++ {
		block := &b.blocks[i]
		start := block.offset
		if i == b.readIndex {
			start += b.readOff
		}
		n, err := w.Write(block.data[start : block.offset+block.length])
		total += int64(n)
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// ReadFrom implements io.ReaderFrom
func (b *IOBuf) ReadFrom(r io.Reader) (int64, error) {
	var total int64
	for {
		block := globalPool.Get()
		n, err := r.Read(block)
		if n > 0 {
			b.blocks = append(b.blocks, Block{
				data:   block,
				offset: 0,
				length: n,
			})
			b.totalLen += n
			total += int64(n)
		} else {
			globalPool.Put(block)
		}
		if err != nil {
			if err == io.EOF {
				return total, nil
			}
			return total, err
		}
	}
}

// Bytes returns all data as a single byte slice (requires copy)
func (b *IOBuf) Bytes() []byte {
	if b.Len() == 0 {
		return nil
	}

	result := make([]byte, b.Len())
	offset := 0
	for i := b.readIndex; i < len(b.blocks); i++ {
		block := &b.blocks[i]
		start := block.offset
		if i == b.readIndex {
			start += b.readOff
		}
		n := copy(result[offset:], block.data[start:block.offset+block.length])
		offset += n
	}
	return result
}

// String returns the buffer content as a string
func (b *IOBuf) String() string {
	return string(b.Bytes())
}

// Cut removes and returns the first n bytes
func (b *IOBuf) Cut(n int) []byte {
	if n <= 0 || b.Len() == 0 {
		return nil
	}

	if n > b.Len() {
		n = b.Len()
	}

	result := make([]byte, n)
	b.Read(result)
	return result
}

// Pop removes and returns the first n bytes without allocation if possible
func (b *IOBuf) Pop(n int) *IOBuf {
	if n <= 0 || b.Len() == 0 {
		return New()
	}

	if n > b.Len() {
		n = b.Len()
	}

	result := New()
	remaining := n

	for remaining > 0 && b.readIndex < len(b.blocks) {
		block := &b.blocks[b.readIndex]
		available := block.length - b.readOff

		if available <= remaining {
			// Take the whole remaining part of this block
			newBlock := Block{
				data:   block.data,
				offset: block.offset + b.readOff,
				length: available,
			}
			result.blocks = append(result.blocks, newBlock)
			result.totalLen += available
			remaining -= available
			b.readIndex++
			b.readOff = 0
		} else {
			// Take partial block
			newBlock := Block{
				data:   block.data,
				offset: block.offset + b.readOff,
				length: remaining,
			}
			result.blocks = append(result.blocks, newBlock)
			result.totalLen += remaining
			b.readOff += remaining
			remaining = 0
		}
	}

	return result
}

// Reset clears the buffer
func (b *IOBuf) Reset() {
	// Return blocks to pool
	for _, block := range b.blocks {
		if block.offset == 0 && cap(block.data) >= DefaultBlockSize {
			globalPool.Put(block.data)
		}
	}
	b.blocks = b.blocks[:0]
	b.totalLen = 0
	b.readIndex = 0
	b.readOff = 0
}

// Clear is an alias for Reset
func (b *IOBuf) Clear() {
	b.Reset()
}

// Compact removes consumed blocks
func (b *IOBuf) Compact() {
	if b.readIndex == 0 {
		return
	}

	// Return consumed blocks to pool
	for i := 0; i < b.readIndex; i++ {
		block := &b.blocks[i]
		if block.offset == 0 && cap(block.data) >= DefaultBlockSize {
			globalPool.Put(block.data)
		}
	}

	// Shift remaining blocks
	copy(b.blocks, b.blocks[b.readIndex:])
	b.blocks = b.blocks[:len(b.blocks)-b.readIndex]
	b.readIndex = 0
}

// Clone creates a deep copy of the IOBuf
func (b *IOBuf) Clone() *IOBuf {
	clone := New()
	clone.Append(b.Bytes())
	return clone
}

// Peek returns the first n bytes without consuming them
func (b *IOBuf) Peek(n int) []byte {
	if n <= 0 || b.Len() == 0 {
		return nil
	}

	if n > b.Len() {
		n = b.Len()
	}

	result := make([]byte, n)
	offset := 0
	readIndex := b.readIndex
	readOff := b.readOff

	for offset < n && readIndex < len(b.blocks) {
		block := &b.blocks[readIndex]
		available := block.length - readOff
		toCopy := min(available, n-offset)
		copy(result[offset:], block.data[block.offset+readOff:block.offset+readOff+toCopy])
		offset += toCopy
		readOff += toCopy
		if readOff >= block.length {
			readIndex++
			readOff = 0
		}
	}

	return result
}

// Skip skips n bytes
func (b *IOBuf) Skip(n int) int {
	if n <= 0 {
		return 0
	}

	skipped := 0
	for skipped < n && b.readIndex < len(b.blocks) {
		block := &b.blocks[b.readIndex]
		available := block.length - b.readOff
		toSkip := min(available, n-skipped)
		b.readOff += toSkip
		skipped += toSkip
		if b.readOff >= block.length {
			b.readIndex++
			b.readOff = 0
		}
	}
	return skipped
}

// CutUntil cuts until the delimiter is found (returns data before delimiter)
func (b *IOBuf) CutUntil(delim []byte) []byte {
	if len(delim) == 0 {
		return nil
	}

	// Build bytes for searching (may not be optimal for large buffers)
	data := b.Bytes()
	idx := bytes.Index(data, delim)
	if idx < 0 {
		return nil
	}

	result := make([]byte, idx)
	b.Read(result)
	b.Skip(len(delim)) // Skip the delimiter
	return result
}

// helper function
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// IOBufBuilder helps build IOBuf incrementally
type IOBufBuilder struct {
	buf *IOBuf
}

// NewBuilder creates a new IOBufBuilder
func NewBuilder() *IOBufBuilder {
	return &IOBufBuilder{
		buf: New(),
	}
}

// Append appends data
func (bb *IOBufBuilder) Append(data []byte) *IOBufBuilder {
	bb.buf.Append(data)
	return bb
}

// AppendString appends a string
func (bb *IOBufBuilder) AppendString(s string) *IOBufBuilder {
	bb.buf.Append([]byte(s))
	return bb
}

// AppendIOBuf appends another IOBuf
func (bb *IOBufBuilder) AppendIOBuf(other *IOBuf) *IOBufBuilder {
	bb.buf.AppendIOBuf(other)
	return bb
}

// Build returns the built IOBuf
func (bb *IOBufBuilder) Build() *IOBuf {
	result := bb.buf
	bb.buf = New()
	return result
}
