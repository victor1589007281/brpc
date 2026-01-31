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
	"bytes"
	"io"
	"testing"

	"github.com/apache/brpc/go-brpc/brpc/iobuf"
)

func TestIOBufNew(t *testing.T) {
	buf := iobuf.New()

	if buf.Len() != 0 {
		t.Errorf("Expected length 0, got %d", buf.Len())
	}

	if !buf.Empty() {
		t.Error("New buffer should be empty")
	}
}

func TestIOBufFromBytes(t *testing.T) {
	data := []byte("hello world")
	buf := iobuf.NewFromBytes(data)

	if buf.Len() != len(data) {
		t.Errorf("Expected length %d, got %d", len(data), buf.Len())
	}

	if buf.String() != "hello world" {
		t.Errorf("Expected 'hello world', got '%s'", buf.String())
	}
}

func TestIOBufAppend(t *testing.T) {
	buf := iobuf.New()

	buf.Append([]byte("hello"))
	if buf.Len() != 5 {
		t.Errorf("Expected length 5, got %d", buf.Len())
	}

	buf.Append([]byte(" world"))
	if buf.Len() != 11 {
		t.Errorf("Expected length 11, got %d", buf.Len())
	}

	if buf.String() != "hello world" {
		t.Errorf("Expected 'hello world', got '%s'", buf.String())
	}
}

func TestIOBufAppendIOBuf(t *testing.T) {
	buf1 := iobuf.NewFromBytes([]byte("hello"))
	buf2 := iobuf.NewFromBytes([]byte(" world"))

	buf1.AppendIOBuf(buf2)

	if buf1.String() != "hello world" {
		t.Errorf("Expected 'hello world', got '%s'", buf1.String())
	}
}

func TestIOBufRead(t *testing.T) {
	buf := iobuf.NewFromBytes([]byte("hello world"))

	data := make([]byte, 5)
	n, err := buf.Read(data)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}

	if n != 5 {
		t.Errorf("Expected to read 5 bytes, got %d", n)
	}

	if string(data) != "hello" {
		t.Errorf("Expected 'hello', got '%s'", string(data))
	}

	// Read remaining
	data = make([]byte, 6)
	n, err = buf.Read(data)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}

	if n != 6 {
		t.Errorf("Expected to read 6 bytes, got %d", n)
	}

	if string(data) != " world" {
		t.Errorf("Expected ' world', got '%s'", string(data))
	}

	// Read from empty buffer
	_, err = buf.Read(data)
	if err != io.EOF {
		t.Error("Expected EOF when reading from empty buffer")
	}
}

func TestIOBufWrite(t *testing.T) {
	buf := iobuf.New()

	n, err := buf.Write([]byte("hello"))
	if err != nil {
		t.Fatalf("Write failed: %v", err)
	}

	if n != 5 {
		t.Errorf("Expected to write 5 bytes, got %d", n)
	}

	if buf.String() != "hello" {
		t.Errorf("Expected 'hello', got '%s'", buf.String())
	}
}

func TestIOBufWriteTo(t *testing.T) {
	buf := iobuf.NewFromBytes([]byte("hello world"))

	var out bytes.Buffer
	n, err := buf.WriteTo(&out)
	if err != nil {
		t.Fatalf("WriteTo failed: %v", err)
	}

	if n != 11 {
		t.Errorf("Expected to write 11 bytes, got %d", n)
	}

	if out.String() != "hello world" {
		t.Errorf("Expected 'hello world', got '%s'", out.String())
	}
}

func TestIOBufReadFrom(t *testing.T) {
	buf := iobuf.New()

	reader := bytes.NewReader([]byte("hello world"))
	n, err := buf.ReadFrom(reader)
	if err != nil {
		t.Fatalf("ReadFrom failed: %v", err)
	}

	if n != 11 {
		t.Errorf("Expected to read 11 bytes, got %d", n)
	}

	if buf.String() != "hello world" {
		t.Errorf("Expected 'hello world', got '%s'", buf.String())
	}
}

func TestIOBufBytes(t *testing.T) {
	buf := iobuf.NewFromBytes([]byte("hello world"))

	data := buf.Bytes()
	if string(data) != "hello world" {
		t.Errorf("Expected 'hello world', got '%s'", string(data))
	}
}

func TestIOBufCut(t *testing.T) {
	buf := iobuf.NewFromBytes([]byte("hello world"))

	cut := buf.Cut(5)
	if string(cut) != "hello" {
		t.Errorf("Expected 'hello', got '%s'", string(cut))
	}

	if buf.Len() != 6 {
		t.Errorf("Expected remaining length 6, got %d", buf.Len())
	}
}

func TestIOBufPop(t *testing.T) {
	buf := iobuf.NewFromBytes([]byte("hello world"))

	popped := buf.Pop(5)
	if popped.String() != "hello" {
		t.Errorf("Expected 'hello', got '%s'", popped.String())
	}

	if buf.Len() != 6 {
		t.Errorf("Expected remaining length 6, got %d", buf.Len())
	}
}

func TestIOBufPeek(t *testing.T) {
	buf := iobuf.NewFromBytes([]byte("hello world"))

	peeked := buf.Peek(5)
	if string(peeked) != "hello" {
		t.Errorf("Expected 'hello', got '%s'", string(peeked))
	}

	// Buffer should not be consumed
	if buf.Len() != 11 {
		t.Errorf("Expected length 11 after peek, got %d", buf.Len())
	}
}

func TestIOBufSkip(t *testing.T) {
	buf := iobuf.NewFromBytes([]byte("hello world"))

	skipped := buf.Skip(6)
	if skipped != 6 {
		t.Errorf("Expected to skip 6 bytes, got %d", skipped)
	}

	if buf.Len() != 5 {
		t.Errorf("Expected remaining length 5, got %d", buf.Len())
	}

	if buf.String() != "world" {
		t.Errorf("Expected 'world', got '%s'", buf.String())
	}
}

func TestIOBufReset(t *testing.T) {
	buf := iobuf.NewFromBytes([]byte("hello world"))

	buf.Reset()

	if buf.Len() != 0 {
		t.Errorf("Expected length 0 after reset, got %d", buf.Len())
	}

	if !buf.Empty() {
		t.Error("Buffer should be empty after reset")
	}
}

func TestIOBufClear(t *testing.T) {
	buf := iobuf.NewFromBytes([]byte("hello world"))

	buf.Clear()

	if buf.Len() != 0 {
		t.Errorf("Expected length 0 after clear, got %d", buf.Len())
	}
}

func TestIOBufClone(t *testing.T) {
	buf := iobuf.NewFromBytes([]byte("hello world"))

	clone := buf.Clone()

	if clone.String() != "hello world" {
		t.Errorf("Expected 'hello world', got '%s'", clone.String())
	}

	// Modify original should not affect clone
	buf.Read(make([]byte, 5))
	if clone.Len() != 11 {
		t.Error("Clone should be independent of original")
	}
}

func TestIOBufCutUntil(t *testing.T) {
	buf := iobuf.NewFromBytes([]byte("hello\nworld"))

	line := buf.CutUntil([]byte("\n"))
	if string(line) != "hello" {
		t.Errorf("Expected 'hello', got '%s'", string(line))
	}

	// "\n" should be consumed
	remaining := buf.Bytes()
	if string(remaining) != "world" {
		t.Errorf("Expected 'world', got '%s'", string(remaining))
	}
}

func TestIOBufCutUntilNotFound(t *testing.T) {
	buf := iobuf.NewFromBytes([]byte("hello world"))

	result := buf.CutUntil([]byte("\n"))
	if result != nil {
		t.Error("Expected nil when delimiter not found")
	}

	// Buffer should be unchanged
	if buf.Len() != 11 {
		t.Error("Buffer should be unchanged when delimiter not found")
	}
}

func TestIOBufCompact(t *testing.T) {
	buf := iobuf.NewFromBytes([]byte("hello world"))

	// Read some data to create consumed blocks
	buf.Read(make([]byte, 5))

	buf.Compact()

	// Should still work correctly
	if buf.Len() != 6 {
		t.Errorf("Expected length 6 after compact, got %d", buf.Len())
	}
}

func TestIOBufBuilder(t *testing.T) {
	builder := iobuf.NewBuilder()

	result := builder.
		Append([]byte("hello")).
		AppendString(" ").
		AppendString("world").
		Build()

	if result.String() != "hello world" {
		t.Errorf("Expected 'hello world', got '%s'", result.String())
	}
}

func TestIOBufBuilderAppendIOBuf(t *testing.T) {
	other := iobuf.NewFromBytes([]byte("world"))

	builder := iobuf.NewBuilder()
	result := builder.
		AppendString("hello ").
		AppendIOBuf(other).
		Build()

	if result.String() != "hello world" {
		t.Errorf("Expected 'hello world', got '%s'", result.String())
	}
}

func TestBlockPool(t *testing.T) {
	pool := iobuf.NewBlockPool(1024, 10)

	block := pool.Get()
	if len(block) != 1024 {
		t.Errorf("Expected block size 1024, got %d", len(block))
	}

	pool.Put(block)

	// Get again should reuse the block
	block2 := pool.Get()
	if len(block2) != 1024 {
		t.Errorf("Expected block size 1024, got %d", len(block2))
	}
}

func TestIOBufLargeData(t *testing.T) {
	// Test with data larger than block size
	data := make([]byte, 32*1024) // 32KB
	for i := range data {
		data[i] = byte(i % 256)
	}

	buf := iobuf.NewFromBytes(data)

	if buf.Len() != len(data) {
		t.Errorf("Expected length %d, got %d", len(data), buf.Len())
	}

	readBack := buf.Bytes()
	if !bytes.Equal(readBack, data) {
		t.Error("Read back data does not match original")
	}
}

func TestIOBufMultipleAppends(t *testing.T) {
	buf := iobuf.New()

	for i := 0; i < 100; i++ {
		buf.Append([]byte("x"))
	}

	if buf.Len() != 100 {
		t.Errorf("Expected length 100, got %d", buf.Len())
	}
}
