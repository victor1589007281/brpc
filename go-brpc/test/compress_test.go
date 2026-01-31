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
	"testing"

	"github.com/apache/brpc/go-brpc/brpc/compress"
	"github.com/apache/brpc/go-brpc/brpc/options"
)

func TestNoopCompressor(t *testing.T) {
	c := &compress.NoopCompressor{}

	input := []byte("test data")

	compressed, err := c.Compress(input)
	if err != nil {
		t.Fatalf("Compress failed: %v", err)
	}

	if !bytes.Equal(compressed, input) {
		t.Error("Noop compress should return input unchanged")
	}

	decompressed, err := c.Decompress(compressed)
	if err != nil {
		t.Fatalf("Decompress failed: %v", err)
	}

	if !bytes.Equal(decompressed, input) {
		t.Error("Noop decompress should return input unchanged")
	}

	if c.Name() != "none" {
		t.Errorf("Expected name 'none', got '%s'", c.Name())
	}
}

func TestGzipCompressor(t *testing.T) {
	c := &compress.GzipCompressor{}

	input := []byte("test data that should be compressed. " +
		"Adding more data to make compression worthwhile. " +
		"Repeating patterns help: aaaaaaaaaaaaaaaaaaaaaaaa")

	compressed, err := c.Compress(input)
	if err != nil {
		t.Fatalf("Compress failed: %v", err)
	}

	// Compressed should be smaller or at least different
	if bytes.Equal(compressed, input) {
		t.Error("Gzip compress should produce different output")
	}

	decompressed, err := c.Decompress(compressed)
	if err != nil {
		t.Fatalf("Decompress failed: %v", err)
	}

	if !bytes.Equal(decompressed, input) {
		t.Error("Decompressed data should match original")
	}

	if c.Name() != "gzip" {
		t.Errorf("Expected name 'gzip', got '%s'", c.Name())
	}
}

func TestGzipCompressorWithLevel(t *testing.T) {
	testCases := []struct {
		level int
	}{
		{1},  // BestSpeed
		{6},  // DefaultCompression
		{9},  // BestCompression
	}

	input := bytes.Repeat([]byte("test"), 1000)

	for _, tc := range testCases {
		c := &compress.GzipCompressor{Level: tc.level}

		compressed, err := c.Compress(input)
		if err != nil {
			t.Errorf("Compress with level %d failed: %v", tc.level, err)
			continue
		}

		decompressed, err := c.Decompress(compressed)
		if err != nil {
			t.Errorf("Decompress with level %d failed: %v", tc.level, err)
			continue
		}

		if !bytes.Equal(decompressed, input) {
			t.Errorf("Level %d: decompressed data doesn't match", tc.level)
		}
	}
}

func TestZlibCompressor(t *testing.T) {
	c := &compress.ZlibCompressor{}

	input := []byte("test data for zlib compression")

	compressed, err := c.Compress(input)
	if err != nil {
		t.Fatalf("Compress failed: %v", err)
	}

	decompressed, err := c.Decompress(compressed)
	if err != nil {
		t.Fatalf("Decompress failed: %v", err)
	}

	if !bytes.Equal(decompressed, input) {
		t.Error("Decompressed data should match original")
	}

	if c.Name() != "zlib" {
		t.Errorf("Expected name 'zlib', got '%s'", c.Name())
	}
}

func TestCompressWithType(t *testing.T) {
	input := []byte("test data for compression")

	// Test with None
	result, err := compress.CompressWithType(input, options.CompressTypeNone)
	if err != nil {
		t.Fatalf("CompressWithType None failed: %v", err)
	}
	if !bytes.Equal(result, input) {
		t.Error("None compression should return input unchanged")
	}

	// Test with Gzip
	compressed, err := compress.CompressWithType(input, options.CompressTypeGzip)
	if err != nil {
		t.Fatalf("CompressWithType Gzip failed: %v", err)
	}

	decompressed, err := compress.DecompressWithType(compressed, options.CompressTypeGzip)
	if err != nil {
		t.Fatalf("DecompressWithType Gzip failed: %v", err)
	}

	if !bytes.Equal(decompressed, input) {
		t.Error("Round-trip compression should preserve data")
	}
}

func TestGetCompressor(t *testing.T) {
	testCases := []struct {
		compressType options.CompressType
		name         string
	}{
		{options.CompressTypeNone, "none"},
		{options.CompressTypeGzip, "gzip"},
		{options.CompressTypeZlib, "zlib"},
		{options.CompressTypeSnappy, "snappy"},
		{options.CompressTypeLZ4, "lz4"},
	}

	for _, tc := range testCases {
		c := compress.Get(tc.compressType)
		if c.Name() != tc.name {
			t.Errorf("Expected compressor name %s, got %s", tc.name, c.Name())
		}
	}
}

func TestEmptyInput(t *testing.T) {
	c := &compress.GzipCompressor{}

	// Empty input
	compressed, err := c.Compress([]byte{})
	if err != nil {
		t.Fatalf("Compress empty failed: %v", err)
	}

	decompressed, err := c.Decompress(compressed)
	if err != nil {
		t.Fatalf("Decompress empty failed: %v", err)
	}

	if len(decompressed) != 0 {
		t.Error("Decompressed empty should be empty")
	}
}

func TestLargeInput(t *testing.T) {
	c := &compress.GzipCompressor{}

	// 1MB of data
	input := bytes.Repeat([]byte("large data block for testing compression efficiency "), 20000)

	compressed, err := c.Compress(input)
	if err != nil {
		t.Fatalf("Compress large failed: %v", err)
	}

	// Should achieve significant compression for repeated data
	compressionRatio := float64(len(compressed)) / float64(len(input))
	if compressionRatio > 0.1 {
		t.Errorf("Expected compression ratio < 0.1, got %.4f", compressionRatio)
	}

	decompressed, err := c.Decompress(compressed)
	if err != nil {
		t.Fatalf("Decompress large failed: %v", err)
	}

	if !bytes.Equal(decompressed, input) {
		t.Error("Large data round-trip failed")
	}
}

func BenchmarkGzipCompress(b *testing.B) {
	c := &compress.GzipCompressor{}
	input := bytes.Repeat([]byte("benchmark data "), 1000)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Compress(input)
	}
}

func BenchmarkGzipDecompress(b *testing.B) {
	c := &compress.GzipCompressor{}
	input := bytes.Repeat([]byte("benchmark data "), 1000)
	compressed, _ := c.Compress(input)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Decompress(compressed)
	}
}

func BenchmarkZlibCompress(b *testing.B) {
	c := &compress.ZlibCompressor{}
	input := bytes.Repeat([]byte("benchmark data "), 1000)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Compress(input)
	}
}
