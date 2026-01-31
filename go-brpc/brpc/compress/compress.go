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

// Package compress provides compression implementations
package compress

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"fmt"
	"io"

	"github.com/apache/brpc/go-brpc/brpc/options"
)

// Compressor defines the interface for compressors
type Compressor interface {
	// Compress compresses the input
	Compress(input []byte) ([]byte, error)
	// Decompress decompresses the input
	Decompress(input []byte) ([]byte, error)
	// Name returns the compressor name
	Name() string
}

// Get returns a compressor by type
func Get(compressType options.CompressType) Compressor {
	switch compressType {
	case options.CompressTypeGzip:
		return &GzipCompressor{}
	case options.CompressTypeZlib:
		return &ZlibCompressor{}
	case options.CompressTypeSnappy:
		return &SnappyCompressor{}
	case options.CompressTypeLZ4:
		return &LZ4Compressor{}
	default:
		return &NoopCompressor{}
	}
}

// NoopCompressor is a no-operation compressor
type NoopCompressor struct{}

// Compress returns input as-is
func (c *NoopCompressor) Compress(input []byte) ([]byte, error) {
	return input, nil
}

// Decompress returns input as-is
func (c *NoopCompressor) Decompress(input []byte) ([]byte, error) {
	return input, nil
}

// Name returns the name
func (c *NoopCompressor) Name() string {
	return "none"
}

// GzipCompressor implements gzip compression
type GzipCompressor struct {
	Level int // Compression level: gzip.BestSpeed to gzip.BestCompression
}

// Compress compresses using gzip
func (c *GzipCompressor) Compress(input []byte) ([]byte, error) {
	var buf bytes.Buffer

	level := c.Level
	if level == 0 {
		level = gzip.DefaultCompression
	}

	writer, err := gzip.NewWriterLevel(&buf, level)
	if err != nil {
		return nil, fmt.Errorf("failed to create gzip writer: %w", err)
	}

	if _, err := writer.Write(input); err != nil {
		writer.Close()
		return nil, fmt.Errorf("failed to write gzip data: %w", err)
	}

	if err := writer.Close(); err != nil {
		return nil, fmt.Errorf("failed to close gzip writer: %w", err)
	}

	return buf.Bytes(), nil
}

// Decompress decompresses gzip data
func (c *GzipCompressor) Decompress(input []byte) ([]byte, error) {
	reader, err := gzip.NewReader(bytes.NewReader(input))
	if err != nil {
		return nil, fmt.Errorf("failed to create gzip reader: %w", err)
	}
	defer reader.Close()

	output, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("failed to read gzip data: %w", err)
	}

	return output, nil
}

// Name returns the name
func (c *GzipCompressor) Name() string {
	return "gzip"
}

// ZlibCompressor implements zlib compression
type ZlibCompressor struct {
	Level int
}

// Compress compresses using zlib
func (c *ZlibCompressor) Compress(input []byte) ([]byte, error) {
	var buf bytes.Buffer

	level := c.Level
	if level == 0 {
		level = zlib.DefaultCompression
	}

	writer, err := zlib.NewWriterLevel(&buf, level)
	if err != nil {
		return nil, fmt.Errorf("failed to create zlib writer: %w", err)
	}

	if _, err := writer.Write(input); err != nil {
		writer.Close()
		return nil, fmt.Errorf("failed to write zlib data: %w", err)
	}

	if err := writer.Close(); err != nil {
		return nil, fmt.Errorf("failed to close zlib writer: %w", err)
	}

	return buf.Bytes(), nil
}

// Decompress decompresses zlib data
func (c *ZlibCompressor) Decompress(input []byte) ([]byte, error) {
	reader, err := zlib.NewReader(bytes.NewReader(input))
	if err != nil {
		return nil, fmt.Errorf("failed to create zlib reader: %w", err)
	}
	defer reader.Close()

	output, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("failed to read zlib data: %w", err)
	}

	return output, nil
}

// Name returns the name
func (c *ZlibCompressor) Name() string {
	return "zlib"
}

// SnappyCompressor implements snappy compression
// Note: Requires github.com/golang/snappy
type SnappyCompressor struct{}

// Compress compresses using snappy (placeholder)
func (c *SnappyCompressor) Compress(input []byte) ([]byte, error) {
	// In production, use github.com/golang/snappy
	// return snappy.Encode(nil, input), nil
	return nil, fmt.Errorf("snappy support requires github.com/golang/snappy")
}

// Decompress decompresses snappy data (placeholder)
func (c *SnappyCompressor) Decompress(input []byte) ([]byte, error) {
	// In production, use github.com/golang/snappy
	// return snappy.Decode(nil, input)
	return nil, fmt.Errorf("snappy support requires github.com/golang/snappy")
}

// Name returns the name
func (c *SnappyCompressor) Name() string {
	return "snappy"
}

// LZ4Compressor implements LZ4 compression
// Note: Requires github.com/pierrec/lz4
type LZ4Compressor struct{}

// Compress compresses using LZ4 (placeholder)
func (c *LZ4Compressor) Compress(input []byte) ([]byte, error) {
	// In production, use github.com/pierrec/lz4
	return nil, fmt.Errorf("lz4 support requires github.com/pierrec/lz4")
}

// Decompress decompresses LZ4 data (placeholder)
func (c *LZ4Compressor) Decompress(input []byte) ([]byte, error) {
	return nil, fmt.Errorf("lz4 support requires github.com/pierrec/lz4")
}

// Name returns the name
func (c *LZ4Compressor) Name() string {
	return "lz4"
}

// CompressWithType compresses data with the specified type
func CompressWithType(data []byte, compressType options.CompressType) ([]byte, error) {
	if compressType == options.CompressTypeNone {
		return data, nil
	}
	return Get(compressType).Compress(data)
}

// DecompressWithType decompresses data with the specified type
func DecompressWithType(data []byte, compressType options.CompressType) ([]byte, error) {
	if compressType == options.CompressTypeNone {
		return data, nil
	}
	return Get(compressType).Decompress(data)
}
