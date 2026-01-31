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

// Package checksum provides data integrity verification
package checksum

import (
	"encoding/binary"
	"hash/crc32"
	"hash/crc64"
	"sync"
)

// ChecksumType represents the type of checksum algorithm
type ChecksumType int

const (
	CHECKSUM_NONE ChecksumType = iota
	CHECKSUM_CRC32
	CHECKSUM_CRC64
	CHECKSUM_MURMURHASH3
)

// ChecksumHandler handles checksum computation and verification
type ChecksumHandler struct {
	// Compute computes checksum of data and returns the checksum value
	Compute func(data []byte) uint64
	// Verify verifies data checksum
	Verify func(data []byte, expected uint64) bool
	// Name of the checksum algorithm
	Name string
}

var (
	handlersMu sync.RWMutex
	handlers   = make(map[ChecksumType]*ChecksumHandler)
)

func init() {
	// Register default handlers
	RegisterChecksumHandler(CHECKSUM_CRC32, &ChecksumHandler{
		Name:    "crc32",
		Compute: computeCRC32,
		Verify:  verifyCRC32,
	})

	RegisterChecksumHandler(CHECKSUM_CRC64, &ChecksumHandler{
		Name:    "crc64",
		Compute: computeCRC64,
		Verify:  verifyCRC64,
	})

	RegisterChecksumHandler(CHECKSUM_MURMURHASH3, &ChecksumHandler{
		Name:    "murmurhash3",
		Compute: computeMurmurHash3,
		Verify:  verifyMurmurHash3,
	})
}

// RegisterChecksumHandler registers a checksum handler
// Returns 0 on success, -1 otherwise
func RegisterChecksumHandler(checksumType ChecksumType, handler *ChecksumHandler) int {
	handlersMu.Lock()
	defer handlersMu.Unlock()

	if handler == nil {
		return -1
	}

	handlers[checksumType] = handler
	return 0
}

// ChecksumTypeToCStr returns the name of the checksum type
func ChecksumTypeToCStr(checksumType ChecksumType) string {
	handlersMu.RLock()
	defer handlersMu.RUnlock()

	if handler, ok := handlers[checksumType]; ok {
		return handler.Name
	}

	switch checksumType {
	case CHECKSUM_NONE:
		return "none"
	default:
		return "unknown"
	}
}

// ListChecksumHandler returns all registered handlers
func ListChecksumHandler() []*ChecksumHandler {
	handlersMu.RLock()
	defer handlersMu.RUnlock()

	result := make([]*ChecksumHandler, 0, len(handlers))
	for _, handler := range handlers {
		result = append(result, handler)
	}
	return result
}

// ComputeChecksum computes checksum of data
func ComputeChecksum(data []byte, checksumType ChecksumType) uint64 {
	if checksumType == CHECKSUM_NONE {
		return 0
	}

	handlersMu.RLock()
	handler, ok := handlers[checksumType]
	handlersMu.RUnlock()

	if !ok || handler.Compute == nil {
		return 0
	}

	return handler.Compute(data)
}

// VerifyChecksum verifies data checksum
func VerifyChecksum(data []byte, expected uint64, checksumType ChecksumType) bool {
	if checksumType == CHECKSUM_NONE {
		return true
	}

	handlersMu.RLock()
	handler, ok := handlers[checksumType]
	handlersMu.RUnlock()

	if !ok || handler.Verify == nil {
		return false
	}

	return handler.Verify(data, expected)
}

// CRC32 implementation
var crc32Table = crc32.MakeTable(crc32.Castagnoli)

func computeCRC32(data []byte) uint64 {
	return uint64(crc32.Checksum(data, crc32Table))
}

func verifyCRC32(data []byte, expected uint64) bool {
	return computeCRC32(data) == expected
}

// CRC64 implementation
var crc64Table = crc64.MakeTable(crc64.ECMA)

func computeCRC64(data []byte) uint64 {
	return crc64.Checksum(data, crc64Table)
}

func verifyCRC64(data []byte, expected uint64) bool {
	return computeCRC64(data) == expected
}

// MurmurHash3 implementation (simplified)
func computeMurmurHash3(data []byte) uint64 {
	return murmurHash3_64(data, 0)
}

func verifyMurmurHash3(data []byte, expected uint64) bool {
	return computeMurmurHash3(data) == expected
}

// murmurHash3_64 is a simplified MurmurHash3 implementation
func murmurHash3_64(data []byte, seed uint64) uint64 {
	const (
		c1 = 0x87c37b91114253d5
		c2 = 0x4cf5ad432745937f
	)

	h := seed
	length := len(data)
	nblocks := length / 8

	// Body
	for i := 0; i < nblocks; i++ {
		k := binary.LittleEndian.Uint64(data[i*8:])
		k *= c1
		k = (k << 31) | (k >> 33)
		k *= c2
		h ^= k
		h = (h << 27) | (h >> 37)
		h = h*5 + 0x52dce729
	}

	// Tail
	tail := data[nblocks*8:]
	var k uint64
	switch len(tail) {
	case 7:
		k ^= uint64(tail[6]) << 48
		fallthrough
	case 6:
		k ^= uint64(tail[5]) << 40
		fallthrough
	case 5:
		k ^= uint64(tail[4]) << 32
		fallthrough
	case 4:
		k ^= uint64(tail[3]) << 24
		fallthrough
	case 3:
		k ^= uint64(tail[2]) << 16
		fallthrough
	case 2:
		k ^= uint64(tail[1]) << 8
		fallthrough
	case 1:
		k ^= uint64(tail[0])
		k *= c1
		k = (k << 31) | (k >> 33)
		k *= c2
		h ^= k
	}

	// Finalization
	h ^= uint64(length)
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33

	return h
}

// Checksum provides a convenient interface for checksumming
type Checksum struct {
	checksumType ChecksumType
	value        uint64
}

// NewChecksum creates a new Checksum
func NewChecksum(checksumType ChecksumType) *Checksum {
	return &Checksum{checksumType: checksumType}
}

// Update updates the checksum with new data
func (c *Checksum) Update(data []byte) {
	c.value = ComputeChecksum(data, c.checksumType)
}

// Value returns the checksum value
func (c *Checksum) Value() uint64 {
	return c.value
}

// Verify verifies the checksum against expected value
func (c *Checksum) Verify(expected uint64) bool {
	return c.value == expected
}

// Reset resets the checksum
func (c *Checksum) Reset() {
	c.value = 0
}

// Type returns the checksum type
func (c *Checksum) Type() ChecksumType {
	return c.checksumType
}
