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
	"testing"

	"go-brpc/brpc/checksum"
)

func TestChecksumCRC32(t *testing.T) {
	data := []byte("Hello, World!")

	sum := checksum.ComputeChecksum(data, checksum.CHECKSUM_CRC32)
	if sum == 0 {
		t.Error("CRC32 checksum should not be 0")
	}

	// Same data should produce same checksum
	sum2 := checksum.ComputeChecksum(data, checksum.CHECKSUM_CRC32)
	if sum != sum2 {
		t.Error("Same data should produce same checksum")
	}

	// Different data should produce different checksum
	data2 := []byte("Hello, World?")
	sum3 := checksum.ComputeChecksum(data2, checksum.CHECKSUM_CRC32)
	if sum == sum3 {
		t.Error("Different data should produce different checksum")
	}
}

func TestChecksumCRC64(t *testing.T) {
	data := []byte("Hello, World!")

	sum := checksum.ComputeChecksum(data, checksum.CHECKSUM_CRC64)
	if sum == 0 {
		t.Error("CRC64 checksum should not be 0")
	}

	// Verify
	if !checksum.VerifyChecksum(data, sum, checksum.CHECKSUM_CRC64) {
		t.Error("Verification should succeed with correct checksum")
	}

	if checksum.VerifyChecksum(data, sum+1, checksum.CHECKSUM_CRC64) {
		t.Error("Verification should fail with wrong checksum")
	}
}

func TestChecksumMurmurHash3(t *testing.T) {
	data := []byte("Hello, World!")

	sum := checksum.ComputeChecksum(data, checksum.CHECKSUM_MURMURHASH3)
	if sum == 0 {
		t.Log("MurmurHash3 checksum might be 0 (rare)")
	}

	// Verify
	if !checksum.VerifyChecksum(data, sum, checksum.CHECKSUM_MURMURHASH3) {
		t.Error("Verification should succeed with correct checksum")
	}
}

func TestChecksumNone(t *testing.T) {
	data := []byte("Hello, World!")

	sum := checksum.ComputeChecksum(data, checksum.CHECKSUM_NONE)
	if sum != 0 {
		t.Error("CHECKSUM_NONE should return 0")
	}

	if !checksum.VerifyChecksum(data, 0, checksum.CHECKSUM_NONE) {
		t.Error("CHECKSUM_NONE verify should always succeed")
	}

	if !checksum.VerifyChecksum(data, 12345, checksum.CHECKSUM_NONE) {
		t.Error("CHECKSUM_NONE verify should succeed regardless of expected value")
	}
}

func TestChecksumTypeToCStr(t *testing.T) {
	if checksum.ChecksumTypeToCStr(checksum.CHECKSUM_NONE) != "none" {
		t.Error("CHECKSUM_NONE should be 'none'")
	}

	if checksum.ChecksumTypeToCStr(checksum.CHECKSUM_CRC32) != "crc32" {
		t.Error("CHECKSUM_CRC32 should be 'crc32'")
	}

	if checksum.ChecksumTypeToCStr(checksum.CHECKSUM_CRC64) != "crc64" {
		t.Error("CHECKSUM_CRC64 should be 'crc64'")
	}

	if checksum.ChecksumTypeToCStr(checksum.CHECKSUM_MURMURHASH3) != "murmurhash3" {
		t.Error("CHECKSUM_MURMURHASH3 should be 'murmurhash3'")
	}
}

func TestListChecksumHandler(t *testing.T) {
	handlers := checksum.ListChecksumHandler()

	if len(handlers) < 3 {
		t.Errorf("Expected at least 3 handlers, got %d", len(handlers))
	}
}

func TestChecksumClass(t *testing.T) {
	cs := checksum.NewChecksum(checksum.CHECKSUM_CRC32)

	data := []byte("test data")
	cs.Update(data)

	value := cs.Value()
	if value == 0 {
		t.Error("Checksum value should not be 0")
	}

	if !cs.Verify(value) {
		t.Error("Verify should succeed with correct value")
	}

	if cs.Verify(value + 1) {
		t.Error("Verify should fail with wrong value")
	}

	cs.Reset()
	if cs.Value() != 0 {
		t.Error("Value should be 0 after reset")
	}

	if cs.Type() != checksum.CHECKSUM_CRC32 {
		t.Error("Type should be CHECKSUM_CRC32")
	}
}

func TestRegisterChecksumHandler(t *testing.T) {
	customType := checksum.ChecksumType(100)

	handler := &checksum.ChecksumHandler{
		Name: "custom",
		Compute: func(data []byte) uint64 {
			return uint64(len(data))
		},
		Verify: func(data []byte, expected uint64) bool {
			return uint64(len(data)) == expected
		},
	}

	result := checksum.RegisterChecksumHandler(customType, handler)
	if result != 0 {
		t.Error("RegisterChecksumHandler should return 0 on success")
	}

	if checksum.ChecksumTypeToCStr(customType) != "custom" {
		t.Error("Custom handler name should be 'custom'")
	}

	data := []byte("12345")
	sum := checksum.ComputeChecksum(data, customType)
	if sum != 5 {
		t.Errorf("Custom checksum should be 5 (length), got %d", sum)
	}

	if !checksum.VerifyChecksum(data, 5, customType) {
		t.Error("Custom verify should succeed")
	}
}

func TestChecksumEmptyData(t *testing.T) {
	data := []byte{}

	// CRC32 of empty data
	sum := checksum.ComputeChecksum(data, checksum.CHECKSUM_CRC32)
	if !checksum.VerifyChecksum(data, sum, checksum.CHECKSUM_CRC32) {
		t.Error("Empty data checksum should verify")
	}

	// MurmurHash3 of empty data
	sum = checksum.ComputeChecksum(data, checksum.CHECKSUM_MURMURHASH3)
	if !checksum.VerifyChecksum(data, sum, checksum.CHECKSUM_MURMURHASH3) {
		t.Error("Empty data checksum should verify")
	}
}

func TestChecksumLargeData(t *testing.T) {
	// 1MB of data
	data := make([]byte, 1024*1024)
	for i := range data {
		data[i] = byte(i % 256)
	}

	sum := checksum.ComputeChecksum(data, checksum.CHECKSUM_CRC32)
	if !checksum.VerifyChecksum(data, sum, checksum.CHECKSUM_CRC32) {
		t.Error("Large data checksum should verify")
	}

	sum = checksum.ComputeChecksum(data, checksum.CHECKSUM_MURMURHASH3)
	if !checksum.VerifyChecksum(data, sum, checksum.CHECKSUM_MURMURHASH3) {
		t.Error("Large data MurmurHash3 checksum should verify")
	}
}
