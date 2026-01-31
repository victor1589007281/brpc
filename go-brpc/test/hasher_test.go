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

	"go-brpc/brpc/hasher"
)

func TestMD5Hash32(t *testing.T) {
	data := []byte("Hello, World!")
	
	hash1 := hasher.MD5Hash32(data)
	hash2 := hasher.MD5Hash32(data)
	
	if hash1 != hash2 {
		t.Error("Same data should produce same hash")
	}
	
	data2 := []byte("Hello, World?")
	hash3 := hasher.MD5Hash32(data2)
	
	if hash1 == hash3 {
		t.Error("Different data should produce different hash")
	}
}

func TestMD5HashSignature(t *testing.T) {
	data := []byte("test")
	
	sig := hasher.MD5HashSignature(data)
	
	if len(sig) != 16 {
		t.Errorf("MD5 signature should be 16 bytes, got %d", len(sig))
	}
}

func TestMD5Hash32V(t *testing.T) {
	key1 := []byte("key1")
	key2 := []byte("key2")
	
	hash := hasher.MD5Hash32V(key1, key2)
	
	// Combining should give different result than individual
	hash1 := hasher.MD5Hash32(key1)
	
	if hash == hash1 {
		t.Error("Combined hash should differ from single key hash")
	}
	
	// Same keys in same order should give same result
	hash2 := hasher.MD5Hash32V(key1, key2)
	if hash != hash2 {
		t.Error("Same keys should produce same hash")
	}
}

func TestMurmurHash32(t *testing.T) {
	data := []byte("Hello, World!")
	
	hash1 := hasher.MurmurHash32(data)
	hash2 := hasher.MurmurHash32(data)
	
	if hash1 != hash2 {
		t.Error("Same data should produce same hash")
	}
	
	data2 := []byte("Hello, World?")
	hash3 := hasher.MurmurHash32(data2)
	
	if hash1 == hash3 {
		t.Error("Different data should produce different hash")
	}
}

func TestMurmurHash32V(t *testing.T) {
	key1 := []byte("key1")
	key2 := []byte("key2")
	
	hash := hasher.MurmurHash32V(key1, key2)
	
	hash2 := hasher.MurmurHash32V(key1, key2)
	if hash != hash2 {
		t.Error("Same keys should produce same hash")
	}
}

func TestMurmurHash32WithSeed(t *testing.T) {
	data := []byte("test")
	
	hash1 := hasher.MurmurHash32WithSeed(data, 0)
	hash2 := hasher.MurmurHash32WithSeed(data, 1)
	
	if hash1 == hash2 {
		t.Error("Different seeds should produce different hashes")
	}
}

func TestFNV32(t *testing.T) {
	data := []byte("test")
	
	hash1 := hasher.FNV32(data)
	hash2 := hasher.FNV32(data)
	
	if hash1 != hash2 {
		t.Error("Same data should produce same hash")
	}
}

func TestFNV64(t *testing.T) {
	data := []byte("test")
	
	hash1 := hasher.FNV64(data)
	hash2 := hasher.FNV64(data)
	
	if hash1 != hash2 {
		t.Error("Same data should produce same hash")
	}
}

func TestCityHash32(t *testing.T) {
	// Test various lengths
	testCases := [][]byte{
		[]byte(""),
		[]byte("a"),
		[]byte("ab"),
		[]byte("abc"),
		[]byte("abcd"),
		[]byte("abcde"),
		[]byte("abcdefghij"),
		[]byte("abcdefghijklm"),
		[]byte("abcdefghijklmnopqrstuvwx"),
		[]byte("abcdefghijklmnopqrstuvwxyz0123456789"),
	}
	
	for _, data := range testCases {
		hash1 := hasher.CityHash32(data)
		hash2 := hasher.CityHash32(data)
		
		if hash1 != hash2 {
			t.Errorf("Same data should produce same hash for length %d", len(data))
		}
	}
}

func TestXXHash32(t *testing.T) {
	data := []byte("Hello, World!")
	
	hash1 := hasher.XXHash32(data)
	hash2 := hasher.XXHash32(data)
	
	if hash1 != hash2 {
		t.Error("Same data should produce same hash")
	}
	
	data2 := []byte("Hello, World?")
	hash3 := hasher.XXHash32(data2)
	
	if hash1 == hash3 {
		t.Error("Different data should produce different hash")
	}
}

func TestHashDistribution(t *testing.T) {
	// Test that hashes are reasonably distributed
	buckets := make(map[uint32]int)
	
	for i := 0; i < 1000; i++ {
		data := []byte{byte(i), byte(i >> 8)}
		hash := hasher.MurmurHash32(data) % 100
		buckets[hash]++
	}
	
	// Each bucket should have roughly 10 items
	// Allow for variance
	for bucket, count := range buckets {
		if count > 50 {
			t.Errorf("Bucket %d has too many items: %d", bucket, count)
		}
	}
}

func BenchmarkMD5Hash32(b *testing.B) {
	data := []byte("benchmark test data")
	for i := 0; i < b.N; i++ {
		hasher.MD5Hash32(data)
	}
}

func BenchmarkMurmurHash32(b *testing.B) {
	data := []byte("benchmark test data")
	for i := 0; i < b.N; i++ {
		hasher.MurmurHash32(data)
	}
}

func BenchmarkFNV32(b *testing.B) {
	data := []byte("benchmark test data")
	for i := 0; i < b.N; i++ {
		hasher.FNV32(data)
	}
}

func BenchmarkCityHash32(b *testing.B) {
	data := []byte("benchmark test data")
	for i := 0; i < b.N; i++ {
		hasher.CityHash32(data)
	}
}

func BenchmarkXXHash32(b *testing.B) {
	data := []byte("benchmark test data")
	for i := 0; i < b.N; i++ {
		hasher.XXHash32(data)
	}
}
