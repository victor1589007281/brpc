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

// Package hasher provides various hash functions
package hasher

import (
	"crypto/md5"
	"encoding/binary"
	"hash/fnv"
)

// HashFunc is a hash function type
type HashFunc func(data []byte) uint32

// MD5HashSignature computes MD5 hash and returns the 16-byte signature
func MD5HashSignature(data []byte) [16]byte {
	return md5.Sum(data)
}

// MD5Hash32 computes MD5 hash and returns 32-bit value
func MD5Hash32(data []byte) uint32 {
	hash := md5.Sum(data)
	return binary.LittleEndian.Uint32(hash[:4])
}

// MD5Hash32V computes MD5 hash of multiple keys
func MD5Hash32V(keys ...[]byte) uint32 {
	h := md5.New()
	for _, key := range keys {
		h.Write(key)
	}
	hash := h.Sum(nil)
	return binary.LittleEndian.Uint32(hash[:4])
}

// MurmurHash32 computes MurmurHash3 32-bit hash
func MurmurHash32(data []byte) uint32 {
	return murmurHash3_32(data, 0)
}

// MurmurHash32V computes MurmurHash3 of multiple keys
func MurmurHash32V(keys ...[]byte) uint32 {
	// Concatenate all keys
	totalLen := 0
	for _, key := range keys {
		totalLen += len(key)
	}
	combined := make([]byte, 0, totalLen)
	for _, key := range keys {
		combined = append(combined, key...)
	}
	return MurmurHash32(combined)
}

// MurmurHash32WithSeed computes MurmurHash3 32-bit hash with seed
func MurmurHash32WithSeed(data []byte, seed uint32) uint32 {
	return murmurHash3_32(data, seed)
}

// murmurHash3_32 is the MurmurHash3 32-bit implementation
func murmurHash3_32(data []byte, seed uint32) uint32 {
	const (
		c1 = 0xcc9e2d51
		c2 = 0x1b873593
	)

	h1 := seed
	length := len(data)
	nblocks := length / 4

	// Body
	for i := 0; i < nblocks; i++ {
		k1 := binary.LittleEndian.Uint32(data[i*4:])
		k1 *= c1
		k1 = rotl32(k1, 15)
		k1 *= c2

		h1 ^= k1
		h1 = rotl32(h1, 13)
		h1 = h1*5 + 0xe6546b64
	}

	// Tail
	tail := data[nblocks*4:]
	var k1 uint32
	switch len(tail) {
	case 3:
		k1 ^= uint32(tail[2]) << 16
		fallthrough
	case 2:
		k1 ^= uint32(tail[1]) << 8
		fallthrough
	case 1:
		k1 ^= uint32(tail[0])
		k1 *= c1
		k1 = rotl32(k1, 15)
		k1 *= c2
		h1 ^= k1
	}

	// Finalization
	h1 ^= uint32(length)
	h1 = fmix32(h1)

	return h1
}

func rotl32(x uint32, r uint8) uint32 {
	return (x << r) | (x >> (32 - r))
}

func fmix32(h uint32) uint32 {
	h ^= h >> 16
	h *= 0x85ebca6b
	h ^= h >> 13
	h *= 0xc2b2ae35
	h ^= h >> 16
	return h
}

// FNV32 computes FNV-1a 32-bit hash
func FNV32(data []byte) uint32 {
	h := fnv.New32a()
	h.Write(data)
	return h.Sum32()
}

// FNV64 computes FNV-1a 64-bit hash
func FNV64(data []byte) uint64 {
	h := fnv.New64a()
	h.Write(data)
	return h.Sum64()
}

// CityHash32 is a simplified CityHash implementation
func CityHash32(data []byte) uint32 {
	length := len(data)
	if length <= 4 {
		return hash32Len0to4(data)
	}
	if length <= 12 {
		return hash32Len5to12(data)
	}
	if length <= 24 {
		return hash32Len13to24(data)
	}
	return cityHash32(data)
}

func hash32Len0to4(data []byte) uint32 {
	b := uint32(0)
	c := uint32(9)
	for _, v := range data {
		b = b*0xc6a4a793 + uint32(int8(v))
		c ^= b
	}
	return fmix32(mur(b, mur(uint32(len(data)), c)))
}

func hash32Len5to12(data []byte) uint32 {
	length := uint32(len(data))
	a := length
	b := length * 5
	c := uint32(9)
	d := b

	a += binary.LittleEndian.Uint32(data[:4])
	b += binary.LittleEndian.Uint32(data[length-4:])
	c += binary.LittleEndian.Uint32(data[(length>>1)&4:])

	return fmix32(mur(c, mur(b, mur(a, d))))
}

func hash32Len13to24(data []byte) uint32 {
	length := uint32(len(data))
	a := binary.LittleEndian.Uint32(data[(length>>1)-4:])
	b := binary.LittleEndian.Uint32(data[4:])
	c := binary.LittleEndian.Uint32(data[length-8:])
	d := binary.LittleEndian.Uint32(data[length>>1:])
	e := binary.LittleEndian.Uint32(data[:4])
	f := binary.LittleEndian.Uint32(data[length-4:])

	h := length
	return fmix32(mur(f, mur(e, mur(d, mur(c, mur(b, mur(a, h)))))))
}

func cityHash32(data []byte) uint32 {
	length := uint32(len(data))
	h := length
	g := uint32(0xc6a4a793) * length
	f := g

	a0 := rotl32(binary.LittleEndian.Uint32(data[length-4:])*0xc6a4a793, 17) * 0x5bd1e995
	a1 := rotl32(binary.LittleEndian.Uint32(data[length-8:])*0xc6a4a793, 17) * 0x5bd1e995
	a2 := rotl32(binary.LittleEndian.Uint32(data[length-16:])*0xc6a4a793, 17) * 0x5bd1e995
	a3 := rotl32(binary.LittleEndian.Uint32(data[length-12:])*0xc6a4a793, 17) * 0x5bd1e995
	a4 := rotl32(binary.LittleEndian.Uint32(data[length-20:])*0xc6a4a793, 17) * 0x5bd1e995

	h ^= a0
	h = rotl32(h, 19)
	h = h*5 + 0xe6546b64
	h ^= a2
	h = rotl32(h, 19)
	h = h*5 + 0xe6546b64

	g ^= a1
	g = rotl32(g, 19)
	g = g*5 + 0xe6546b64
	g ^= a3
	g = rotl32(g, 19)
	g = g*5 + 0xe6546b64

	f += a4
	f = rotl32(f, 19)
	f = f*5 + 0xe6546b64

	for i := uint32(0); i < (length-1)/20; i++ {
		a0 := rotl32(binary.LittleEndian.Uint32(data[i*20:])*0xc6a4a793, 17) * 0x5bd1e995
		a1 := binary.LittleEndian.Uint32(data[i*20+4:])
		a2 := rotl32(binary.LittleEndian.Uint32(data[i*20+8:])*0xc6a4a793, 17) * 0x5bd1e995
		a3 := rotl32(binary.LittleEndian.Uint32(data[i*20+12:])*0xc6a4a793, 17) * 0x5bd1e995
		a4 := binary.LittleEndian.Uint32(data[i*20+16:])

		h ^= a0
		h = rotl32(h, 18)
		h = h*5 + 0xe6546b64
		f += a1
		f = rotl32(f, 19)
		f = 0xc6a4a793 * f
		g += a2
		g = rotl32(g, 18)
		g = g*5 + 0xe6546b64
		h ^= a3 + a1
		h = rotl32(h, 19)
		h = h*5 + 0xe6546b64
		g ^= a4
		g = bswap32(g) * 5
		h += a4 * 5
		h = bswap32(h)
		f += a0
		h, f, g = g, h, f
	}

	g = rotl32(g, 11) * 0xc6a4a793
	g = rotl32(g, 17) * 0xc6a4a793
	f = rotl32(f, 11) * 0xc6a4a793
	f = rotl32(f, 17) * 0xc6a4a793
	h = rotl32(h+g, 19)
	h = h*5 + 0xe6546b64
	h = rotl32(h, 17) * 0xc6a4a793
	h = rotl32(h+f, 19)
	h = h*5 + 0xe6546b64
	h = rotl32(h, 17) * 0xc6a4a793

	return h
}

func mur(a, h uint32) uint32 {
	a *= 0xc6a4a793
	a = rotl32(a, 17)
	a *= 0x5bd1e995
	h ^= a
	h = rotl32(h, 19)
	return h*5 + 0xe6546b64
}

func bswap32(x uint32) uint32 {
	return ((x & 0xff) << 24) |
		((x & 0xff00) << 8) |
		((x & 0xff0000) >> 8) |
		((x & 0xff000000) >> 24)
}

// XXHash32 is a simple XXHash32 implementation
func XXHash32(data []byte) uint32 {
	return xxHash32(data, 0)
}

func xxHash32(data []byte, seed uint32) uint32 {
	const (
		prime1 uint32 = 2654435761
		prime2 uint32 = 2246822519
		prime3 uint32 = 3266489917
		prime4 uint32 = 668265263
		prime5 uint32 = 374761393
	)

	length := len(data)
	var h32 uint32

	if length >= 16 {
		v1 := seed + prime1 + prime2
		v2 := seed + prime2
		v3 := seed
		v4 := seed - prime1

		for len(data) >= 16 {
			v1 = round32(v1, binary.LittleEndian.Uint32(data[:4]))
			v2 = round32(v2, binary.LittleEndian.Uint32(data[4:8]))
			v3 = round32(v3, binary.LittleEndian.Uint32(data[8:12]))
			v4 = round32(v4, binary.LittleEndian.Uint32(data[12:16]))
			data = data[16:]
		}

		h32 = rotl32(v1, 1) + rotl32(v2, 7) + rotl32(v3, 12) + rotl32(v4, 18)
	} else {
		h32 = seed + prime5
	}

	h32 += uint32(length)

	for len(data) >= 4 {
		h32 += binary.LittleEndian.Uint32(data[:4]) * prime3
		h32 = rotl32(h32, 17) * prime4
		data = data[4:]
	}

	for _, b := range data {
		h32 += uint32(b) * prime5
		h32 = rotl32(h32, 11) * prime1
	}

	h32 ^= h32 >> 15
	h32 *= prime2
	h32 ^= h32 >> 13
	h32 *= prime3
	h32 ^= h32 >> 16

	return h32
}

func round32(acc, val uint32) uint32 {
	const (
		prime1 uint32 = 2654435761
		prime2 uint32 = 2246822519
	)
	acc += val * prime2
	acc = rotl32(acc, 13)
	acc *= prime1
	return acc
}
