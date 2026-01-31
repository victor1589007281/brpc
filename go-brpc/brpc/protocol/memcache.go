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

package protocol

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
)

// Memcached binary protocol constants
const (
	MemcacheMagicRequest  = 0x80
	MemcacheMagicResponse = 0x81
)

// Memcached operation codes
const (
	MemcacheOpGet        = 0x00
	MemcacheOpSet        = 0x01
	MemcacheOpAdd        = 0x02
	MemcacheOpReplace    = 0x03
	MemcacheOpDelete     = 0x04
	MemcacheOpIncrement  = 0x05
	MemcacheOpDecrement  = 0x06
	MemcacheOpQuit       = 0x07
	MemcacheOpFlush      = 0x08
	MemcacheOpGetQ       = 0x09
	MemcacheOpNoop       = 0x0a
	MemcacheOpVersion    = 0x0b
	MemcacheOpGetK       = 0x0c
	MemcacheOpGetKQ      = 0x0d
	MemcacheOpAppend     = 0x0e
	MemcacheOpPrepend    = 0x0f
	MemcacheOpStat       = 0x10
	MemcacheOpSetQ       = 0x11
	MemcacheOpAddQ       = 0x12
	MemcacheOpReplaceQ   = 0x13
	MemcacheOpDeleteQ    = 0x14
	MemcacheOpIncrementQ = 0x15
	MemcacheOpDecrementQ = 0x16
	MemcacheOpQuitQ      = 0x17
	MemcacheOpFlushQ     = 0x18
	MemcacheOpAppendQ    = 0x19
	MemcacheOpPrependQ   = 0x1a
	MemcacheOpTouch      = 0x1c
	MemcacheOpGAT        = 0x1d
	MemcacheOpGATQ       = 0x1e
	MemcacheOpSASLList   = 0x20
	MemcacheOpSASLAuth   = 0x21
	MemcacheOpSASLStep   = 0x22
)

// Memcached response status codes
type MemcacheStatus uint16

const (
	MemcacheStatusSuccess      MemcacheStatus = 0x0000
	MemcacheStatusKeyNotFound  MemcacheStatus = 0x0001
	MemcacheStatusKeyExists    MemcacheStatus = 0x0002
	MemcacheStatusValueTooLong MemcacheStatus = 0x0003
	MemcacheStatusInvalidArgs  MemcacheStatus = 0x0004
	MemcacheStatusNotStored    MemcacheStatus = 0x0005
	MemcacheStatusNonNumeric   MemcacheStatus = 0x0006
	MemcacheStatusAuthError    MemcacheStatus = 0x0020
	MemcacheStatusAuthContinue MemcacheStatus = 0x0021
	MemcacheStatusUnknownCmd   MemcacheStatus = 0x0081
	MemcacheStatusOutOfMemory  MemcacheStatus = 0x0082
)

// StatusString returns the string representation of a status code
func (s MemcacheStatus) String() string {
	switch s {
	case MemcacheStatusSuccess:
		return "Success"
	case MemcacheStatusKeyNotFound:
		return "Key not found"
	case MemcacheStatusKeyExists:
		return "Key exists"
	case MemcacheStatusValueTooLong:
		return "Value too long"
	case MemcacheStatusInvalidArgs:
		return "Invalid arguments"
	case MemcacheStatusNotStored:
		return "Not stored"
	case MemcacheStatusNonNumeric:
		return "Non-numeric value"
	case MemcacheStatusAuthError:
		return "Authentication error"
	case MemcacheStatusAuthContinue:
		return "Authentication continue"
	case MemcacheStatusUnknownCmd:
		return "Unknown command"
	case MemcacheStatusOutOfMemory:
		return "Out of memory"
	default:
		return fmt.Sprintf("Unknown status: 0x%04x", uint16(s))
	}
}

// MemcacheHeader represents the binary protocol header
type MemcacheHeader struct {
	Magic        uint8
	Opcode       uint8
	KeyLength    uint16
	ExtrasLength uint8
	DataType     uint8
	Status       uint16 // vbucket id in request, status in response
	BodyLength   uint32
	Opaque       uint32
	CAS          uint64
}

// HeaderSize is the size of the memcache binary header
const MemcacheHeaderSize = 24

// EncodeHeader encodes the header to bytes
func (h *MemcacheHeader) Encode() []byte {
	buf := make([]byte, MemcacheHeaderSize)
	buf[0] = h.Magic
	buf[1] = h.Opcode
	binary.BigEndian.PutUint16(buf[2:4], h.KeyLength)
	buf[4] = h.ExtrasLength
	buf[5] = h.DataType
	binary.BigEndian.PutUint16(buf[6:8], h.Status)
	binary.BigEndian.PutUint32(buf[8:12], h.BodyLength)
	binary.BigEndian.PutUint32(buf[12:16], h.Opaque)
	binary.BigEndian.PutUint64(buf[16:24], h.CAS)
	return buf
}

// DecodeHeader decodes a header from bytes
func DecodeMemcacheHeader(data []byte) (*MemcacheHeader, error) {
	if len(data) < MemcacheHeaderSize {
		return nil, fmt.Errorf("insufficient data for header")
	}

	return &MemcacheHeader{
		Magic:        data[0],
		Opcode:       data[1],
		KeyLength:    binary.BigEndian.Uint16(data[2:4]),
		ExtrasLength: data[4],
		DataType:     data[5],
		Status:       binary.BigEndian.Uint16(data[6:8]),
		BodyLength:   binary.BigEndian.Uint32(data[8:12]),
		Opaque:       binary.BigEndian.Uint32(data[12:16]),
		CAS:          binary.BigEndian.Uint64(data[16:24]),
	}, nil
}

// MemcacheRequest represents a Memcached request
type MemcacheRequest struct {
	packets [][]byte
	opaque  uint32
}

// NewMemcacheRequest creates a new MemcacheRequest
func NewMemcacheRequest() *MemcacheRequest {
	return &MemcacheRequest{
		packets: make([][]byte, 0),
	}
}

// Get adds a GET command
func (r *MemcacheRequest) Get(key string) bool {
	return r.addCommand(MemcacheOpGet, key, nil, 0, 0, 0)
}

// Set adds a SET command
func (r *MemcacheRequest) Set(key string, value []byte, flags uint32, exptime uint32, cas uint64) bool {
	return r.addStoreCommand(MemcacheOpSet, key, value, flags, exptime, cas)
}

// Add adds an ADD command
func (r *MemcacheRequest) Add(key string, value []byte, flags uint32, exptime uint32, cas uint64) bool {
	return r.addStoreCommand(MemcacheOpAdd, key, value, flags, exptime, cas)
}

// Replace adds a REPLACE command
func (r *MemcacheRequest) Replace(key string, value []byte, flags uint32, exptime uint32, cas uint64) bool {
	return r.addStoreCommand(MemcacheOpReplace, key, value, flags, exptime, cas)
}

// Delete adds a DELETE command
func (r *MemcacheRequest) Delete(key string) bool {
	return r.addCommand(MemcacheOpDelete, key, nil, 0, 0, 0)
}

// Increment adds an INCREMENT command
func (r *MemcacheRequest) Increment(key string, delta uint64, initialValue uint64, exptime uint32) bool {
	return r.addCounterCommand(MemcacheOpIncrement, key, delta, initialValue, exptime)
}

// Decrement adds a DECREMENT command
func (r *MemcacheRequest) Decrement(key string, delta uint64, initialValue uint64, exptime uint32) bool {
	return r.addCounterCommand(MemcacheOpDecrement, key, delta, initialValue, exptime)
}

// Append adds an APPEND command
func (r *MemcacheRequest) Append(key string, value []byte, cas uint64) bool {
	return r.addCommand(MemcacheOpAppend, key, value, 0, 0, cas)
}

// Prepend adds a PREPEND command
func (r *MemcacheRequest) Prepend(key string, value []byte, cas uint64) bool {
	return r.addCommand(MemcacheOpPrepend, key, value, 0, 0, cas)
}

// Touch adds a TOUCH command
func (r *MemcacheRequest) Touch(key string, exptime uint32) bool {
	extras := make([]byte, 4)
	binary.BigEndian.PutUint32(extras, exptime)
	return r.addCommandWithExtras(MemcacheOpTouch, key, nil, extras, 0)
}

// Flush adds a FLUSH command
func (r *MemcacheRequest) Flush(exptime uint32) bool {
	var extras []byte
	if exptime > 0 {
		extras = make([]byte, 4)
		binary.BigEndian.PutUint32(extras, exptime)
	}
	return r.addCommandWithExtras(MemcacheOpFlush, "", nil, extras, 0)
}

// Version adds a VERSION command
func (r *MemcacheRequest) Version() bool {
	return r.addCommand(MemcacheOpVersion, "", nil, 0, 0, 0)
}

// PipelinedCount returns the number of pipelined commands
func (r *MemcacheRequest) PipelinedCount() int {
	return len(r.packets)
}

// Bytes returns the serialized request
func (r *MemcacheRequest) Bytes() []byte {
	var buf bytes.Buffer
	for _, packet := range r.packets {
		buf.Write(packet)
	}
	return buf.Bytes()
}

// Clear resets the request
func (r *MemcacheRequest) Clear() {
	r.packets = r.packets[:0]
	r.opaque = 0
}

func (r *MemcacheRequest) addCommand(opcode uint8, key string, value []byte, flags, exptime uint32, cas uint64) bool {
	var extras []byte
	if opcode == MemcacheOpGet || opcode == MemcacheOpDelete {
		// No extras for GET and DELETE
	}
	return r.addCommandWithExtras(opcode, key, value, extras, cas)
}

func (r *MemcacheRequest) addStoreCommand(opcode uint8, key string, value []byte, flags, exptime uint32, cas uint64) bool {
	extras := make([]byte, 8)
	binary.BigEndian.PutUint32(extras[0:4], flags)
	binary.BigEndian.PutUint32(extras[4:8], exptime)
	return r.addCommandWithExtras(opcode, key, value, extras, cas)
}

func (r *MemcacheRequest) addCounterCommand(opcode uint8, key string, delta, initialValue uint64, exptime uint32) bool {
	extras := make([]byte, 20)
	binary.BigEndian.PutUint64(extras[0:8], delta)
	binary.BigEndian.PutUint64(extras[8:16], initialValue)
	binary.BigEndian.PutUint32(extras[16:20], exptime)
	return r.addCommandWithExtras(opcode, key, nil, extras, 0)
}

func (r *MemcacheRequest) addCommandWithExtras(opcode uint8, key string, value, extras []byte, cas uint64) bool {
	r.opaque++

	header := &MemcacheHeader{
		Magic:        MemcacheMagicRequest,
		Opcode:       opcode,
		KeyLength:    uint16(len(key)),
		ExtrasLength: uint8(len(extras)),
		BodyLength:   uint32(len(extras) + len(key) + len(value)),
		Opaque:       r.opaque,
		CAS:          cas,
	}

	var buf bytes.Buffer
	buf.Write(header.Encode())
	buf.Write(extras)
	buf.WriteString(key)
	buf.Write(value)

	r.packets = append(r.packets, buf.Bytes())
	return true
}

// MemcacheResponse represents a Memcached response
type MemcacheResponse struct {
	packets []struct {
		header *MemcacheHeader
		key    []byte
		value  []byte
		extras []byte
	}
	lastError string
}

// NewMemcacheResponse creates a new MemcacheResponse
func NewMemcacheResponse() *MemcacheResponse {
	return &MemcacheResponse{}
}

// LastError returns the last error message
func (r *MemcacheResponse) LastError() string {
	return r.lastError
}

// PopGet pops a GET response
func (r *MemcacheResponse) PopGet() (value []byte, flags uint32, cas uint64, ok bool) {
	if len(r.packets) == 0 {
		r.lastError = "no more responses"
		return nil, 0, 0, false
	}

	packet := r.packets[0]
	r.packets = r.packets[1:]

	if MemcacheStatus(packet.header.Status) != MemcacheStatusSuccess {
		r.lastError = MemcacheStatus(packet.header.Status).String()
		return nil, 0, 0, false
	}

	if len(packet.extras) >= 4 {
		flags = binary.BigEndian.Uint32(packet.extras[0:4])
	}

	return packet.value, flags, packet.header.CAS, true
}

// PopSet pops a SET response
func (r *MemcacheResponse) PopSet() (cas uint64, ok bool) {
	return r.popStore()
}

// PopAdd pops an ADD response
func (r *MemcacheResponse) PopAdd() (cas uint64, ok bool) {
	return r.popStore()
}

// PopReplace pops a REPLACE response
func (r *MemcacheResponse) PopReplace() (cas uint64, ok bool) {
	return r.popStore()
}

// PopDelete pops a DELETE response
func (r *MemcacheResponse) PopDelete() bool {
	if len(r.packets) == 0 {
		r.lastError = "no more responses"
		return false
	}

	packet := r.packets[0]
	r.packets = r.packets[1:]

	if MemcacheStatus(packet.header.Status) != MemcacheStatusSuccess {
		r.lastError = MemcacheStatus(packet.header.Status).String()
		return false
	}
	return true
}

// PopIncrement pops an INCREMENT response
func (r *MemcacheResponse) PopIncrement() (newValue uint64, cas uint64, ok bool) {
	return r.popCounter()
}

// PopDecrement pops a DECREMENT response
func (r *MemcacheResponse) PopDecrement() (newValue uint64, cas uint64, ok bool) {
	return r.popCounter()
}

// PopVersion pops a VERSION response
func (r *MemcacheResponse) PopVersion() (version string, ok bool) {
	if len(r.packets) == 0 {
		r.lastError = "no more responses"
		return "", false
	}

	packet := r.packets[0]
	r.packets = r.packets[1:]

	if MemcacheStatus(packet.header.Status) != MemcacheStatusSuccess {
		r.lastError = MemcacheStatus(packet.header.Status).String()
		return "", false
	}

	return string(packet.value), true
}

func (r *MemcacheResponse) popStore() (cas uint64, ok bool) {
	if len(r.packets) == 0 {
		r.lastError = "no more responses"
		return 0, false
	}

	packet := r.packets[0]
	r.packets = r.packets[1:]

	if MemcacheStatus(packet.header.Status) != MemcacheStatusSuccess {
		r.lastError = MemcacheStatus(packet.header.Status).String()
		return 0, false
	}

	return packet.header.CAS, true
}

func (r *MemcacheResponse) popCounter() (newValue uint64, cas uint64, ok bool) {
	if len(r.packets) == 0 {
		r.lastError = "no more responses"
		return 0, 0, false
	}

	packet := r.packets[0]
	r.packets = r.packets[1:]

	if MemcacheStatus(packet.header.Status) != MemcacheStatusSuccess {
		r.lastError = MemcacheStatus(packet.header.Status).String()
		return 0, 0, false
	}

	if len(packet.value) >= 8 {
		newValue = binary.BigEndian.Uint64(packet.value[0:8])
	}

	return newValue, packet.header.CAS, true
}

// Clear resets the response
func (r *MemcacheResponse) Clear() {
	r.packets = nil
	r.lastError = ""
}

// MemcacheProtocol implements the Memcached binary protocol
type MemcacheProtocol struct {
	BaseProtocol
}

// NewMemcacheProtocol creates a new MemcacheProtocol
func NewMemcacheProtocol() *MemcacheProtocol {
	return &MemcacheProtocol{
		BaseProtocol: BaseProtocol{
			name:       "memcache",
			clientOnly: false,
		},
	}
}

// Name returns the protocol name
func (p *MemcacheProtocol) Name() string {
	return "memcache"
}

// SerializeRequest serializes a Memcached request
func (p *MemcacheProtocol) SerializeRequest(request interface{}) ([]byte, error) {
	switch req := request.(type) {
	case *MemcacheRequest:
		return req.Bytes(), nil
	default:
		return nil, fmt.Errorf("unsupported request type: %T", request)
	}
}

// ParseResponse parses a Memcached response
func (p *MemcacheProtocol) ParseResponse(data []byte) (interface{}, error) {
	resp := NewMemcacheResponse()
	reader := bytes.NewReader(data)

	for reader.Len() >= MemcacheHeaderSize {
		headerData := make([]byte, MemcacheHeaderSize)
		if _, err := io.ReadFull(reader, headerData); err != nil {
			break
		}

		header, err := DecodeMemcacheHeader(headerData)
		if err != nil {
			return nil, err
		}

		if header.Magic != MemcacheMagicResponse {
			return nil, fmt.Errorf("invalid response magic: 0x%02x", header.Magic)
		}

		bodyLen := int(header.BodyLength)
		body := make([]byte, bodyLen)
		if _, err := io.ReadFull(reader, body); err != nil {
			return nil, err
		}

		extrasLen := int(header.ExtrasLength)
		keyLen := int(header.KeyLength)

		var extras, key, value []byte
		if extrasLen > 0 {
			extras = body[:extrasLen]
		}
		if keyLen > 0 {
			key = body[extrasLen : extrasLen+keyLen]
		}
		if bodyLen > extrasLen+keyLen {
			value = body[extrasLen+keyLen:]
		}

		resp.packets = append(resp.packets, struct {
			header *MemcacheHeader
			key    []byte
			value  []byte
			extras []byte
		}{header, key, value, extras})
	}

	return resp, nil
}

// ParseRequest parses a Memcached request
func (p *MemcacheProtocol) ParseRequest(data []byte) (interface{}, error) {
	if len(data) < MemcacheHeaderSize {
		return nil, fmt.Errorf("insufficient data for request")
	}

	header, err := DecodeMemcacheHeader(data)
	if err != nil {
		return nil, err
	}

	if header.Magic != MemcacheMagicRequest {
		return nil, fmt.Errorf("invalid request magic: 0x%02x", header.Magic)
	}

	return header, nil
}

// SerializeResponse serializes a Memcached response
func (p *MemcacheProtocol) SerializeResponse(response interface{}) ([]byte, error) {
	switch resp := response.(type) {
	case *MemcacheHeader:
		return resp.Encode(), nil
	default:
		return nil, fmt.Errorf("unsupported response type: %T", response)
	}
}

func init() {
	RegisterProtocol(NewMemcacheProtocol())
}
