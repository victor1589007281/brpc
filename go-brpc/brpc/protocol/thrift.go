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

// Thrift protocol constants
const (
	ThriftVersionMask = 0xffff0000
	ThriftVersion1    = 0x80010000
	ThriftTypeMask    = 0x000000ff
)

// Thrift message types
type ThriftMessageType int8

const (
	ThriftCall      ThriftMessageType = 1
	ThriftReply     ThriftMessageType = 2
	ThriftException ThriftMessageType = 3
	ThriftOneway    ThriftMessageType = 4
)

// Thrift type IDs
type ThriftTypeID int8

const (
	ThriftTypeStop   ThriftTypeID = 0
	ThriftTypeVoid   ThriftTypeID = 1
	ThriftTypeBool   ThriftTypeID = 2
	ThriftTypeByte   ThriftTypeID = 3
	ThriftTypeI08    ThriftTypeID = 3
	ThriftTypeDouble ThriftTypeID = 4
	ThriftTypeI16    ThriftTypeID = 6
	ThriftTypeI32    ThriftTypeID = 8
	ThriftTypeI64    ThriftTypeID = 10
	ThriftTypeString ThriftTypeID = 11
	ThriftTypeUtf7   ThriftTypeID = 11
	ThriftTypeStruct ThriftTypeID = 12
	ThriftTypeMap    ThriftTypeID = 13
	ThriftTypeSet    ThriftTypeID = 14
	ThriftTypeList   ThriftTypeID = 15
	ThriftTypeUtf8   ThriftTypeID = 16
	ThriftTypeUtf16  ThriftTypeID = 17
)

// ThriftField represents a field in a Thrift struct
type ThriftField struct {
	Type  ThriftTypeID
	ID    int16
	Value interface{}
}

// ThriftStruct represents a Thrift struct
type ThriftStruct struct {
	Fields []ThriftField
}

// ThriftMessage represents a Thrift message header
type ThriftMessage struct {
	Version   int32
	Type      ThriftMessageType
	Name      string
	SeqID     int32
	FieldID   int16
	Body      []byte
}

// ThriftFramedMessage represents a framed Thrift message
type ThriftFramedMessage struct {
	FrameSize uint32
	Message   *ThriftMessage
	RawBody   []byte
}

// NewThriftFramedMessage creates a new ThriftFramedMessage
func NewThriftFramedMessage() *ThriftFramedMessage {
	return &ThriftFramedMessage{
		Message: &ThriftMessage{},
	}
}

// ThriftBinaryProtocol implements Thrift binary protocol encoding/decoding
type ThriftBinaryProtocol struct {
	strictRead  bool
	strictWrite bool
}

// NewThriftBinaryProtocol creates a new ThriftBinaryProtocol
func NewThriftBinaryProtocol(strictRead, strictWrite bool) *ThriftBinaryProtocol {
	return &ThriftBinaryProtocol{
		strictRead:  strictRead,
		strictWrite: strictWrite,
	}
}

// WriteMessageBegin writes the message header
func (p *ThriftBinaryProtocol) WriteMessageBegin(w io.Writer, name string, typeID ThriftMessageType, seqID int32) error {
	if p.strictWrite {
		version := ThriftVersion1 | int32(typeID)
		if err := binary.Write(w, binary.BigEndian, version); err != nil {
			return err
		}
		if err := p.WriteString(w, name); err != nil {
			return err
		}
		return binary.Write(w, binary.BigEndian, seqID)
	}
	
	// Non-strict mode
	if err := p.WriteString(w, name); err != nil {
		return err
	}
	if err := binary.Write(w, binary.BigEndian, int8(typeID)); err != nil {
		return err
	}
	return binary.Write(w, binary.BigEndian, seqID)
}

// ReadMessageBegin reads the message header
func (p *ThriftBinaryProtocol) ReadMessageBegin(r io.Reader) (name string, typeID ThriftMessageType, seqID int32, err error) {
	var size int32
	if err = binary.Read(r, binary.BigEndian, &size); err != nil {
		return
	}
	
	if size < 0 {
		// Strict mode - version included
		version := size & ThriftVersionMask
		if version != ThriftVersion1 {
			err = fmt.Errorf("bad thrift version: %x", version)
			return
		}
		typeID = ThriftMessageType(size & ThriftTypeMask)
		name, err = p.ReadString(r)
		if err != nil {
			return
		}
		err = binary.Read(r, binary.BigEndian, &seqID)
		return
	}
	
	// Non-strict mode - size is string length
	if p.strictRead {
		err = fmt.Errorf("missing version in ReadMessageBegin")
		return
	}
	
	nameBytes := make([]byte, size)
	if _, err = io.ReadFull(r, nameBytes); err != nil {
		return
	}
	name = string(nameBytes)
	
	var typeIDByte int8
	if err = binary.Read(r, binary.BigEndian, &typeIDByte); err != nil {
		return
	}
	typeID = ThriftMessageType(typeIDByte)
	
	err = binary.Read(r, binary.BigEndian, &seqID)
	return
}

// WriteMessageEnd writes the message end (no-op for binary protocol)
func (p *ThriftBinaryProtocol) WriteMessageEnd(w io.Writer) error {
	return nil
}

// ReadMessageEnd reads the message end (no-op for binary protocol)
func (p *ThriftBinaryProtocol) ReadMessageEnd(r io.Reader) error {
	return nil
}

// WriteStructBegin writes struct begin (no-op for binary protocol)
func (p *ThriftBinaryProtocol) WriteStructBegin(w io.Writer, name string) error {
	return nil
}

// WriteStructEnd writes struct end (no-op for binary protocol)
func (p *ThriftBinaryProtocol) WriteStructEnd(w io.Writer) error {
	return nil
}

// ReadStructBegin reads struct begin (no-op for binary protocol)
func (p *ThriftBinaryProtocol) ReadStructBegin(r io.Reader) (string, error) {
	return "", nil
}

// ReadStructEnd reads struct end (no-op for binary protocol)
func (p *ThriftBinaryProtocol) ReadStructEnd(r io.Reader) error {
	return nil
}

// WriteFieldBegin writes field begin
func (p *ThriftBinaryProtocol) WriteFieldBegin(w io.Writer, name string, typeID ThriftTypeID, id int16) error {
	if err := binary.Write(w, binary.BigEndian, int8(typeID)); err != nil {
		return err
	}
	return binary.Write(w, binary.BigEndian, id)
}

// WriteFieldEnd writes field end (no-op for binary protocol)
func (p *ThriftBinaryProtocol) WriteFieldEnd(w io.Writer) error {
	return nil
}

// WriteFieldStop writes the field stop marker
func (p *ThriftBinaryProtocol) WriteFieldStop(w io.Writer) error {
	return binary.Write(w, binary.BigEndian, int8(ThriftTypeStop))
}

// ReadFieldBegin reads field begin
func (p *ThriftBinaryProtocol) ReadFieldBegin(r io.Reader) (name string, typeID ThriftTypeID, id int16, err error) {
	var typeIDByte int8
	if err = binary.Read(r, binary.BigEndian, &typeIDByte); err != nil {
		return
	}
	typeID = ThriftTypeID(typeIDByte)
	
	if typeID != ThriftTypeStop {
		err = binary.Read(r, binary.BigEndian, &id)
	}
	return
}

// ReadFieldEnd reads field end (no-op for binary protocol)
func (p *ThriftBinaryProtocol) ReadFieldEnd(r io.Reader) error {
	return nil
}

// WriteBool writes a bool value
func (p *ThriftBinaryProtocol) WriteBool(w io.Writer, value bool) error {
	var b int8
	if value {
		b = 1
	}
	return binary.Write(w, binary.BigEndian, b)
}

// ReadBool reads a bool value
func (p *ThriftBinaryProtocol) ReadBool(r io.Reader) (bool, error) {
	var b int8
	err := binary.Read(r, binary.BigEndian, &b)
	return b != 0, err
}

// WriteByte writes a byte value
func (p *ThriftBinaryProtocol) WriteByte(w io.Writer, value int8) error {
	return binary.Write(w, binary.BigEndian, value)
}

// ReadByte reads a byte value
func (p *ThriftBinaryProtocol) ReadByte(r io.Reader) (int8, error) {
	var value int8
	err := binary.Read(r, binary.BigEndian, &value)
	return value, err
}

// WriteI16 writes an i16 value
func (p *ThriftBinaryProtocol) WriteI16(w io.Writer, value int16) error {
	return binary.Write(w, binary.BigEndian, value)
}

// ReadI16 reads an i16 value
func (p *ThriftBinaryProtocol) ReadI16(r io.Reader) (int16, error) {
	var value int16
	err := binary.Read(r, binary.BigEndian, &value)
	return value, err
}

// WriteI32 writes an i32 value
func (p *ThriftBinaryProtocol) WriteI32(w io.Writer, value int32) error {
	return binary.Write(w, binary.BigEndian, value)
}

// ReadI32 reads an i32 value
func (p *ThriftBinaryProtocol) ReadI32(r io.Reader) (int32, error) {
	var value int32
	err := binary.Read(r, binary.BigEndian, &value)
	return value, err
}

// WriteI64 writes an i64 value
func (p *ThriftBinaryProtocol) WriteI64(w io.Writer, value int64) error {
	return binary.Write(w, binary.BigEndian, value)
}

// ReadI64 reads an i64 value
func (p *ThriftBinaryProtocol) ReadI64(r io.Reader) (int64, error) {
	var value int64
	err := binary.Read(r, binary.BigEndian, &value)
	return value, err
}

// WriteDouble writes a double value
func (p *ThriftBinaryProtocol) WriteDouble(w io.Writer, value float64) error {
	return binary.Write(w, binary.BigEndian, value)
}

// ReadDouble reads a double value
func (p *ThriftBinaryProtocol) ReadDouble(r io.Reader) (float64, error) {
	var value float64
	err := binary.Read(r, binary.BigEndian, &value)
	return value, err
}

// WriteString writes a string value
func (p *ThriftBinaryProtocol) WriteString(w io.Writer, value string) error {
	if err := binary.Write(w, binary.BigEndian, int32(len(value))); err != nil {
		return err
	}
	_, err := w.Write([]byte(value))
	return err
}

// ReadString reads a string value
func (p *ThriftBinaryProtocol) ReadString(r io.Reader) (string, error) {
	var length int32
	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return "", err
	}
	if length < 0 {
		return "", fmt.Errorf("negative string length: %d", length)
	}
	if length == 0 {
		return "", nil
	}
	buf := make([]byte, length)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", err
	}
	return string(buf), nil
}

// WriteBinary writes a binary value
func (p *ThriftBinaryProtocol) WriteBinary(w io.Writer, value []byte) error {
	if err := binary.Write(w, binary.BigEndian, int32(len(value))); err != nil {
		return err
	}
	_, err := w.Write(value)
	return err
}

// ReadBinary reads a binary value
func (p *ThriftBinaryProtocol) ReadBinary(r io.Reader) ([]byte, error) {
	var length int32
	if err := binary.Read(r, binary.BigEndian, &length); err != nil {
		return nil, err
	}
	if length < 0 {
		return nil, fmt.Errorf("negative binary length: %d", length)
	}
	if length == 0 {
		return []byte{}, nil
	}
	buf := make([]byte, length)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// WriteMapBegin writes map begin
func (p *ThriftBinaryProtocol) WriteMapBegin(w io.Writer, keyType, valueType ThriftTypeID, size int) error {
	if err := binary.Write(w, binary.BigEndian, int8(keyType)); err != nil {
		return err
	}
	if err := binary.Write(w, binary.BigEndian, int8(valueType)); err != nil {
		return err
	}
	return binary.Write(w, binary.BigEndian, int32(size))
}

// ReadMapBegin reads map begin
func (p *ThriftBinaryProtocol) ReadMapBegin(r io.Reader) (keyType, valueType ThriftTypeID, size int, err error) {
	var kt, vt int8
	var s int32
	if err = binary.Read(r, binary.BigEndian, &kt); err != nil {
		return
	}
	if err = binary.Read(r, binary.BigEndian, &vt); err != nil {
		return
	}
	if err = binary.Read(r, binary.BigEndian, &s); err != nil {
		return
	}
	keyType = ThriftTypeID(kt)
	valueType = ThriftTypeID(vt)
	size = int(s)
	return
}

// WriteMapEnd writes map end (no-op for binary protocol)
func (p *ThriftBinaryProtocol) WriteMapEnd(w io.Writer) error {
	return nil
}

// ReadMapEnd reads map end (no-op for binary protocol)
func (p *ThriftBinaryProtocol) ReadMapEnd(r io.Reader) error {
	return nil
}

// WriteListBegin writes list begin
func (p *ThriftBinaryProtocol) WriteListBegin(w io.Writer, elemType ThriftTypeID, size int) error {
	if err := binary.Write(w, binary.BigEndian, int8(elemType)); err != nil {
		return err
	}
	return binary.Write(w, binary.BigEndian, int32(size))
}

// ReadListBegin reads list begin
func (p *ThriftBinaryProtocol) ReadListBegin(r io.Reader) (elemType ThriftTypeID, size int, err error) {
	var et int8
	var s int32
	if err = binary.Read(r, binary.BigEndian, &et); err != nil {
		return
	}
	if err = binary.Read(r, binary.BigEndian, &s); err != nil {
		return
	}
	elemType = ThriftTypeID(et)
	size = int(s)
	return
}

// WriteListEnd writes list end (no-op for binary protocol)
func (p *ThriftBinaryProtocol) WriteListEnd(w io.Writer) error {
	return nil
}

// ReadListEnd reads list end (no-op for binary protocol)
func (p *ThriftBinaryProtocol) ReadListEnd(r io.Reader) error {
	return nil
}

// WriteSetBegin writes set begin (same as list)
func (p *ThriftBinaryProtocol) WriteSetBegin(w io.Writer, elemType ThriftTypeID, size int) error {
	return p.WriteListBegin(w, elemType, size)
}

// ReadSetBegin reads set begin (same as list)
func (p *ThriftBinaryProtocol) ReadSetBegin(r io.Reader) (elemType ThriftTypeID, size int, err error) {
	return p.ReadListBegin(r)
}

// WriteSetEnd writes set end (no-op for binary protocol)
func (p *ThriftBinaryProtocol) WriteSetEnd(w io.Writer) error {
	return nil
}

// ReadSetEnd reads set end (no-op for binary protocol)
func (p *ThriftBinaryProtocol) ReadSetEnd(r io.Reader) error {
	return nil
}

// ThriftRequest represents a Thrift RPC request
type ThriftRequest struct {
	MethodName string
	SeqID      int32
	Args       *ThriftStruct
	RawArgs    []byte
}

// NewThriftRequest creates a new ThriftRequest
func NewThriftRequest() *ThriftRequest {
	return &ThriftRequest{
		Args: &ThriftStruct{},
	}
}

// ThriftResponse represents a Thrift RPC response
type ThriftResponse struct {
	MethodName string
	SeqID      int32
	IsException bool
	Result     *ThriftStruct
	RawResult  []byte
}

// NewThriftResponse creates a new ThriftResponse
func NewThriftResponse() *ThriftResponse {
	return &ThriftResponse{
		Result: &ThriftStruct{},
	}
}

// ThriftServiceHandler handles Thrift service requests
type ThriftServiceHandler interface {
	// Process processes a Thrift request and returns a response
	Process(methodName string, seqID int32, args []byte) ([]byte, error)
}

// ThriftService represents a Thrift service
type ThriftService struct {
	name     string
	handlers map[string]ThriftMethodHandler
}

// ThriftMethodHandler handles a specific Thrift method
type ThriftMethodHandler func(args []byte) ([]byte, error)

// NewThriftService creates a new ThriftService
func NewThriftService(name string) *ThriftService {
	return &ThriftService{
		name:     name,
		handlers: make(map[string]ThriftMethodHandler),
	}
}

// RegisterMethod registers a method handler
func (s *ThriftService) RegisterMethod(name string, handler ThriftMethodHandler) {
	s.handlers[name] = handler
}

// Process implements ThriftServiceHandler
func (s *ThriftService) Process(methodName string, seqID int32, args []byte) ([]byte, error) {
	handler, ok := s.handlers[methodName]
	if !ok {
		return nil, fmt.Errorf("unknown method: %s", methodName)
	}
	return handler(args)
}

// ThriftProtocol implements the Thrift binary framed protocol
type ThriftProtocol struct {
	BaseProtocol
	binaryProto *ThriftBinaryProtocol
}

// NewThriftProtocol creates a new ThriftProtocol
func NewThriftProtocol() *ThriftProtocol {
	return &ThriftProtocol{
		BaseProtocol: BaseProtocol{
			name:       "thrift",
			clientOnly: false,
		},
		binaryProto: NewThriftBinaryProtocol(false, true),
	}
}

// Name returns the protocol name
func (p *ThriftProtocol) Name() string {
	return "thrift"
}

// SerializeRequest serializes a Thrift request
func (p *ThriftProtocol) SerializeRequest(request interface{}) ([]byte, error) {
	switch req := request.(type) {
	case *ThriftRequest:
		return p.serializeThriftRequest(req)
	case *ThriftFramedMessage:
		return p.serializeFramedMessage(req)
	default:
		return nil, fmt.Errorf("unsupported request type: %T", request)
	}
}

func (p *ThriftProtocol) serializeThriftRequest(req *ThriftRequest) ([]byte, error) {
	var msgBuf bytes.Buffer
	
	// Write message header
	if err := p.binaryProto.WriteMessageBegin(&msgBuf, req.MethodName, ThriftCall, req.SeqID); err != nil {
		return nil, err
	}
	
	// Write args
	if len(req.RawArgs) > 0 {
		msgBuf.Write(req.RawArgs)
	}
	
	// Write message end
	if err := p.binaryProto.WriteMessageEnd(&msgBuf); err != nil {
		return nil, err
	}
	
	// Create framed message
	msgData := msgBuf.Bytes()
	var frameBuf bytes.Buffer
	if err := binary.Write(&frameBuf, binary.BigEndian, uint32(len(msgData))); err != nil {
		return nil, err
	}
	frameBuf.Write(msgData)
	
	return frameBuf.Bytes(), nil
}

func (p *ThriftProtocol) serializeFramedMessage(msg *ThriftFramedMessage) ([]byte, error) {
	var buf bytes.Buffer
	
	// Frame size will be calculated later
	if err := binary.Write(&buf, binary.BigEndian, uint32(0)); err != nil {
		return nil, err
	}
	
	// Write message header
	if msg.Message != nil {
		if err := p.binaryProto.WriteMessageBegin(&buf, msg.Message.Name, msg.Message.Type, msg.Message.SeqID); err != nil {
			return nil, err
		}
	}
	
	// Write body
	if len(msg.RawBody) > 0 {
		buf.Write(msg.RawBody)
	}
	
	// Update frame size
	data := buf.Bytes()
	frameSize := uint32(len(data) - 4)
	binary.BigEndian.PutUint32(data[0:4], frameSize)
	
	return data, nil
}

// ParseResponse parses a Thrift response
func (p *ThriftProtocol) ParseResponse(data []byte) (interface{}, error) {
	if len(data) < 4 {
		return nil, fmt.Errorf("insufficient data for frame size")
	}
	
	frameSize := binary.BigEndian.Uint32(data[0:4])
	if len(data) < int(4+frameSize) {
		return nil, fmt.Errorf("insufficient data for frame body")
	}
	
	reader := bytes.NewReader(data[4 : 4+frameSize])
	
	name, typeID, seqID, err := p.binaryProto.ReadMessageBegin(reader)
	if err != nil {
		return nil, err
	}
	
	// Read remaining as body
	remaining := make([]byte, reader.Len())
	reader.Read(remaining)
	
	resp := NewThriftResponse()
	resp.MethodName = name
	resp.SeqID = seqID
	resp.IsException = typeID == ThriftException
	resp.RawResult = remaining
	
	return resp, nil
}

// ParseRequest parses a Thrift request
func (p *ThriftProtocol) ParseRequest(data []byte) (interface{}, error) {
	if len(data) < 4 {
		return nil, fmt.Errorf("insufficient data for frame size")
	}
	
	frameSize := binary.BigEndian.Uint32(data[0:4])
	if len(data) < int(4+frameSize) {
		return nil, fmt.Errorf("insufficient data for frame body")
	}
	
	reader := bytes.NewReader(data[4 : 4+frameSize])
	
	name, typeID, seqID, err := p.binaryProto.ReadMessageBegin(reader)
	if err != nil {
		return nil, err
	}
	
	if typeID != ThriftCall && typeID != ThriftOneway {
		return nil, fmt.Errorf("unexpected message type: %d", typeID)
	}
	
	// Read remaining as args
	remaining := make([]byte, reader.Len())
	reader.Read(remaining)
	
	req := NewThriftRequest()
	req.MethodName = name
	req.SeqID = seqID
	req.RawArgs = remaining
	
	return req, nil
}

// SerializeResponse serializes a Thrift response
func (p *ThriftProtocol) SerializeResponse(response interface{}) ([]byte, error) {
	switch resp := response.(type) {
	case *ThriftResponse:
		return p.serializeThriftResponse(resp)
	case *ThriftFramedMessage:
		return p.serializeFramedMessage(resp)
	default:
		return nil, fmt.Errorf("unsupported response type: %T", response)
	}
}

func (p *ThriftProtocol) serializeThriftResponse(resp *ThriftResponse) ([]byte, error) {
	var msgBuf bytes.Buffer
	
	msgType := ThriftReply
	if resp.IsException {
		msgType = ThriftException
	}
	
	// Write message header
	if err := p.binaryProto.WriteMessageBegin(&msgBuf, resp.MethodName, msgType, resp.SeqID); err != nil {
		return nil, err
	}
	
	// Write result
	if len(resp.RawResult) > 0 {
		msgBuf.Write(resp.RawResult)
	}
	
	// Write message end
	if err := p.binaryProto.WriteMessageEnd(&msgBuf); err != nil {
		return nil, err
	}
	
	// Create framed message
	msgData := msgBuf.Bytes()
	var frameBuf bytes.Buffer
	if err := binary.Write(&frameBuf, binary.BigEndian, uint32(len(msgData))); err != nil {
		return nil, err
	}
	frameBuf.Write(msgData)
	
	return frameBuf.Bytes(), nil
}

// ReadFramedMessage reads a framed Thrift message from a reader
func ReadFramedMessage(r io.Reader) (*ThriftFramedMessage, error) {
	var frameSize uint32
	if err := binary.Read(r, binary.BigEndian, &frameSize); err != nil {
		return nil, err
	}
	
	if frameSize > 16*1024*1024 { // 16MB limit
		return nil, fmt.Errorf("frame size too large: %d", frameSize)
	}
	
	data := make([]byte, frameSize)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, err
	}
	
	msg := NewThriftFramedMessage()
	msg.FrameSize = frameSize
	msg.RawBody = data
	
	// Parse message header
	proto := NewThriftBinaryProtocol(false, true)
	reader := bytes.NewReader(data)
	
	name, typeID, seqID, err := proto.ReadMessageBegin(reader)
	if err != nil {
		return nil, err
	}
	
	msg.Message.Name = name
	msg.Message.Type = typeID
	msg.Message.SeqID = seqID
	
	return msg, nil
}

// WriteFramedMessage writes a framed Thrift message to a writer
func WriteFramedMessage(w io.Writer, msg *ThriftFramedMessage) error {
	// Calculate frame size
	var bodyBuf bytes.Buffer
	proto := NewThriftBinaryProtocol(false, true)
	
	if err := proto.WriteMessageBegin(&bodyBuf, msg.Message.Name, msg.Message.Type, msg.Message.SeqID); err != nil {
		return err
	}
	
	if len(msg.RawBody) > 0 {
		bodyBuf.Write(msg.RawBody)
	}
	
	body := bodyBuf.Bytes()
	
	// Write frame size
	if err := binary.Write(w, binary.BigEndian, uint32(len(body))); err != nil {
		return err
	}
	
	// Write body
	_, err := w.Write(body)
	return err
}

func init() {
	RegisterProtocol(NewThriftProtocol())
}
