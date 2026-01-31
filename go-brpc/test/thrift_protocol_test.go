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

	"github.com/apache/brpc/go-brpc/brpc/protocol"
)

func TestThriftBinaryProtocolWriteReadBool(t *testing.T) {
	proto := protocol.NewThriftBinaryProtocol(false, true)
	var buf bytes.Buffer

	// Write true
	if err := proto.WriteBool(&buf, true); err != nil {
		t.Fatalf("WriteBool failed: %v", err)
	}

	// Write false
	if err := proto.WriteBool(&buf, false); err != nil {
		t.Fatalf("WriteBool failed: %v", err)
	}

	reader := bytes.NewReader(buf.Bytes())

	// Read true
	val, err := proto.ReadBool(reader)
	if err != nil {
		t.Fatalf("ReadBool failed: %v", err)
	}
	if !val {
		t.Error("Expected true")
	}

	// Read false
	val, err = proto.ReadBool(reader)
	if err != nil {
		t.Fatalf("ReadBool failed: %v", err)
	}
	if val {
		t.Error("Expected false")
	}
}

func TestThriftBinaryProtocolWriteReadI32(t *testing.T) {
	proto := protocol.NewThriftBinaryProtocol(false, true)
	var buf bytes.Buffer

	testValues := []int32{0, 1, -1, 12345, -12345, 2147483647, -2147483648}

	for _, v := range testValues {
		if err := proto.WriteI32(&buf, v); err != nil {
			t.Fatalf("WriteI32 failed: %v", err)
		}
	}

	reader := bytes.NewReader(buf.Bytes())

	for _, expected := range testValues {
		val, err := proto.ReadI32(reader)
		if err != nil {
			t.Fatalf("ReadI32 failed: %v", err)
		}
		if val != expected {
			t.Errorf("Expected %d, got %d", expected, val)
		}
	}
}

func TestThriftBinaryProtocolWriteReadI64(t *testing.T) {
	proto := protocol.NewThriftBinaryProtocol(false, true)
	var buf bytes.Buffer

	testValues := []int64{0, 1, -1, 9223372036854775807, -9223372036854775808}

	for _, v := range testValues {
		if err := proto.WriteI64(&buf, v); err != nil {
			t.Fatalf("WriteI64 failed: %v", err)
		}
	}

	reader := bytes.NewReader(buf.Bytes())

	for _, expected := range testValues {
		val, err := proto.ReadI64(reader)
		if err != nil {
			t.Fatalf("ReadI64 failed: %v", err)
		}
		if val != expected {
			t.Errorf("Expected %d, got %d", expected, val)
		}
	}
}

func TestThriftBinaryProtocolWriteReadDouble(t *testing.T) {
	proto := protocol.NewThriftBinaryProtocol(false, true)
	var buf bytes.Buffer

	testValues := []float64{0.0, 1.0, -1.0, 3.14159, -3.14159}

	for _, v := range testValues {
		if err := proto.WriteDouble(&buf, v); err != nil {
			t.Fatalf("WriteDouble failed: %v", err)
		}
	}

	reader := bytes.NewReader(buf.Bytes())

	for _, expected := range testValues {
		val, err := proto.ReadDouble(reader)
		if err != nil {
			t.Fatalf("ReadDouble failed: %v", err)
		}
		if val != expected {
			t.Errorf("Expected %f, got %f", expected, val)
		}
	}
}

func TestThriftBinaryProtocolWriteReadString(t *testing.T) {
	proto := protocol.NewThriftBinaryProtocol(false, true)
	var buf bytes.Buffer

	testValues := []string{"", "hello", "hello world", "你好世界"}

	for _, v := range testValues {
		if err := proto.WriteString(&buf, v); err != nil {
			t.Fatalf("WriteString failed: %v", err)
		}
	}

	reader := bytes.NewReader(buf.Bytes())

	for _, expected := range testValues {
		val, err := proto.ReadString(reader)
		if err != nil {
			t.Fatalf("ReadString failed: %v", err)
		}
		if val != expected {
			t.Errorf("Expected %q, got %q", expected, val)
		}
	}
}

func TestThriftBinaryProtocolWriteReadBinary(t *testing.T) {
	proto := protocol.NewThriftBinaryProtocol(false, true)
	var buf bytes.Buffer

	testValues := [][]byte{{}, {0x00}, {0x01, 0x02, 0x03}, {0xff, 0xfe, 0xfd}}

	for _, v := range testValues {
		if err := proto.WriteBinary(&buf, v); err != nil {
			t.Fatalf("WriteBinary failed: %v", err)
		}
	}

	reader := bytes.NewReader(buf.Bytes())

	for _, expected := range testValues {
		val, err := proto.ReadBinary(reader)
		if err != nil {
			t.Fatalf("ReadBinary failed: %v", err)
		}
		if !bytes.Equal(val, expected) {
			t.Errorf("Expected %v, got %v", expected, val)
		}
	}
}

func TestThriftBinaryProtocolMessageBeginEnd(t *testing.T) {
	proto := protocol.NewThriftBinaryProtocol(false, true)
	var buf bytes.Buffer

	// Write message begin
	if err := proto.WriteMessageBegin(&buf, "testMethod", protocol.ThriftCall, 12345); err != nil {
		t.Fatalf("WriteMessageBegin failed: %v", err)
	}

	if err := proto.WriteMessageEnd(&buf); err != nil {
		t.Fatalf("WriteMessageEnd failed: %v", err)
	}

	reader := bytes.NewReader(buf.Bytes())

	name, typeID, seqID, err := proto.ReadMessageBegin(reader)
	if err != nil {
		t.Fatalf("ReadMessageBegin failed: %v", err)
	}

	if name != "testMethod" {
		t.Errorf("Expected method name 'testMethod', got %q", name)
	}

	if typeID != protocol.ThriftCall {
		t.Errorf("Expected ThriftCall type, got %d", typeID)
	}

	if seqID != 12345 {
		t.Errorf("Expected seqID 12345, got %d", seqID)
	}

	if err := proto.ReadMessageEnd(reader); err != nil {
		t.Fatalf("ReadMessageEnd failed: %v", err)
	}
}

func TestThriftBinaryProtocolFieldBeginEnd(t *testing.T) {
	proto := protocol.NewThriftBinaryProtocol(false, true)
	var buf bytes.Buffer

	// Write field
	if err := proto.WriteFieldBegin(&buf, "testField", protocol.ThriftTypeI32, 1); err != nil {
		t.Fatalf("WriteFieldBegin failed: %v", err)
	}

	if err := proto.WriteI32(&buf, 42); err != nil {
		t.Fatalf("WriteI32 failed: %v", err)
	}

	if err := proto.WriteFieldEnd(&buf); err != nil {
		t.Fatalf("WriteFieldEnd failed: %v", err)
	}

	// Write field stop
	if err := proto.WriteFieldStop(&buf); err != nil {
		t.Fatalf("WriteFieldStop failed: %v", err)
	}

	reader := bytes.NewReader(buf.Bytes())

	// Read field
	_, typeID, id, err := proto.ReadFieldBegin(reader)
	if err != nil {
		t.Fatalf("ReadFieldBegin failed: %v", err)
	}

	if typeID != protocol.ThriftTypeI32 {
		t.Errorf("Expected ThriftTypeI32, got %d", typeID)
	}

	if id != 1 {
		t.Errorf("Expected field ID 1, got %d", id)
	}

	val, err := proto.ReadI32(reader)
	if err != nil {
		t.Fatalf("ReadI32 failed: %v", err)
	}

	if val != 42 {
		t.Errorf("Expected 42, got %d", val)
	}

	if err := proto.ReadFieldEnd(reader); err != nil {
		t.Fatalf("ReadFieldEnd failed: %v", err)
	}

	// Read field stop
	_, typeID, _, err = proto.ReadFieldBegin(reader)
	if err != nil {
		t.Fatalf("ReadFieldBegin (stop) failed: %v", err)
	}

	if typeID != protocol.ThriftTypeStop {
		t.Errorf("Expected ThriftTypeStop, got %d", typeID)
	}
}

func TestThriftBinaryProtocolList(t *testing.T) {
	proto := protocol.NewThriftBinaryProtocol(false, true)
	var buf bytes.Buffer

	// Write list
	if err := proto.WriteListBegin(&buf, protocol.ThriftTypeI32, 3); err != nil {
		t.Fatalf("WriteListBegin failed: %v", err)
	}

	for i := 0; i < 3; i++ {
		if err := proto.WriteI32(&buf, int32(i)); err != nil {
			t.Fatalf("WriteI32 failed: %v", err)
		}
	}

	if err := proto.WriteListEnd(&buf); err != nil {
		t.Fatalf("WriteListEnd failed: %v", err)
	}

	reader := bytes.NewReader(buf.Bytes())

	elemType, size, err := proto.ReadListBegin(reader)
	if err != nil {
		t.Fatalf("ReadListBegin failed: %v", err)
	}

	if elemType != protocol.ThriftTypeI32 {
		t.Errorf("Expected ThriftTypeI32, got %d", elemType)
	}

	if size != 3 {
		t.Errorf("Expected size 3, got %d", size)
	}

	for i := 0; i < size; i++ {
		val, err := proto.ReadI32(reader)
		if err != nil {
			t.Fatalf("ReadI32 failed: %v", err)
		}
		if val != int32(i) {
			t.Errorf("Expected %d, got %d", i, val)
		}
	}

	if err := proto.ReadListEnd(reader); err != nil {
		t.Fatalf("ReadListEnd failed: %v", err)
	}
}

func TestThriftBinaryProtocolMap(t *testing.T) {
	proto := protocol.NewThriftBinaryProtocol(false, true)
	var buf bytes.Buffer

	// Write map
	if err := proto.WriteMapBegin(&buf, protocol.ThriftTypeString, protocol.ThriftTypeI32, 2); err != nil {
		t.Fatalf("WriteMapBegin failed: %v", err)
	}

	testData := map[string]int32{"key1": 100, "key2": 200}
	for k, v := range testData {
		if err := proto.WriteString(&buf, k); err != nil {
			t.Fatalf("WriteString failed: %v", err)
		}
		if err := proto.WriteI32(&buf, v); err != nil {
			t.Fatalf("WriteI32 failed: %v", err)
		}
	}

	if err := proto.WriteMapEnd(&buf); err != nil {
		t.Fatalf("WriteMapEnd failed: %v", err)
	}

	reader := bytes.NewReader(buf.Bytes())

	keyType, valueType, size, err := proto.ReadMapBegin(reader)
	if err != nil {
		t.Fatalf("ReadMapBegin failed: %v", err)
	}

	if keyType != protocol.ThriftTypeString {
		t.Errorf("Expected key type ThriftTypeString, got %d", keyType)
	}

	if valueType != protocol.ThriftTypeI32 {
		t.Errorf("Expected value type ThriftTypeI32, got %d", valueType)
	}

	if size != 2 {
		t.Errorf("Expected size 2, got %d", size)
	}

	for i := 0; i < size; i++ {
		k, err := proto.ReadString(reader)
		if err != nil {
			t.Fatalf("ReadString failed: %v", err)
		}
		v, err := proto.ReadI32(reader)
		if err != nil {
			t.Fatalf("ReadI32 failed: %v", err)
		}

		expected, ok := testData[k]
		if !ok {
			t.Errorf("Unexpected key: %s", k)
		}
		if v != expected {
			t.Errorf("Expected value %d for key %s, got %d", expected, k, v)
		}
	}

	if err := proto.ReadMapEnd(reader); err != nil {
		t.Fatalf("ReadMapEnd failed: %v", err)
	}
}

func TestThriftProtocolSerializeParseRequest(t *testing.T) {
	proto := protocol.NewThriftProtocol()

	req := protocol.NewThriftRequest()
	req.MethodName = "testMethod"
	req.SeqID = 12345
	req.RawArgs = []byte{0x01, 0x02, 0x03}

	data, err := proto.SerializeRequest(req)
	if err != nil {
		t.Fatalf("SerializeRequest failed: %v", err)
	}

	if len(data) == 0 {
		t.Error("Serialized data should not be empty")
	}

	parsedReq, err := proto.ParseRequest(data)
	if err != nil {
		t.Fatalf("ParseRequest failed: %v", err)
	}

	parsed, ok := parsedReq.(*protocol.ThriftRequest)
	if !ok {
		t.Fatal("Expected *ThriftRequest")
	}

	if parsed.MethodName != req.MethodName {
		t.Errorf("Expected method name %q, got %q", req.MethodName, parsed.MethodName)
	}

	if parsed.SeqID != req.SeqID {
		t.Errorf("Expected seqID %d, got %d", req.SeqID, parsed.SeqID)
	}
}

func TestThriftProtocolSerializeParseResponse(t *testing.T) {
	proto := protocol.NewThriftProtocol()

	resp := protocol.NewThriftResponse()
	resp.MethodName = "testMethod"
	resp.SeqID = 12345
	resp.RawResult = []byte{0x01, 0x02, 0x03}

	data, err := proto.SerializeResponse(resp)
	if err != nil {
		t.Fatalf("SerializeResponse failed: %v", err)
	}

	if len(data) == 0 {
		t.Error("Serialized data should not be empty")
	}

	parsedResp, err := proto.ParseResponse(data)
	if err != nil {
		t.Fatalf("ParseResponse failed: %v", err)
	}

	parsed, ok := parsedResp.(*protocol.ThriftResponse)
	if !ok {
		t.Fatal("Expected *ThriftResponse")
	}

	if parsed.MethodName != resp.MethodName {
		t.Errorf("Expected method name %q, got %q", resp.MethodName, parsed.MethodName)
	}

	if parsed.SeqID != resp.SeqID {
		t.Errorf("Expected seqID %d, got %d", resp.SeqID, parsed.SeqID)
	}

	if parsed.IsException {
		t.Error("Expected non-exception response")
	}
}

func TestThriftProtocolExceptionResponse(t *testing.T) {
	proto := protocol.NewThriftProtocol()

	resp := protocol.NewThriftResponse()
	resp.MethodName = "testMethod"
	resp.SeqID = 12345
	resp.IsException = true
	resp.RawResult = []byte{0x01, 0x02, 0x03}

	data, err := proto.SerializeResponse(resp)
	if err != nil {
		t.Fatalf("SerializeResponse failed: %v", err)
	}

	parsedResp, err := proto.ParseResponse(data)
	if err != nil {
		t.Fatalf("ParseResponse failed: %v", err)
	}

	parsed := parsedResp.(*protocol.ThriftResponse)

	if !parsed.IsException {
		t.Error("Expected exception response")
	}
}

func TestThriftService(t *testing.T) {
	service := protocol.NewThriftService("TestService")

	service.RegisterMethod("echo", func(args []byte) ([]byte, error) {
		return args, nil
	})

	result, err := service.Process("echo", 1, []byte("hello"))
	if err != nil {
		t.Fatalf("Process failed: %v", err)
	}

	if string(result) != "hello" {
		t.Errorf("Expected 'hello', got %q", string(result))
	}

	_, err = service.Process("unknown", 1, nil)
	if err == nil {
		t.Error("Expected error for unknown method")
	}
}

func TestThriftFramedMessage(t *testing.T) {
	msg := protocol.NewThriftFramedMessage()
	msg.Message.Name = "testMethod"
	msg.Message.Type = protocol.ThriftCall
	msg.Message.SeqID = 12345
	msg.RawBody = []byte{0x01, 0x02, 0x03}

	var buf bytes.Buffer
	if err := protocol.WriteFramedMessage(&buf, msg); err != nil {
		t.Fatalf("WriteFramedMessage failed: %v", err)
	}

	reader := bytes.NewReader(buf.Bytes())
	readMsg, err := protocol.ReadFramedMessage(reader)
	if err != nil {
		t.Fatalf("ReadFramedMessage failed: %v", err)
	}

	if readMsg.Message.Name != msg.Message.Name {
		t.Errorf("Expected name %q, got %q", msg.Message.Name, readMsg.Message.Name)
	}

	if readMsg.Message.Type != msg.Message.Type {
		t.Errorf("Expected type %d, got %d", msg.Message.Type, readMsg.Message.Type)
	}

	if readMsg.Message.SeqID != msg.Message.SeqID {
		t.Errorf("Expected seqID %d, got %d", msg.Message.SeqID, readMsg.Message.SeqID)
	}
}

func TestThriftProtocolName(t *testing.T) {
	proto := protocol.NewThriftProtocol()

	if proto.Name() != "thrift" {
		t.Errorf("Expected name 'thrift', got %q", proto.Name())
	}
}
