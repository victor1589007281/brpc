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

func TestRedisRequestAddCommand(t *testing.T) {
	req := protocol.NewRedisRequest()

	ok := req.AddCommand("GET", "key1")
	if !ok {
		t.Error("AddCommand should return true")
	}

	ok = req.AddCommand("SET", "key2", "value2")
	if !ok {
		t.Error("AddCommand should return true")
	}

	if req.CommandSize() != 2 {
		t.Errorf("Expected 2 commands, got %d", req.CommandSize())
	}

	if req.HasError() {
		t.Error("Should not have error")
	}
}

func TestRedisRequestSerialize(t *testing.T) {
	req := protocol.NewRedisRequest()
	req.AddCommand("PING")

	data, err := req.Bytes()
	if err != nil {
		t.Fatalf("Bytes failed: %v", err)
	}

	expected := "*1\r\n$4\r\nPING\r\n"
	if string(data) != expected {
		t.Errorf("Expected %q, got %q", expected, string(data))
	}
}

func TestRedisRequestSerializeMultiple(t *testing.T) {
	req := protocol.NewRedisRequest()
	req.AddCommand("SET", "key", "value")

	data, err := req.Bytes()
	if err != nil {
		t.Fatalf("Bytes failed: %v", err)
	}

	expected := "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n"
	if string(data) != expected {
		t.Errorf("Expected %q, got %q", expected, string(data))
	}
}

func TestRedisParserSimpleString(t *testing.T) {
	data := "+OK\r\n"
	parser := protocol.NewRedisParser(bytes.NewReader([]byte(data)))

	reply, err := parser.Parse()
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	if reply.Type != protocol.RedisReplyStatus {
		t.Errorf("Expected RedisReplyStatus, got %v", reply.Type)
	}

	if reply.Str != "OK" {
		t.Errorf("Expected 'OK', got '%s'", reply.Str)
	}
}

func TestRedisParserError(t *testing.T) {
	data := "-ERR unknown command\r\n"
	parser := protocol.NewRedisParser(bytes.NewReader([]byte(data)))

	reply, err := parser.Parse()
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	if reply.Type != protocol.RedisReplyError {
		t.Errorf("Expected RedisReplyError, got %v", reply.Type)
	}

	if !reply.IsError() {
		t.Error("IsError should return true")
	}
}

func TestRedisParserInteger(t *testing.T) {
	data := ":42\r\n"
	parser := protocol.NewRedisParser(bytes.NewReader([]byte(data)))

	reply, err := parser.Parse()
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	if reply.Type != protocol.RedisReplyInteger {
		t.Errorf("Expected RedisReplyInteger, got %v", reply.Type)
	}

	if reply.Integer != 42 {
		t.Errorf("Expected 42, got %d", reply.Integer)
	}
}

func TestRedisParserBulkString(t *testing.T) {
	data := "$5\r\nhello\r\n"
	parser := protocol.NewRedisParser(bytes.NewReader([]byte(data)))

	reply, err := parser.Parse()
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	if reply.Type != protocol.RedisReplyString {
		t.Errorf("Expected RedisReplyString, got %v", reply.Type)
	}

	if reply.Str != "hello" {
		t.Errorf("Expected 'hello', got '%s'", reply.Str)
	}
}

func TestRedisParserNilBulkString(t *testing.T) {
	data := "$-1\r\n"
	parser := protocol.NewRedisParser(bytes.NewReader([]byte(data)))

	reply, err := parser.Parse()
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	if reply.Type != protocol.RedisReplyNil {
		t.Errorf("Expected RedisReplyNil, got %v", reply.Type)
	}

	if !reply.IsNil() {
		t.Error("IsNil should return true")
	}
}

func TestRedisParserArray(t *testing.T) {
	data := "*3\r\n$3\r\nfoo\r\n$3\r\nbar\r\n:123\r\n"
	parser := protocol.NewRedisParser(bytes.NewReader([]byte(data)))

	reply, err := parser.Parse()
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	if reply.Type != protocol.RedisReplyArray {
		t.Errorf("Expected RedisReplyArray, got %v", reply.Type)
	}

	if len(reply.Array) != 3 {
		t.Errorf("Expected 3 elements, got %d", len(reply.Array))
	}

	if reply.Array[0].Str != "foo" {
		t.Errorf("Expected 'foo', got '%s'", reply.Array[0].Str)
	}

	if reply.Array[1].Str != "bar" {
		t.Errorf("Expected 'bar', got '%s'", reply.Array[1].Str)
	}

	if reply.Array[2].Integer != 123 {
		t.Errorf("Expected 123, got %d", reply.Array[2].Integer)
	}
}

func TestRedisReplyString(t *testing.T) {
	reply := &protocol.RedisReply{
		Type: protocol.RedisReplyStatus,
		Str:  "OK",
	}

	if reply.String() != "OK" {
		t.Errorf("Expected 'OK', got '%s'", reply.String())
	}

	reply2 := &protocol.RedisReply{
		Type:    protocol.RedisReplyInteger,
		Integer: 42,
	}

	if reply2.String() != "42" {
		t.Errorf("Expected '42', got '%s'", reply2.String())
	}

	reply3 := &protocol.RedisReply{
		Type: protocol.RedisReplyNil,
	}

	if reply3.String() != "(nil)" {
		t.Errorf("Expected '(nil)', got '%s'", reply3.String())
	}
}

func TestRedisResponse(t *testing.T) {
	resp := protocol.NewRedisResponse()

	if resp.ReplySize() != 0 {
		t.Error("Expected 0 replies initially")
	}

	reply := &protocol.RedisReply{
		Type: protocol.RedisReplyStatus,
		Str:  "OK",
	}
	resp.AddReply(reply)

	if resp.ReplySize() != 1 {
		t.Errorf("Expected 1 reply, got %d", resp.ReplySize())
	}

	if resp.Reply(0).Str != "OK" {
		t.Errorf("Expected 'OK', got '%s'", resp.Reply(0).Str)
	}

	// Out of bounds should return nil reply
	if !resp.Reply(10).IsNil() {
		t.Error("Out of bounds reply should be nil")
	}

	resp.Clear()
	if resp.ReplySize() != 0 {
		t.Error("Expected 0 replies after clear")
	}
}

func TestRedisService(t *testing.T) {
	service := protocol.NewRedisService()

	handler := &testRedisHandler{}
	ok := service.AddCommandHandler("PING", handler)
	if !ok {
		t.Error("AddCommandHandler should return true")
	}

	found := service.FindCommandHandler("PING")
	if found == nil {
		t.Error("Should find PING handler")
	}

	found = service.FindCommandHandler("ping") // Should be case insensitive
	if found == nil {
		t.Error("Should find ping handler (case insensitive)")
	}

	found = service.FindCommandHandler("UNKNOWN")
	if found != nil {
		t.Error("Should not find UNKNOWN handler")
	}
}

type testRedisHandler struct{}

func (h *testRedisHandler) Run(args []string, output *protocol.RedisReply) protocol.RedisCommandHandlerResult {
	output.Type = protocol.RedisReplyStatus
	output.Str = "PONG"
	return protocol.RedisCmdHandled
}

func TestRedisProtocol(t *testing.T) {
	proto := protocol.NewRedisProtocol()

	if proto.Name() != "redis" {
		t.Errorf("Expected 'redis', got '%s'", proto.Name())
	}

	// Test SerializeRequest with RedisRequest
	req := protocol.NewRedisRequest()
	req.AddCommand("PING")

	data, err := proto.SerializeRequest(req)
	if err != nil {
		t.Fatalf("SerializeRequest failed: %v", err)
	}

	if len(data) == 0 {
		t.Error("Serialized data should not be empty")
	}

	// Test SerializeRequest with string
	data, err = proto.SerializeRequest("PING")
	if err != nil {
		t.Fatalf("SerializeRequest with string failed: %v", err)
	}

	if len(data) == 0 {
		t.Error("Serialized data should not be empty")
	}

	// Test ParseResponse
	respData := "+OK\r\n"
	resp, err := proto.ParseResponse([]byte(respData))
	if err != nil {
		t.Fatalf("ParseResponse failed: %v", err)
	}

	reply, ok := resp.(*protocol.RedisReply)
	if !ok {
		t.Fatal("Expected RedisReply")
	}

	if reply.Str != "OK" {
		t.Errorf("Expected 'OK', got '%s'", reply.Str)
	}
}
