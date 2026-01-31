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

func TestAMFNumber(t *testing.T) {
	var buf bytes.Buffer
	encoder := protocol.NewAMFEncoder(&buf)
	
	err := encoder.Encode(protocol.AMFNumber(3.14159))
	if err != nil {
		t.Fatalf("Failed to encode number: %v", err)
	}
	
	decoder := protocol.NewAMFDecoder(&buf)
	val, err := decoder.Decode()
	if err != nil {
		t.Fatalf("Failed to decode number: %v", err)
	}
	
	num, ok := val.(protocol.AMFNumber)
	if !ok {
		t.Fatalf("Expected AMFNumber, got %T", val)
	}
	
	if float64(num) != 3.14159 {
		t.Errorf("Expected 3.14159, got %f", num)
	}
}

func TestAMFBoolean(t *testing.T) {
	var buf bytes.Buffer
	encoder := protocol.NewAMFEncoder(&buf)
	
	err := encoder.Encode(protocol.AMFBoolean(true))
	if err != nil {
		t.Fatalf("Failed to encode boolean: %v", err)
	}
	
	decoder := protocol.NewAMFDecoder(&buf)
	val, err := decoder.Decode()
	if err != nil {
		t.Fatalf("Failed to decode boolean: %v", err)
	}
	
	b, ok := val.(protocol.AMFBoolean)
	if !ok {
		t.Fatalf("Expected AMFBoolean, got %T", val)
	}
	
	if !bool(b) {
		t.Error("Expected true")
	}
}

func TestAMFString(t *testing.T) {
	var buf bytes.Buffer
	encoder := protocol.NewAMFEncoder(&buf)
	
	err := encoder.Encode(protocol.AMFString("hello world"))
	if err != nil {
		t.Fatalf("Failed to encode string: %v", err)
	}
	
	decoder := protocol.NewAMFDecoder(&buf)
	val, err := decoder.Decode()
	if err != nil {
		t.Fatalf("Failed to decode string: %v", err)
	}
	
	s, ok := val.(protocol.AMFString)
	if !ok {
		t.Fatalf("Expected AMFString, got %T", val)
	}
	
	if string(s) != "hello world" {
		t.Errorf("Expected 'hello world', got '%s'", s)
	}
}

func TestAMFNull(t *testing.T) {
	var buf bytes.Buffer
	encoder := protocol.NewAMFEncoder(&buf)
	
	err := encoder.Encode(protocol.AMFNull{})
	if err != nil {
		t.Fatalf("Failed to encode null: %v", err)
	}
	
	decoder := protocol.NewAMFDecoder(&buf)
	val, err := decoder.Decode()
	if err != nil {
		t.Fatalf("Failed to decode null: %v", err)
	}
	
	_, ok := val.(protocol.AMFNull)
	if !ok {
		t.Fatalf("Expected AMFNull, got %T", val)
	}
}

func TestAMFObject(t *testing.T) {
	obj := protocol.NewAMFObject()
	obj.Set("name", protocol.AMFString("test"))
	obj.Set("value", protocol.AMFNumber(42))
	obj.Set("active", protocol.AMFBoolean(true))
	
	var buf bytes.Buffer
	encoder := protocol.NewAMFEncoder(&buf)
	
	err := encoder.Encode(obj)
	if err != nil {
		t.Fatalf("Failed to encode object: %v", err)
	}
	
	decoder := protocol.NewAMFDecoder(&buf)
	val, err := decoder.Decode()
	if err != nil {
		t.Fatalf("Failed to decode object: %v", err)
	}
	
	decoded, ok := val.(*protocol.AMFObject)
	if !ok {
		t.Fatalf("Expected AMFObject, got %T", val)
	}
	
	if decoded.GetString("name") != "test" {
		t.Errorf("Expected name='test', got '%s'", decoded.GetString("name"))
	}
	
	if decoded.GetNumber("value") != 42 {
		t.Errorf("Expected value=42, got %f", decoded.GetNumber("value"))
	}
	
	if !decoded.GetBool("active") {
		t.Error("Expected active=true")
	}
}

func TestAMFArray(t *testing.T) {
	arr := protocol.NewAMFArray(
		protocol.AMFNumber(1),
		protocol.AMFNumber(2),
		protocol.AMFString("three"),
	)
	
	var buf bytes.Buffer
	encoder := protocol.NewAMFEncoder(&buf)
	
	err := encoder.Encode(arr)
	if err != nil {
		t.Fatalf("Failed to encode array: %v", err)
	}
	
	decoder := protocol.NewAMFDecoder(&buf)
	val, err := decoder.Decode()
	if err != nil {
		t.Fatalf("Failed to decode array: %v", err)
	}
	
	decoded, ok := val.(*protocol.AMFArray)
	if !ok {
		t.Fatalf("Expected AMFArray, got %T", val)
	}
	
	if len(decoded.Values) != 3 {
		t.Errorf("Expected 3 values, got %d", len(decoded.Values))
	}
}

func TestAMFDate(t *testing.T) {
	date := &protocol.AMFDate{Timestamp: 1609459200000, Timezone: 0}
	
	var buf bytes.Buffer
	encoder := protocol.NewAMFEncoder(&buf)
	
	err := encoder.Encode(date)
	if err != nil {
		t.Fatalf("Failed to encode date: %v", err)
	}
	
	decoder := protocol.NewAMFDecoder(&buf)
	val, err := decoder.Decode()
	if err != nil {
		t.Fatalf("Failed to decode date: %v", err)
	}
	
	decoded, ok := val.(*protocol.AMFDate)
	if !ok {
		t.Fatalf("Expected AMFDate, got %T", val)
	}
	
	if decoded.Timestamp != 1609459200000 {
		t.Errorf("Expected timestamp 1609459200000, got %f", decoded.Timestamp)
	}
}

func TestEncodeAMFMessage(t *testing.T) {
	values := []protocol.AMFValue{
		protocol.AMFString("command"),
		protocol.AMFNumber(1),
		protocol.AMFNull{},
	}
	
	data, err := protocol.EncodeAMFMessage(values...)
	if err != nil {
		t.Fatalf("Failed to encode message: %v", err)
	}
	
	decoded, err := protocol.DecodeAMFMessage(data)
	if err != nil {
		t.Fatalf("Failed to decode message: %v", err)
	}
	
	if len(decoded) != 3 {
		t.Errorf("Expected 3 values, got %d", len(decoded))
	}
	
	if s, ok := decoded[0].(protocol.AMFString); !ok || string(s) != "command" {
		t.Error("First value should be 'command'")
	}
	
	if n, ok := decoded[1].(protocol.AMFNumber); !ok || float64(n) != 1 {
		t.Error("Second value should be 1")
	}
	
	if _, ok := decoded[2].(protocol.AMFNull); !ok {
		t.Error("Third value should be null")
	}
}

func TestAMFTypedObject(t *testing.T) {
	obj := protocol.NewTypedAMFObject("com.example.User")
	obj.Set("id", protocol.AMFNumber(123))
	obj.Set("name", protocol.AMFString("John"))
	
	var buf bytes.Buffer
	encoder := protocol.NewAMFEncoder(&buf)
	
	err := encoder.Encode(obj)
	if err != nil {
		t.Fatalf("Failed to encode typed object: %v", err)
	}
	
	decoder := protocol.NewAMFDecoder(&buf)
	val, err := decoder.Decode()
	if err != nil {
		t.Fatalf("Failed to decode typed object: %v", err)
	}
	
	decoded, ok := val.(*protocol.AMFObject)
	if !ok {
		t.Fatalf("Expected AMFObject, got %T", val)
	}
	
	if decoded.ClassName != "com.example.User" {
		t.Errorf("Expected class name 'com.example.User', got '%s'", decoded.ClassName)
	}
}
