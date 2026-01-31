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

	"go-brpc/brpc/http"
)

func TestHttpMethod2Str(t *testing.T) {
	tests := []struct {
		method   http.HttpMethod
		expected string
	}{
		{http.HTTP_METHOD_GET, "GET"},
		{http.HTTP_METHOD_POST, "POST"},
		{http.HTTP_METHOD_PUT, "PUT"},
		{http.HTTP_METHOD_DELETE, "DELETE"},
		{http.HTTP_METHOD_HEAD, "HEAD"},
		{http.HTTP_METHOD_OPTIONS, "OPTIONS"},
		{http.HTTP_METHOD_PATCH, "PATCH"},
		{http.HTTP_METHOD_CONNECT, "CONNECT"},
		{http.HTTP_METHOD_TRACE, "TRACE"},
	}

	for _, tt := range tests {
		result := http.HttpMethod2Str(tt.method)
		if result != tt.expected {
			t.Errorf("HttpMethod2Str(%d) = %s, expected %s", tt.method, result, tt.expected)
		}
	}

	// Test unknown method
	result := http.HttpMethod2Str(http.HttpMethod(999))
	if result != "UNKNOWN" {
		t.Errorf("Unknown method should return 'UNKNOWN', got '%s'", result)
	}
}

func TestStr2HttpMethod(t *testing.T) {
	tests := []struct {
		str      string
		expected http.HttpMethod
		ok       bool
	}{
		{"GET", http.HTTP_METHOD_GET, true},
		{"get", http.HTTP_METHOD_GET, true},
		{"Get", http.HTTP_METHOD_GET, true},
		{"POST", http.HTTP_METHOD_POST, true},
		{"PUT", http.HTTP_METHOD_PUT, true},
		{"DELETE", http.HTTP_METHOD_DELETE, true},
		{"INVALID", 0, false},
	}

	for _, tt := range tests {
		method, ok := http.Str2HttpMethod(tt.str)
		if ok != tt.ok {
			t.Errorf("Str2HttpMethod(%s) ok = %v, expected %v", tt.str, ok, tt.ok)
		}
		if ok && method != tt.expected {
			t.Errorf("Str2HttpMethod(%s) = %d, expected %d", tt.str, method, tt.expected)
		}
	}
}

func TestHttpMethodString(t *testing.T) {
	method := http.HTTP_METHOD_GET
	if method.String() != "GET" {
		t.Errorf("Expected 'GET', got '%s'", method.String())
	}
}

func TestHttpMethodIsIdempotent(t *testing.T) {
	idempotent := []http.HttpMethod{
		http.HTTP_METHOD_GET,
		http.HTTP_METHOD_HEAD,
		http.HTTP_METHOD_PUT,
		http.HTTP_METHOD_DELETE,
		http.HTTP_METHOD_OPTIONS,
		http.HTTP_METHOD_TRACE,
	}

	notIdempotent := []http.HttpMethod{
		http.HTTP_METHOD_POST,
		http.HTTP_METHOD_PATCH,
	}

	for _, m := range idempotent {
		if !m.IsIdempotent() {
			t.Errorf("%s should be idempotent", m)
		}
	}

	for _, m := range notIdempotent {
		if m.IsIdempotent() {
			t.Errorf("%s should not be idempotent", m)
		}
	}
}

func TestHttpMethodIsSafe(t *testing.T) {
	safe := []http.HttpMethod{
		http.HTTP_METHOD_GET,
		http.HTTP_METHOD_HEAD,
		http.HTTP_METHOD_OPTIONS,
		http.HTTP_METHOD_TRACE,
	}

	unsafe := []http.HttpMethod{
		http.HTTP_METHOD_POST,
		http.HTTP_METHOD_PUT,
		http.HTTP_METHOD_DELETE,
		http.HTTP_METHOD_PATCH,
	}

	for _, m := range safe {
		if !m.IsSafe() {
			t.Errorf("%s should be safe", m)
		}
	}

	for _, m := range unsafe {
		if m.IsSafe() {
			t.Errorf("%s should not be safe", m)
		}
	}
}

func TestHttpMethodHasBody(t *testing.T) {
	withBody := []http.HttpMethod{
		http.HTTP_METHOD_POST,
		http.HTTP_METHOD_PUT,
		http.HTTP_METHOD_PATCH,
	}

	withoutBody := []http.HttpMethod{
		http.HTTP_METHOD_GET,
		http.HTTP_METHOD_HEAD,
		http.HTTP_METHOD_DELETE,
	}

	for _, m := range withBody {
		if !m.HasBody() {
			t.Errorf("%s typically has body", m)
		}
	}

	for _, m := range withoutBody {
		if m.HasBody() {
			t.Errorf("%s typically does not have body", m)
		}
	}
}

func TestHttpMethodAllowsBody(t *testing.T) {
	allows := []http.HttpMethod{
		http.HTTP_METHOD_POST,
		http.HTTP_METHOD_PUT,
		http.HTTP_METHOD_PATCH,
		http.HTTP_METHOD_OPTIONS,
	}

	notAllows := []http.HttpMethod{
		http.HTTP_METHOD_GET,
		http.HTTP_METHOD_HEAD,
		http.HTTP_METHOD_CONNECT,
		http.HTTP_METHOD_TRACE,
	}

	for _, m := range allows {
		if !m.AllowsBody() {
			t.Errorf("%s should allow body", m)
		}
	}

	for _, m := range notAllows {
		if m.AllowsBody() {
			t.Errorf("%s should not allow body", m)
		}
	}
}
