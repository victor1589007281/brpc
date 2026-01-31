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

	"github.com/apache/brpc/go-brpc/brpc/http"
)

func TestHttpHeader(t *testing.T) {
	h := http.NewHttpHeader()
	
	// Test default values
	if h.StatusCode() != http.HTTP_STATUS_OK {
		t.Errorf("Expected status 200, got %d", h.StatusCode())
	}
	
	if h.Method() != http.HTTP_METHOD_GET {
		t.Errorf("Expected GET method, got %s", h.Method())
	}
	
	if h.MajorVersion() != 1 || h.MinorVersion() != 1 {
		t.Errorf("Expected HTTP/1.1, got HTTP/%d.%d", h.MajorVersion(), h.MinorVersion())
	}
}

func TestHttpHeaderMethods(t *testing.T) {
	h := http.NewHttpHeader()
	
	h.SetStatusCode(http.HTTP_STATUS_NOT_FOUND)
	if h.StatusCode() != 404 {
		t.Errorf("Expected status 404, got %d", h.StatusCode())
	}
	
	if h.ReasonPhrase() != "Not Found" {
		t.Errorf("Expected reason 'Not Found', got '%s'", h.ReasonPhrase())
	}
	
	h.SetMethod(http.HTTP_METHOD_POST)
	if h.Method() != http.HTTP_METHOD_POST {
		t.Errorf("Expected POST method")
	}
	
	h.SetVersion(2, 0)
	if !h.IsHTTP2() {
		t.Error("Expected HTTP/2")
	}
}

func TestHttpHeaderHeaders(t *testing.T) {
	h := http.NewHttpHeader()
	
	// Set header
	h.SetHeader("Content-Type", "application/json")
	ct := h.GetHeader("Content-Type")
	if ct == nil || *ct != "application/json" {
		t.Error("Content-Type header not set correctly")
	}
	
	// Case insensitive
	ct2 := h.GetHeader("content-type")
	if ct2 == nil || *ct2 != "application/json" {
		t.Error("Content-Type should be case insensitive")
	}
	
	// Content-Type special handling
	if h.ContentType() != "application/json" {
		t.Error("ContentType() should return application/json")
	}
	
	// Append header
	h.SetHeader("Accept", "text/html")
	h.AppendHeader("Accept", "application/xml")
	accept := h.GetHeader("Accept")
	if accept == nil || *accept != "text/html, application/xml" {
		t.Errorf("Accept should be 'text/html, application/xml', got '%s'", *accept)
	}
	
	// Remove header
	h.RemoveHeader("Accept")
	if h.GetHeader("Accept") != nil {
		t.Error("Accept header should be removed")
	}
}

func TestHttpHeaderCookies(t *testing.T) {
	h := http.NewHttpHeader()
	
	// Cookie uses "; " as delimiter
	h.SetHeader("Cookie", "session=abc123")
	h.AppendHeader("Cookie", "user=john")
	cookie := h.GetHeader("Cookie")
	if cookie == nil || *cookie != "session=abc123; user=john" {
		t.Errorf("Cookie should use '; ' delimiter, got '%s'", *cookie)
	}
	
	// Set-Cookie should not be folded
	h.AppendHeader("Set-Cookie", "session=abc123; Path=/")
	h.AppendHeader("Set-Cookie", "user=john; HttpOnly")
	
	setCookies := h.GetAllSetCookieHeaders()
	if len(setCookies) != 2 {
		t.Errorf("Expected 2 Set-Cookie headers, got %d", len(setCookies))
	}
}

func TestHttpHeaderVersion(t *testing.T) {
	h := http.NewHttpHeader()
	
	// Default HTTP/1.1
	if h.BeforeHTTP11() {
		t.Error("HTTP/1.1 should not be before HTTP/1.1")
	}
	
	// HTTP/1.0
	h.SetVersion(1, 0)
	if !h.BeforeHTTP11() {
		t.Error("HTTP/1.0 should be before HTTP/1.1")
	}
	
	// HTTP/2
	h.SetVersion(2, 0)
	if h.BeforeHTTP11() {
		t.Error("HTTP/2 should not be before HTTP/1.1")
	}
	if !h.IsHTTP2() {
		t.Error("Should be HTTP/2")
	}
}

func TestHttpHeaderWrite(t *testing.T) {
	h := http.NewHttpHeader()
	h.SetMethod(http.HTTP_METHOD_GET)
	h.URI().SetPath("/api/v1/users")
	h.SetHeader("Host", "example.com")
	h.SetContentType("application/json")
	
	var buf bytes.Buffer
	h.WriteRequestLine(&buf)
	h.WriteHeaders(&buf)
	
	result := buf.String()
	if result == "" {
		t.Error("Headers should not be empty")
	}
}

func TestParseHttpMethod(t *testing.T) {
	tests := []struct {
		input    string
		expected http.HttpMethod
	}{
		{"GET", http.HTTP_METHOD_GET},
		{"POST", http.HTTP_METHOD_POST},
		{"PUT", http.HTTP_METHOD_PUT},
		{"DELETE", http.HTTP_METHOD_DELETE},
		{"get", http.HTTP_METHOD_GET}, // Case insensitive
		{"Post", http.HTTP_METHOD_POST},
	}
	
	for _, tc := range tests {
		result := http.ParseHttpMethod(tc.input)
		if result != tc.expected {
			t.Errorf("ParseHttpMethod(%s) = %s, expected %s", tc.input, result, tc.expected)
		}
	}
}

func TestHttpReasonPhrase(t *testing.T) {
	tests := []struct {
		code     int
		expected string
	}{
		{200, "OK"},
		{201, "Created"},
		{400, "Bad Request"},
		{404, "Not Found"},
		{500, "Internal Server Error"},
	}
	
	for _, tc := range tests {
		result := http.HttpReasonPhrase(tc.code)
		if result != tc.expected {
			t.Errorf("HttpReasonPhrase(%d) = '%s', expected '%s'", tc.code, result, tc.expected)
		}
	}
}
