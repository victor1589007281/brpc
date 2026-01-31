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

func TestHttpReasonPhrase(t *testing.T) {
	tests := []struct {
		code     int
		expected string
	}{
		{200, "OK"},
		{201, "Created"},
		{204, "No Content"},
		{301, "Moved Permanently"},
		{302, "Found"},
		{400, "Bad Request"},
		{401, "Unauthorized"},
		{403, "Forbidden"},
		{404, "Not Found"},
		{500, "Internal Server Error"},
		{502, "Bad Gateway"},
		{503, "Service Unavailable"},
	}

	for _, tt := range tests {
		result := http.HttpReasonPhrase(tt.code)
		if result != tt.expected {
			t.Errorf("HttpReasonPhrase(%d) = '%s', expected '%s'", tt.code, result, tt.expected)
		}
	}

	// Test unknown status code
	result := http.HttpReasonPhrase(999)
	if result == "" {
		t.Error("Unknown status code should not return empty string")
	}
}

func TestIsInformational(t *testing.T) {
	if !http.IsInformational(100) {
		t.Error("100 should be informational")
	}
	if !http.IsInformational(101) {
		t.Error("101 should be informational")
	}
	if http.IsInformational(200) {
		t.Error("200 should not be informational")
	}
}

func TestIsSuccessful(t *testing.T) {
	if !http.IsSuccessful(200) {
		t.Error("200 should be successful")
	}
	if !http.IsSuccessful(201) {
		t.Error("201 should be successful")
	}
	if !http.IsSuccessful(299) {
		t.Error("299 should be successful")
	}
	if http.IsSuccessful(300) {
		t.Error("300 should not be successful")
	}
}

func TestIsRedirection(t *testing.T) {
	if !http.IsRedirection(301) {
		t.Error("301 should be redirection")
	}
	if !http.IsRedirection(302) {
		t.Error("302 should be redirection")
	}
	if http.IsRedirection(400) {
		t.Error("400 should not be redirection")
	}
}

func TestIsClientError(t *testing.T) {
	if !http.IsClientError(400) {
		t.Error("400 should be client error")
	}
	if !http.IsClientError(404) {
		t.Error("404 should be client error")
	}
	if http.IsClientError(500) {
		t.Error("500 should not be client error")
	}
}

func TestIsServerError(t *testing.T) {
	if !http.IsServerError(500) {
		t.Error("500 should be server error")
	}
	if !http.IsServerError(503) {
		t.Error("503 should be server error")
	}
	if http.IsServerError(404) {
		t.Error("404 should not be server error")
	}
}

func TestIsError(t *testing.T) {
	if http.IsError(200) {
		t.Error("200 should not be error")
	}
	if http.IsError(301) {
		t.Error("301 should not be error")
	}
	if !http.IsError(400) {
		t.Error("400 should be error")
	}
	if !http.IsError(500) {
		t.Error("500 should be error")
	}
}

func TestErrorCodeToStatusCode(t *testing.T) {
	// Test success
	if http.ErrorCodeToStatusCode(0) != 200 {
		t.Error("Error code 0 should map to 200")
	}

	// Test timeout
	if http.ErrorCodeToStatusCode(7) != 504 {
		t.Error("Error code 7 (timeout) should map to 504")
	}

	// Test not found
	if http.ErrorCodeToStatusCode(1) != 404 {
		t.Error("Error code 1 (no service) should map to 404")
	}

	// Test unauthorized
	if http.ErrorCodeToStatusCode(4) != 401 {
		t.Error("Error code 4 (auth) should map to 401")
	}
}

func TestHttpStatusConstants(t *testing.T) {
	// Test that constants have correct values
	if http.HTTP_STATUS_OK != 200 {
		t.Error("HTTP_STATUS_OK should be 200")
	}
	if http.HTTP_STATUS_NOT_FOUND != 404 {
		t.Error("HTTP_STATUS_NOT_FOUND should be 404")
	}
	if http.HTTP_STATUS_INTERNAL_SERVER_ERROR != 500 {
		t.Error("HTTP_STATUS_INTERNAL_SERVER_ERROR should be 500")
	}
}
