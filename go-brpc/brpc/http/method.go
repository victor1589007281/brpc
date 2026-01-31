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

package http

import "strings"

// HttpMethod represents HTTP request methods
type HttpMethod int

const (
	HTTP_METHOD_DELETE HttpMethod = iota
	HTTP_METHOD_GET
	HTTP_METHOD_HEAD
	HTTP_METHOD_POST
	HTTP_METHOD_PUT
	HTTP_METHOD_CONNECT
	HTTP_METHOD_OPTIONS
	HTTP_METHOD_TRACE
	HTTP_METHOD_COPY
	HTTP_METHOD_LOCK
	HTTP_METHOD_MKCOL
	HTTP_METHOD_MOVE
	HTTP_METHOD_PROPFIND
	HTTP_METHOD_PROPPATCH
	HTTP_METHOD_SEARCH
	HTTP_METHOD_UNLOCK
	HTTP_METHOD_REPORT
	HTTP_METHOD_MKACTIVITY
	HTTP_METHOD_CHECKOUT
	HTTP_METHOD_MERGE
	HTTP_METHOD_MSEARCH // M-SEARCH
	HTTP_METHOD_NOTIFY
	HTTP_METHOD_SUBSCRIBE
	HTTP_METHOD_UNSUBSCRIBE
	HTTP_METHOD_PATCH
	HTTP_METHOD_PURGE
	HTTP_METHOD_MKCALENDAR
)

var methodNames = map[HttpMethod]string{
	HTTP_METHOD_DELETE:      "DELETE",
	HTTP_METHOD_GET:         "GET",
	HTTP_METHOD_HEAD:        "HEAD",
	HTTP_METHOD_POST:        "POST",
	HTTP_METHOD_PUT:         "PUT",
	HTTP_METHOD_CONNECT:     "CONNECT",
	HTTP_METHOD_OPTIONS:     "OPTIONS",
	HTTP_METHOD_TRACE:       "TRACE",
	HTTP_METHOD_COPY:        "COPY",
	HTTP_METHOD_LOCK:        "LOCK",
	HTTP_METHOD_MKCOL:       "MKCOL",
	HTTP_METHOD_MOVE:        "MOVE",
	HTTP_METHOD_PROPFIND:    "PROPFIND",
	HTTP_METHOD_PROPPATCH:   "PROPPATCH",
	HTTP_METHOD_SEARCH:      "SEARCH",
	HTTP_METHOD_UNLOCK:      "UNLOCK",
	HTTP_METHOD_REPORT:      "REPORT",
	HTTP_METHOD_MKACTIVITY:  "MKACTIVITY",
	HTTP_METHOD_CHECKOUT:    "CHECKOUT",
	HTTP_METHOD_MERGE:       "MERGE",
	HTTP_METHOD_MSEARCH:     "M-SEARCH",
	HTTP_METHOD_NOTIFY:      "NOTIFY",
	HTTP_METHOD_SUBSCRIBE:   "SUBSCRIBE",
	HTTP_METHOD_UNSUBSCRIBE: "UNSUBSCRIBE",
	HTTP_METHOD_PATCH:       "PATCH",
	HTTP_METHOD_PURGE:       "PURGE",
	HTTP_METHOD_MKCALENDAR:  "MKCALENDAR",
}

var nameToMethod = make(map[string]HttpMethod)

func init() {
	for method, name := range methodNames {
		nameToMethod[strings.ToUpper(name)] = method
	}
}

// HttpMethod2Str returns the string representation of an HttpMethod
// Returns "UNKNOWN" if not found
func HttpMethod2Str(method HttpMethod) string {
	if name, ok := methodNames[method]; ok {
		return name
	}
	return "UNKNOWN"
}

// Str2HttpMethod converts a string to HttpMethod
// Returns true if conversion is successful
func Str2HttpMethod(methodStr string) (HttpMethod, bool) {
	method, ok := nameToMethod[strings.ToUpper(methodStr)]
	return method, ok
}

// String returns the string representation
func (m HttpMethod) String() string {
	return HttpMethod2Str(m)
}

// IsIdempotent returns true if the method is idempotent
func (m HttpMethod) IsIdempotent() bool {
	switch m {
	case HTTP_METHOD_GET, HTTP_METHOD_HEAD, HTTP_METHOD_PUT, HTTP_METHOD_DELETE, HTTP_METHOD_OPTIONS, HTTP_METHOD_TRACE:
		return true
	default:
		return false
	}
}

// IsSafe returns true if the method is safe (read-only)
func (m HttpMethod) IsSafe() bool {
	switch m {
	case HTTP_METHOD_GET, HTTP_METHOD_HEAD, HTTP_METHOD_OPTIONS, HTTP_METHOD_TRACE:
		return true
	default:
		return false
	}
}

// HasBody returns true if the method typically has a request body
func (m HttpMethod) HasBody() bool {
	switch m {
	case HTTP_METHOD_POST, HTTP_METHOD_PUT, HTTP_METHOD_PATCH:
		return true
	default:
		return false
	}
}

// AllowsBody returns true if the method allows a request body
func (m HttpMethod) AllowsBody() bool {
	switch m {
	case HTTP_METHOD_GET, HTTP_METHOD_HEAD, HTTP_METHOD_DELETE, HTTP_METHOD_CONNECT, HTTP_METHOD_TRACE:
		return false
	default:
		return true
	}
}
