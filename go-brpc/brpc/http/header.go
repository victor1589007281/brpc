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

// Package http provides HTTP header management and utilities
package http

import (
	"bytes"
	"net/textproto"
	"strings"

	"github.com/apache/brpc/go-brpc/brpc/uri"
)

// HTTP methods
type HttpMethod int

const (
	HTTP_METHOD_GET HttpMethod = iota
	HTTP_METHOD_POST
	HTTP_METHOD_PUT
	HTTP_METHOD_DELETE
	HTTP_METHOD_HEAD
	HTTP_METHOD_OPTIONS
	HTTP_METHOD_PATCH
	HTTP_METHOD_CONNECT
	HTTP_METHOD_TRACE
)

// String returns the method name
func (m HttpMethod) String() string {
	switch m {
	case HTTP_METHOD_GET:
		return "GET"
	case HTTP_METHOD_POST:
		return "POST"
	case HTTP_METHOD_PUT:
		return "PUT"
	case HTTP_METHOD_DELETE:
		return "DELETE"
	case HTTP_METHOD_HEAD:
		return "HEAD"
	case HTTP_METHOD_OPTIONS:
		return "OPTIONS"
	case HTTP_METHOD_PATCH:
		return "PATCH"
	case HTTP_METHOD_CONNECT:
		return "CONNECT"
	case HTTP_METHOD_TRACE:
		return "TRACE"
	default:
		return "UNKNOWN"
	}
}

// ParseHttpMethod parses a method string
func ParseHttpMethod(s string) HttpMethod {
	switch strings.ToUpper(s) {
	case "GET":
		return HTTP_METHOD_GET
	case "POST":
		return HTTP_METHOD_POST
	case "PUT":
		return HTTP_METHOD_PUT
	case "DELETE":
		return HTTP_METHOD_DELETE
	case "HEAD":
		return HTTP_METHOD_HEAD
	case "OPTIONS":
		return HTTP_METHOD_OPTIONS
	case "PATCH":
		return HTTP_METHOD_PATCH
	case "CONNECT":
		return HTTP_METHOD_CONNECT
	case "TRACE":
		return HTTP_METHOD_TRACE
	default:
		return HTTP_METHOD_GET
	}
}

// HTTP status codes
const (
	HTTP_STATUS_CONTINUE                        = 100
	HTTP_STATUS_SWITCHING_PROTOCOLS             = 101
	HTTP_STATUS_OK                              = 200
	HTTP_STATUS_CREATED                         = 201
	HTTP_STATUS_ACCEPTED                        = 202
	HTTP_STATUS_NON_AUTHORITATIVE_INFORMATION   = 203
	HTTP_STATUS_NO_CONTENT                      = 204
	HTTP_STATUS_RESET_CONTENT                   = 205
	HTTP_STATUS_PARTIAL_CONTENT                 = 206
	HTTP_STATUS_MULTIPLE_CHOICES                = 300
	HTTP_STATUS_MOVED_PERMANENTLY               = 301
	HTTP_STATUS_FOUND                           = 302
	HTTP_STATUS_SEE_OTHER                       = 303
	HTTP_STATUS_NOT_MODIFIED                    = 304
	HTTP_STATUS_USE_PROXY                       = 305
	HTTP_STATUS_TEMPORARY_REDIRECT              = 307
	HTTP_STATUS_PERMANENT_REDIRECT              = 308
	HTTP_STATUS_BAD_REQUEST                     = 400
	HTTP_STATUS_UNAUTHORIZED                    = 401
	HTTP_STATUS_PAYMENT_REQUIRED                = 402
	HTTP_STATUS_FORBIDDEN                       = 403
	HTTP_STATUS_NOT_FOUND                       = 404
	HTTP_STATUS_METHOD_NOT_ALLOWED              = 405
	HTTP_STATUS_NOT_ACCEPTABLE                  = 406
	HTTP_STATUS_PROXY_AUTHENTICATION_REQUIRED   = 407
	HTTP_STATUS_REQUEST_TIMEOUT                 = 408
	HTTP_STATUS_CONFLICT                        = 409
	HTTP_STATUS_GONE                            = 410
	HTTP_STATUS_LENGTH_REQUIRED                 = 411
	HTTP_STATUS_PRECONDITION_FAILED             = 412
	HTTP_STATUS_REQUEST_ENTITY_TOO_LARGE        = 413
	HTTP_STATUS_REQUEST_URI_TOO_LONG            = 414
	HTTP_STATUS_UNSUPPORTED_MEDIA_TYPE          = 415
	HTTP_STATUS_REQUESTED_RANGE_NOT_SATISFIABLE = 416
	HTTP_STATUS_EXPECTATION_FAILED              = 417
	HTTP_STATUS_INTERNAL_SERVER_ERROR           = 500
	HTTP_STATUS_NOT_IMPLEMENTED                 = 501
	HTTP_STATUS_BAD_GATEWAY                     = 502
	HTTP_STATUS_SERVICE_UNAVAILABLE             = 503
	HTTP_STATUS_GATEWAY_TIMEOUT                 = 504
	HTTP_STATUS_HTTP_VERSION_NOT_SUPPORTED      = 505
)

// HttpReasonPhrase returns the reason phrase for a status code
func HttpReasonPhrase(statusCode int) string {
	switch statusCode {
	case 100:
		return "Continue"
	case 101:
		return "Switching Protocols"
	case 200:
		return "OK"
	case 201:
		return "Created"
	case 202:
		return "Accepted"
	case 203:
		return "Non-Authoritative Information"
	case 204:
		return "No Content"
	case 205:
		return "Reset Content"
	case 206:
		return "Partial Content"
	case 300:
		return "Multiple Choices"
	case 301:
		return "Moved Permanently"
	case 302:
		return "Found"
	case 303:
		return "See Other"
	case 304:
		return "Not Modified"
	case 305:
		return "Use Proxy"
	case 307:
		return "Temporary Redirect"
	case 308:
		return "Permanent Redirect"
	case 400:
		return "Bad Request"
	case 401:
		return "Unauthorized"
	case 402:
		return "Payment Required"
	case 403:
		return "Forbidden"
	case 404:
		return "Not Found"
	case 405:
		return "Method Not Allowed"
	case 406:
		return "Not Acceptable"
	case 407:
		return "Proxy Authentication Required"
	case 408:
		return "Request Timeout"
	case 409:
		return "Conflict"
	case 410:
		return "Gone"
	case 411:
		return "Length Required"
	case 412:
		return "Precondition Failed"
	case 413:
		return "Request Entity Too Large"
	case 414:
		return "Request-URI Too Long"
	case 415:
		return "Unsupported Media Type"
	case 416:
		return "Requested Range Not Satisfiable"
	case 417:
		return "Expectation Failed"
	case 500:
		return "Internal Server Error"
	case 501:
		return "Not Implemented"
	case 502:
		return "Bad Gateway"
	case 503:
		return "Service Unavailable"
	case 504:
		return "Gateway Timeout"
	case 505:
		return "HTTP Version Not Supported"
	default:
		return "Unknown"
	}
}

// Well-known header names
const (
	HeaderSetCookie    = "Set-Cookie"
	HeaderCookie       = "Cookie"
	HeaderContentType  = "Content-Type"
	HeaderContentLength = "Content-Length"
	HeaderAuthorization = "Authorization"
	HeaderHost         = "Host"
	HeaderUserAgent    = "User-Agent"
	HeaderAccept       = "Accept"
	HeaderAcceptEncoding = "Accept-Encoding"
	HeaderConnection   = "Connection"
	HeaderTransferEncoding = "Transfer-Encoding"
)

// HttpHeader represents HTTP headers
type HttpHeader struct {
	headers        map[string][]string  // Case-insensitive multi-value map
	uri            *uri.URI
	statusCode     int
	method         HttpMethod
	contentType    string
	unresolvedPath string
	majorVersion   int
	minorVersion   int
	firstSetCookie *string
}

// NewHttpHeader creates a new HttpHeader
func NewHttpHeader() *HttpHeader {
	return &HttpHeader{
		headers:      make(map[string][]string),
		uri:          uri.New(),
		statusCode:   HTTP_STATUS_OK,
		method:       HTTP_METHOD_GET,
		majorVersion: 1,
		minorVersion: 1,
	}
}

// Swap exchanges internal fields with another HttpHeader
func (h *HttpHeader) Swap(other *HttpHeader) {
	*h, *other = *other, *h
}

// Clear resets the header to default state
func (h *HttpHeader) Clear() {
	h.headers = make(map[string][]string)
	h.uri = uri.New()
	h.statusCode = HTTP_STATUS_OK
	h.method = HTTP_METHOD_GET
	h.contentType = ""
	h.unresolvedPath = ""
	h.majorVersion = 1
	h.minorVersion = 1
	h.firstSetCookie = nil
}

// MajorVersion returns the HTTP major version
func (h *HttpHeader) MajorVersion() int {
	return h.majorVersion
}

// MinorVersion returns the HTTP minor version
func (h *HttpHeader) MinorVersion() int {
	return h.minorVersion
}

// SetVersion sets the HTTP version
func (h *HttpHeader) SetVersion(major, minor int) {
	h.majorVersion = major
	h.minorVersion = minor
}

// BeforeHTTP11 returns true if version is before HTTP/1.1
func (h *HttpHeader) BeforeHTTP11() bool {
	return h.majorVersion*10000+h.minorVersion <= 10000
}

// IsHTTP2 returns true if this is HTTP/2
func (h *HttpHeader) IsHTTP2() bool {
	return h.majorVersion == 2
}

// ContentType returns the Content-Type header
func (h *HttpHeader) ContentType() string {
	return h.contentType
}

// SetContentType sets the Content-Type header
func (h *HttpHeader) SetContentType(contentType string) {
	h.contentType = contentType
}

// MutableContentType returns a pointer to the content type for modification
func (h *HttpHeader) MutableContentType() *string {
	return &h.contentType
}

// GetHeader returns the first value for a header (case-insensitive)
func (h *HttpHeader) GetHeader(key string) *string {
	canonicalKey := textproto.CanonicalMIMEHeaderKey(key)
	
	// Special case for Content-Type
	if canonicalKey == "Content-Type" {
		if h.contentType != "" {
			return &h.contentType
		}
		return nil
	}

	// Special case for Set-Cookie
	if canonicalKey == "Set-Cookie" && h.firstSetCookie != nil {
		return h.firstSetCookie
	}

	values, ok := h.headers[canonicalKey]
	if !ok || len(values) == 0 {
		return nil
	}
	return &values[0]
}

// GetAllHeaders returns all values for a header
func (h *HttpHeader) GetAllHeaders(key string) []string {
	canonicalKey := textproto.CanonicalMIMEHeaderKey(key)
	values, ok := h.headers[canonicalKey]
	if !ok {
		return nil
	}
	result := make([]string, len(values))
	copy(result, values)
	return result
}

// GetAllSetCookieHeaders returns all Set-Cookie headers
func (h *HttpHeader) GetAllSetCookieHeaders() []string {
	return h.GetAllHeaders(HeaderSetCookie)
}

// SetHeader sets a header value (replaces existing)
func (h *HttpHeader) SetHeader(key, value string) {
	canonicalKey := textproto.CanonicalMIMEHeaderKey(key)

	// Special case for Content-Type
	if canonicalKey == "Content-Type" {
		h.contentType = value
		return
	}

	h.headers[canonicalKey] = []string{value}

	// Track first Set-Cookie
	if canonicalKey == "Set-Cookie" {
		h.firstSetCookie = &h.headers[canonicalKey][0]
	}
}

// RemoveHeader removes all values for a header
func (h *HttpHeader) RemoveHeader(key string) {
	canonicalKey := textproto.CanonicalMIMEHeaderKey(key)

	// Special case for Content-Type
	if canonicalKey == "Content-Type" {
		h.contentType = ""
		return
	}

	delete(h.headers, canonicalKey)

	if canonicalKey == "Set-Cookie" {
		h.firstSetCookie = nil
	}
}

// AppendHeader appends a value to a header
// For most headers, values are joined with ", "
// For Cookie, values are joined with "; "
// For Set-Cookie, each value becomes a separate header
func (h *HttpHeader) AppendHeader(key, value string) {
	canonicalKey := textproto.CanonicalMIMEHeaderKey(key)

	// Special case for Content-Type
	if canonicalKey == "Content-Type" {
		h.contentType = value
		return
	}

	// Set-Cookie should not be folded
	if canonicalKey == "Set-Cookie" {
		h.headers[canonicalKey] = append(h.headers[canonicalKey], value)
		if h.firstSetCookie == nil && len(h.headers[canonicalKey]) > 0 {
			h.firstSetCookie = &h.headers[canonicalKey][0]
		}
		return
	}

	// For other headers, append to existing value
	existing, ok := h.headers[canonicalKey]
	if !ok || len(existing) == 0 {
		h.headers[canonicalKey] = []string{value}
	} else {
		delimiter := ", "
		if canonicalKey == "Cookie" {
			delimiter = "; "
		}
		h.headers[canonicalKey][0] = existing[0] + delimiter + value
	}
}

// HeaderIterator returns an iterator over all headers
func (h *HttpHeader) HeaderIterator() map[string][]string {
	result := make(map[string][]string, len(h.headers))
	for k, v := range h.headers {
		result[k] = append([]string{}, v...)
	}
	if h.contentType != "" {
		result["Content-Type"] = []string{h.contentType}
	}
	return result
}

// HeaderCount returns the number of unique header keys
func (h *HttpHeader) HeaderCount() int {
	count := len(h.headers)
	if h.contentType != "" {
		count++
	}
	return count
}

// StatusCode returns the HTTP status code
func (h *HttpHeader) StatusCode() int {
	return h.statusCode
}

// SetStatusCode sets the HTTP status code
func (h *HttpHeader) SetStatusCode(code int) {
	h.statusCode = code
}

// ReasonPhrase returns the reason phrase for the current status code
func (h *HttpHeader) ReasonPhrase() string {
	return HttpReasonPhrase(h.statusCode)
}

// Method returns the HTTP method
func (h *HttpHeader) Method() HttpMethod {
	return h.method
}

// SetMethod sets the HTTP method
func (h *HttpHeader) SetMethod(method HttpMethod) {
	h.method = method
}

// URI returns the URI
func (h *HttpHeader) URI() *uri.URI {
	return h.uri
}

// SetURI sets the URI
func (h *HttpHeader) SetURI(u *uri.URI) {
	h.uri = u
}

// UnresolvedPath returns the unresolved path
func (h *HttpHeader) UnresolvedPath() string {
	return h.unresolvedPath
}

// SetUnresolvedPath sets the unresolved path
func (h *HttpHeader) SetUnresolvedPath(path string) {
	h.unresolvedPath = path
}

// WriteRequestLine writes the HTTP request line
func (h *HttpHeader) WriteRequestLine(buf *bytes.Buffer) {
	buf.WriteString(h.method.String())
	buf.WriteString(" ")
	buf.WriteString(h.uri.PrintWithoutHost())
	buf.WriteString(" HTTP/")
	if h.majorVersion == 2 {
		buf.WriteString("2")
	} else {
		buf.WriteString("1.")
		if h.minorVersion == 0 {
			buf.WriteString("0")
		} else {
			buf.WriteString("1")
		}
	}
	buf.WriteString("\r\n")
}

// WriteStatusLine writes the HTTP status line
func (h *HttpHeader) WriteStatusLine(buf *bytes.Buffer) {
	buf.WriteString("HTTP/")
	if h.majorVersion == 2 {
		buf.WriteString("2")
	} else {
		buf.WriteString("1.")
		if h.minorVersion == 0 {
			buf.WriteString("0")
		} else {
			buf.WriteString("1")
		}
	}
	buf.WriteString(" ")
	buf.WriteString(strings.TrimSpace(strings.Repeat(" ", 3-len(string(rune(h.statusCode/100)))) + string(rune('0'+h.statusCode/100)) + string(rune('0'+(h.statusCode/10)%10)) + string(rune('0'+h.statusCode%10))))
	buf.WriteString(" ")
	buf.WriteString(h.ReasonPhrase())
	buf.WriteString("\r\n")
}

// WriteHeaders writes all headers
func (h *HttpHeader) WriteHeaders(buf *bytes.Buffer) {
	// Write Content-Type if set
	if h.contentType != "" {
		buf.WriteString("Content-Type: ")
		buf.WriteString(h.contentType)
		buf.WriteString("\r\n")
	}

	// Write other headers
	for key, values := range h.headers {
		for _, value := range values {
			buf.WriteString(key)
			buf.WriteString(": ")
			buf.WriteString(value)
			buf.WriteString("\r\n")
		}
	}
}

// DefaultHttpHeader returns a default HttpHeader instance
func DefaultHttpHeader() *HttpHeader {
	return NewHttpHeader()
}
