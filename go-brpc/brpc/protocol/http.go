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
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"

	"github.com/apache/brpc/go-brpc/brpc/controller"
	"github.com/apache/brpc/go-brpc/brpc/errno"
)

// HTTP protocol constants
const (
	HTTPContentTypeJSON     = "application/json"
	HTTPContentTypeProtobuf = "application/x-protobuf"
	HTTPContentTypeText     = "text/plain"
)

// HTTPProtocol implements the HTTP protocol
type HTTPProtocol struct {
	BaseProtocol
}

// NewHTTPProtocol creates a new HTTPProtocol
func NewHTTPProtocol() *HTTPProtocol {
	return &HTTPProtocol{
		BaseProtocol: BaseProtocol{name: "http"},
	}
}

// Detect checks if the header matches HTTP protocol
func (p *HTTPProtocol) Detect(header []byte) bool {
	if len(header) < 4 {
		return false
	}
	s := string(header)
	return strings.HasPrefix(s, "GET ") ||
		strings.HasPrefix(s, "POST") ||
		strings.HasPrefix(s, "PUT ") ||
		strings.HasPrefix(s, "HEAD") ||
		strings.HasPrefix(s, "DELE") ||
		strings.HasPrefix(s, "OPTI") ||
		strings.HasPrefix(s, "PATC")
}

// ProcessRequest processes incoming HTTP requests
func (p *HTTPProtocol) ProcessRequest(conn net.Conn, header []byte, cntl *controller.Controller, handler RequestHandler) error {
	// Create a reader that combines the already-read header with the connection
	reader := io.MultiReader(bytes.NewReader(header), conn)
	bufReader := bufio.NewReader(reader)

	// Parse HTTP request
	req, err := http.ReadRequest(bufReader)
	if err != nil {
		return err
	}
	defer req.Body.Close()

	cntl.SetHTTPRequest(req)

	// Extract service and method from URL path
	// Format: /ServiceName/MethodName or /ServiceName.MethodName
	path := strings.TrimPrefix(req.URL.Path, "/")
	parts := strings.SplitN(path, "/", 2)
	if len(parts) < 2 {
		parts = strings.SplitN(path, ".", 2)
	}

	var serviceName, methodName string
	if len(parts) >= 2 {
		serviceName = parts[0]
		methodName = parts[1]
	} else if len(parts) == 1 {
		serviceName = parts[0]
		methodName = "default_method"
	}

	// Read body
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return err
	}

	// Set log ID from header if present
	if logIDStr := req.Header.Get("X-Log-ID"); logIDStr != "" {
		if logID, err := strconv.ParseUint(logIDStr, 10, 64); err == nil {
			cntl.SetLogID(logID)
		}
	}

	// Set request ID from header if present
	if requestID := req.Header.Get("X-Request-ID"); requestID != "" {
		cntl.SetRequestID(requestID)
	}

	// Call handler
	var request, response interface{}
	request = body

	err = handler(cntl, serviceName, methodName, request, &response)

	// Build and send HTTP response
	return p.sendHTTPResponse(conn, cntl, response, err)
}

// SerializeRequest serializes the request for HTTP
func (p *HTTPProtocol) SerializeRequest(cntl *controller.Controller, request interface{}) ([]byte, error) {
	switch r := request.(type) {
	case []byte:
		return r, nil
	case string:
		return []byte(r), nil
	default:
		// Try JSON encoding
		return json.Marshal(request)
	}
}

// ParseResponse parses the HTTP response
func (p *HTTPProtocol) ParseResponse(data []byte, cntl *controller.Controller, response interface{}) error {
	// Parse as HTTP response
	reader := bufio.NewReader(bytes.NewReader(data))
	resp, err := http.ReadResponse(reader, nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}

	// Check status code
	if resp.StatusCode >= 400 {
		cntl.SetFailed(errno.EHTTP, "HTTP error: %d %s", resp.StatusCode, string(body))
		return errno.New(errno.EHTTP, fmt.Sprintf("HTTP %d", resp.StatusCode))
	}

	// Set response
	switch r := response.(type) {
	case *[]byte:
		*r = body
	case *string:
		*r = string(body)
	default:
		// Try JSON decoding
		return json.Unmarshal(body, response)
	}

	return nil
}

// PackRequest packs the request for HTTP
func (p *HTTPProtocol) PackRequest(cntl *controller.Controller, correlationID uint64, service, method string, request []byte) ([]byte, error) {
	// Build HTTP request
	buf := bytes.NewBuffer(nil)

	// Get HTTP request from controller if available
	httpReq := cntl.HTTPRequest()
	httpMethod := "POST"
	path := fmt.Sprintf("/%s/%s", service, method)
	contentType := HTTPContentTypeJSON

	if httpReq != nil {
		httpMethod = httpReq.Method
		if httpReq.URL != nil && httpReq.URL.Path != "" {
			path = httpReq.URL.Path
		}
		if ct := httpReq.Header.Get("Content-Type"); ct != "" {
			contentType = ct
		}
	}

	// Request line
	fmt.Fprintf(buf, "%s %s HTTP/1.1\r\n", httpMethod, path)

	// Headers
	fmt.Fprintf(buf, "Content-Type: %s\r\n", contentType)
	fmt.Fprintf(buf, "Content-Length: %d\r\n", len(request))

	if cntl.HasLogID() {
		fmt.Fprintf(buf, "X-Log-ID: %d\r\n", cntl.LogID())
	}
	if requestID := cntl.RequestID(); requestID != "" {
		fmt.Fprintf(buf, "X-Request-ID: %s\r\n", requestID)
	}

	// Add custom headers from HTTP request
	if httpReq != nil {
		for key, values := range httpReq.Header {
			if key != "Content-Type" && key != "Content-Length" {
				for _, value := range values {
					fmt.Fprintf(buf, "%s: %s\r\n", key, value)
				}
			}
		}
	}

	// End of headers
	buf.WriteString("\r\n")

	// Body
	buf.Write(request)

	return buf.Bytes(), nil
}

// SupportClient returns true
func (p *HTTPProtocol) SupportClient() bool {
	return true
}

// SupportServer returns true
func (p *HTTPProtocol) SupportServer() bool {
	return true
}

// sendHTTPResponse sends an HTTP response
func (p *HTTPProtocol) sendHTTPResponse(conn net.Conn, cntl *controller.Controller, response interface{}, err error) error {
	buf := bytes.NewBuffer(nil)

	var statusCode int
	var body []byte
	var contentType string = HTTPContentTypeJSON

	if cntl.Failed() || err != nil {
		statusCode = p.errorCodeToHTTPStatus(cntl.ErrorCode())
		body = []byte(cntl.ErrorText())
		contentType = HTTPContentTypeText
	} else {
		statusCode = http.StatusOK
		switch r := response.(type) {
		case *[]byte:
			body = *r
		case *string:
			body = []byte(*r)
		default:
			var marshalErr error
			body, marshalErr = json.Marshal(response)
			if marshalErr != nil {
				statusCode = http.StatusInternalServerError
				body = []byte(marshalErr.Error())
				contentType = HTTPContentTypeText
			}
		}
	}

	// Status line
	fmt.Fprintf(buf, "HTTP/1.1 %d %s\r\n", statusCode, http.StatusText(statusCode))

	// Headers
	fmt.Fprintf(buf, "Content-Type: %s\r\n", contentType)
	fmt.Fprintf(buf, "Content-Length: %d\r\n", len(body))

	// End of headers
	buf.WriteString("\r\n")

	// Body
	buf.Write(body)

	_, writeErr := conn.Write(buf.Bytes())
	return writeErr
}

// errorCodeToHTTPStatus converts brpc error code to HTTP status
func (p *HTTPProtocol) errorCodeToHTTPStatus(code int) int {
	switch code {
	case errno.OK:
		return http.StatusOK
	case errno.ENOSERVICE, errno.ENOMETHOD:
		return http.StatusNotFound
	case errno.EREQUEST, errno.EINVALIDARGUMENT:
		return http.StatusBadRequest
	case errno.ERPCAUTH, errno.EUNAUTHENTICATED:
		return http.StatusUnauthorized
	case errno.EPERMISSIONDENIED:
		return http.StatusForbidden
	case errno.ERPCTIMEDOUT, errno.EDEADLINEEXCEEDED:
		return http.StatusGatewayTimeout
	case errno.EOVERCROWDED, errno.ELIMIT:
		return http.StatusTooManyRequests
	case errno.EUNIMPLEMENTED:
		return http.StatusNotImplemented
	case errno.ESERVICEUNAVAILABLE:
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

// HTTP2Protocol implements HTTP/2 protocol
type HTTP2Protocol struct {
	BaseProtocol
}

// NewHTTP2Protocol creates a new HTTP2Protocol
func NewHTTP2Protocol() *HTTP2Protocol {
	return &HTTP2Protocol{
		BaseProtocol: BaseProtocol{name: "h2"},
	}
}

// Detect checks if the header matches HTTP/2 protocol
func (p *HTTP2Protocol) Detect(header []byte) bool {
	// HTTP/2 connection preface: "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
	if len(header) < 4 {
		return false
	}
	return string(header[:4]) == "PRI "
}

// ProcessRequest processes incoming HTTP/2 requests
func (p *HTTP2Protocol) ProcessRequest(conn net.Conn, header []byte, cntl *controller.Controller, handler RequestHandler) error {
	// HTTP/2 requires more complex frame handling
	// For now, delegate to golang.org/x/net/http2
	// This is a simplified implementation
	return fmt.Errorf("HTTP/2 server not fully implemented, use Go's http2 package")
}

// SerializeRequest serializes the request
func (p *HTTP2Protocol) SerializeRequest(cntl *controller.Controller, request interface{}) ([]byte, error) {
	// Similar to HTTP/1.1
	switch r := request.(type) {
	case []byte:
		return r, nil
	default:
		return json.Marshal(request)
	}
}

// ParseResponse parses the response
func (p *HTTP2Protocol) ParseResponse(data []byte, cntl *controller.Controller, response interface{}) error {
	// HTTP/2 response parsing
	return fmt.Errorf("HTTP/2 response parsing not fully implemented")
}

// PackRequest packs the request
func (p *HTTP2Protocol) PackRequest(cntl *controller.Controller, correlationID uint64, service, method string, request []byte) ([]byte, error) {
	// HTTP/2 request packing
	return nil, fmt.Errorf("HTTP/2 request packing not fully implemented")
}

// SupportClient returns true
func (p *HTTP2Protocol) SupportClient() bool {
	return true
}

// SupportServer returns true
func (p *HTTP2Protocol) SupportServer() bool {
	return true
}
