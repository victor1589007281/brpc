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

import (
	"fmt"
	"sync"
)

// HTTP Status Codes
const (
	// Informational 1xx
	HTTP_STATUS_CONTINUE            = 100
	HTTP_STATUS_SWITCHING_PROTOCOLS = 101

	// Successful 2xx
	HTTP_STATUS_OK                            = 200
	HTTP_STATUS_CREATED                       = 201
	HTTP_STATUS_ACCEPTED                      = 202
	HTTP_STATUS_NON_AUTHORITATIVE_INFORMATION = 203
	HTTP_STATUS_NO_CONTENT                    = 204
	HTTP_STATUS_RESET_CONTENT                 = 205
	HTTP_STATUS_PARTIAL_CONTENT               = 206

	// Redirection 3xx
	HTTP_STATUS_MULTIPLE_CHOICES   = 300
	HTTP_STATUS_MOVE_PERMANENTLY   = 301
	HTTP_STATUS_FOUND              = 302
	HTTP_STATUS_SEE_OTHER          = 303
	HTTP_STATUS_NOT_MODIFIED       = 304
	HTTP_STATUS_USE_PROXY          = 305
	HTTP_STATUS_TEMPORARY_REDIRECT = 307

	// Client Error 4xx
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
	HTTP_STATUS_REQUEST_URI_TOO_LARGE           = 414
	HTTP_STATUS_UNSUPPORTED_MEDIA_TYPE          = 415
	HTTP_STATUS_REQUEST_RANGE_NOT_SATISFIABLE   = 416
	HTTP_STATUS_EXPECTATION_FAILED              = 417
	HTTP_STATUS_UNPROCESSABLE_ENTITY            = 422
	HTTP_STATUS_TOO_MANY_REQUESTS               = 429

	// Server Error 5xx
	HTTP_STATUS_INTERNAL_SERVER_ERROR = 500
	HTTP_STATUS_NOT_IMPLEMENTED       = 501
	HTTP_STATUS_BAD_GATEWAY           = 502
	HTTP_STATUS_SERVICE_UNAVAILABLE   = 503
	HTTP_STATUS_GATEWAY_TIMEOUT       = 504
	HTTP_STATUS_VERSION_NOT_SUPPORTED = 505
)

var statusPhrases = map[int]string{
	// 1xx
	100: "Continue",
	101: "Switching Protocols",

	// 2xx
	200: "OK",
	201: "Created",
	202: "Accepted",
	203: "Non-Authoritative Information",
	204: "No Content",
	205: "Reset Content",
	206: "Partial Content",

	// 3xx
	300: "Multiple Choices",
	301: "Moved Permanently",
	302: "Found",
	303: "See Other",
	304: "Not Modified",
	305: "Use Proxy",
	307: "Temporary Redirect",
	308: "Permanent Redirect",

	// 4xx
	400: "Bad Request",
	401: "Unauthorized",
	402: "Payment Required",
	403: "Forbidden",
	404: "Not Found",
	405: "Method Not Allowed",
	406: "Not Acceptable",
	407: "Proxy Authentication Required",
	408: "Request Timeout",
	409: "Conflict",
	410: "Gone",
	411: "Length Required",
	412: "Precondition Failed",
	413: "Request Entity Too Large",
	414: "Request-URI Too Long",
	415: "Unsupported Media Type",
	416: "Requested Range Not Satisfiable",
	417: "Expectation Failed",
	418: "I'm a teapot",
	421: "Misdirected Request",
	422: "Unprocessable Entity",
	423: "Locked",
	424: "Failed Dependency",
	426: "Upgrade Required",
	428: "Precondition Required",
	429: "Too Many Requests",
	431: "Request Header Fields Too Large",
	451: "Unavailable For Legal Reasons",

	// 5xx
	500: "Internal Server Error",
	501: "Not Implemented",
	502: "Bad Gateway",
	503: "Service Unavailable",
	504: "Gateway Timeout",
	505: "HTTP Version Not Supported",
	506: "Variant Also Negotiates",
	507: "Insufficient Storage",
	508: "Loop Detected",
	510: "Not Extended",
	511: "Network Authentication Required",
}

var unknownStatusMu sync.Mutex
var unknownStatusCache = make(map[int]string)

// HttpReasonPhrase returns the reason phrase for a status code
// Never returns nil
func HttpReasonPhrase(statusCode int) string {
	if phrase, ok := statusPhrases[statusCode]; ok {
		return phrase
	}

	// Cache unknown status codes
	unknownStatusMu.Lock()
	defer unknownStatusMu.Unlock()

	if phrase, ok := unknownStatusCache[statusCode]; ok {
		return phrase
	}

	phrase := fmt.Sprintf("Unknown status code (%d)", statusCode)
	unknownStatusCache[statusCode] = phrase
	return phrase
}

// ErrorCodeToStatusCode converts brpc error code to HTTP status code
func ErrorCodeToStatusCode(errorCode int) int {
	// Map common error codes to HTTP status codes
	switch errorCode {
	case 0:
		return HTTP_STATUS_OK
	case 1: // ENOSERVICE
		return HTTP_STATUS_NOT_FOUND
	case 2: // ENOMETHOD
		return HTTP_STATUS_NOT_FOUND
	case 3: // EREQUEST
		return HTTP_STATUS_BAD_REQUEST
	case 4: // EAUTH
		return HTTP_STATUS_UNAUTHORIZED
	case 5: // ETOOMANYFAILS
		return HTTP_STATUS_SERVICE_UNAVAILABLE
	case 6: // EBACKUPREQUEST
		return HTTP_STATUS_SERVICE_UNAVAILABLE
	case 7: // ERPCTIMEDOUT
		return HTTP_STATUS_GATEWAY_TIMEOUT
	case 8: // EFAILEDSOCKET
		return HTTP_STATUS_BAD_GATEWAY
	case 9: // EHTTP
		return HTTP_STATUS_BAD_REQUEST
	case 10: // EOVERCROWDED
		return HTTP_STATUS_SERVICE_UNAVAILABLE
	case 11: // ERTMPPUBLISHABLE
		return HTTP_STATUS_INTERNAL_SERVER_ERROR
	case 12: // ERTMPCREATESTREAM
		return HTTP_STATUS_INTERNAL_SERVER_ERROR
	case 13: // EEOF
		return HTTP_STATUS_BAD_GATEWAY
	case 14: // EUNUSED
		return HTTP_STATUS_INTERNAL_SERVER_ERROR
	case 15: // ESSL
		return HTTP_STATUS_BAD_REQUEST
	case 16: // EH2RUNOUTSTREAMS
		return HTTP_STATUS_SERVICE_UNAVAILABLE
	case 17: // EREJECT
		return HTTP_STATUS_SERVICE_UNAVAILABLE
	default:
		return HTTP_STATUS_INTERNAL_SERVER_ERROR
	}
}

// IsInformational returns true if status code is 1xx
func IsInformational(statusCode int) bool {
	return statusCode >= 100 && statusCode < 200
}

// IsSuccessful returns true if status code is 2xx
func IsSuccessful(statusCode int) bool {
	return statusCode >= 200 && statusCode < 300
}

// IsRedirection returns true if status code is 3xx
func IsRedirection(statusCode int) bool {
	return statusCode >= 300 && statusCode < 400
}

// IsClientError returns true if status code is 4xx
func IsClientError(statusCode int) bool {
	return statusCode >= 400 && statusCode < 500
}

// IsServerError returns true if status code is 5xx
func IsServerError(statusCode int) bool {
	return statusCode >= 500 && statusCode < 600
}

// IsError returns true if status code indicates an error (4xx or 5xx)
func IsError(statusCode int) bool {
	return statusCode >= 400
}
