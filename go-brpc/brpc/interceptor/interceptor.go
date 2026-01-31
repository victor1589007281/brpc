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

// Package interceptor provides request interception functionality
package interceptor

import (
	"github.com/apache/brpc/go-brpc/brpc/controller"
)

// Interceptor defines the interface for server-side request interception.
// Interceptors are called before the actual RPC handler to allow
// request validation, authentication, rate limiting, etc.
type Interceptor interface {
	// Accept returns true if the request should be accepted.
	// If returning false, errorCode and errorText will be sent to the client.
	Accept(cntl *controller.Controller) (accept bool, errorCode int, errorText string)
}

// InterceptorChain chains multiple interceptors together
type InterceptorChain struct {
	interceptors []Interceptor
}

// NewInterceptorChain creates a new interceptor chain
func NewInterceptorChain(interceptors ...Interceptor) *InterceptorChain {
	return &InterceptorChain{
		interceptors: interceptors,
	}
}

// Add adds an interceptor to the chain
func (c *InterceptorChain) Add(i Interceptor) {
	c.interceptors = append(c.interceptors, i)
}

// Accept runs all interceptors in order.
// Returns false on first rejection.
func (c *InterceptorChain) Accept(cntl *controller.Controller) (bool, int, string) {
	for _, interceptor := range c.interceptors {
		accept, errCode, errText := interceptor.Accept(cntl)
		if !accept {
			return false, errCode, errText
		}
	}
	return true, 0, ""
}

// RateLimitInterceptor rejects requests when rate limit is exceeded
type RateLimitInterceptor struct {
	limiter RateLimiter
	errorCode int
	errorText string
}

// RateLimiter defines the rate limiting interface
type RateLimiter interface {
	Allow() bool
}

// NewRateLimitInterceptor creates a new rate limit interceptor
func NewRateLimitInterceptor(limiter RateLimiter, errorCode int, errorText string) *RateLimitInterceptor {
	return &RateLimitInterceptor{
		limiter:   limiter,
		errorCode: errorCode,
		errorText: errorText,
	}
}

// Accept implements Interceptor
func (i *RateLimitInterceptor) Accept(cntl *controller.Controller) (bool, int, string) {
	if i.limiter.Allow() {
		return true, 0, ""
	}
	return false, i.errorCode, i.errorText
}

// AuthInterceptor validates authentication
type AuthInterceptor struct {
	validator AuthValidator
	errorCode int
	errorText string
}

// AuthValidator validates authentication credentials
type AuthValidator interface {
	Validate(cntl *controller.Controller) bool
}

// NewAuthInterceptor creates a new auth interceptor
func NewAuthInterceptor(validator AuthValidator, errorCode int, errorText string) *AuthInterceptor {
	return &AuthInterceptor{
		validator: validator,
		errorCode: errorCode,
		errorText: errorText,
	}
}

// Accept implements Interceptor
func (i *AuthInterceptor) Accept(cntl *controller.Controller) (bool, int, string) {
	if i.validator.Validate(cntl) {
		return true, 0, ""
	}
	return false, i.errorCode, i.errorText
}

// IPWhitelistInterceptor allows only whitelisted IPs
type IPWhitelistInterceptor struct {
	whitelist map[string]bool
	errorCode int
	errorText string
}

// NewIPWhitelistInterceptor creates a new IP whitelist interceptor
func NewIPWhitelistInterceptor(ips []string, errorCode int, errorText string) *IPWhitelistInterceptor {
	whitelist := make(map[string]bool)
	for _, ip := range ips {
		whitelist[ip] = true
	}
	return &IPWhitelistInterceptor{
		whitelist: whitelist,
		errorCode: errorCode,
		errorText: errorText,
	}
}

// Accept implements Interceptor
func (i *IPWhitelistInterceptor) Accept(cntl *controller.Controller) (bool, int, string) {
	addr := cntl.RemoteAddr()
	if addr == nil {
		return false, i.errorCode, i.errorText
	}
	
	// Extract IP from address
	ip := addr.String()
	// Remove port if present
	for j := len(ip) - 1; j >= 0; j-- {
		if ip[j] == ':' {
			ip = ip[:j]
			break
		}
	}
	
	if i.whitelist[ip] {
		return true, 0, ""
	}
	return false, i.errorCode, i.errorText
}

// LoggingInterceptor logs all requests
type LoggingInterceptor struct {
	logger Logger
}

// Logger is the logging interface
type Logger interface {
	Log(format string, args ...interface{})
}

// NewLoggingInterceptor creates a new logging interceptor
func NewLoggingInterceptor(logger Logger) *LoggingInterceptor {
	return &LoggingInterceptor{logger: logger}
}

// Accept implements Interceptor - always accepts but logs
func (i *LoggingInterceptor) Accept(cntl *controller.Controller) (bool, int, string) {
	if i.logger != nil {
		addr := "unknown"
		if cntl.RemoteAddr() != nil {
			addr = cntl.RemoteAddr().String()
		}
		i.logger.Log("Request from %s, method: %s", addr, cntl.MethodName())
	}
	return true, 0, ""
}

// MethodFilterInterceptor filters by method name
type MethodFilterInterceptor struct {
	allowedMethods map[string]bool
	deniedMethods  map[string]bool
	errorCode      int
	errorText      string
}

// NewMethodFilterInterceptor creates a new method filter interceptor
func NewMethodFilterInterceptor(allowed, denied []string, errorCode int, errorText string) *MethodFilterInterceptor {
	allowedMap := make(map[string]bool)
	for _, m := range allowed {
		allowedMap[m] = true
	}
	deniedMap := make(map[string]bool)
	for _, m := range denied {
		deniedMap[m] = true
	}
	return &MethodFilterInterceptor{
		allowedMethods: allowedMap,
		deniedMethods:  deniedMap,
		errorCode:      errorCode,
		errorText:      errorText,
	}
}

// Accept implements Interceptor
func (i *MethodFilterInterceptor) Accept(cntl *controller.Controller) (bool, int, string) {
	method := cntl.MethodName()
	
	// Check denied first
	if i.deniedMethods[method] {
		return false, i.errorCode, i.errorText
	}
	
	// If allowed list is empty, allow all (except denied)
	if len(i.allowedMethods) == 0 {
		return true, 0, ""
	}
	
	// Check allowed
	if i.allowedMethods[method] {
		return true, 0, ""
	}
	
	return false, i.errorCode, i.errorText
}

// FuncInterceptor wraps a function as an interceptor
type FuncInterceptor struct {
	fn func(*controller.Controller) (bool, int, string)
}

// NewFuncInterceptor creates a new function interceptor
func NewFuncInterceptor(fn func(*controller.Controller) (bool, int, string)) *FuncInterceptor {
	return &FuncInterceptor{fn: fn}
}

// Accept implements Interceptor
func (i *FuncInterceptor) Accept(cntl *controller.Controller) (bool, int, string) {
	return i.fn(cntl)
}
