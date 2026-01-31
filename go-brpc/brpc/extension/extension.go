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

// Package extension provides a global registry for user-extended instances
package extension

import (
	"bytes"
	"fmt"
	"strings"
	"sync"
)

// Extension is a global map from string to user-extended instances.
// It's used by NamingService, LoadBalancer, Protocol, etc. to maintain
// globally available instances.
// All names are case-insensitive. Names are printed in lowercase.
type Extension[T any] struct {
	mu          sync.RWMutex
	instanceMap map[string]T
}

// NewExtension creates a new Extension registry
func NewExtension[T any]() *Extension[T] {
	return &Extension[T]{
		instanceMap: make(map[string]T),
	}
}

// Register registers an instance with a name.
// Returns 0 on success, -1 if the name already exists.
func (e *Extension[T]) Register(name string, instance T) int {
	name = strings.ToLower(name)
	
	e.mu.Lock()
	defer e.mu.Unlock()
	
	if _, exists := e.instanceMap[name]; exists {
		return -1
	}
	
	e.instanceMap[name] = instance
	return 0
}

// RegisterOrDie registers an instance with a name.
// Panics if the name already exists.
func (e *Extension[T]) RegisterOrDie(name string, instance T) {
	if e.Register(name, instance) != 0 {
		panic(fmt.Sprintf("Extension: name '%s' already registered", name))
	}
}

// Find finds an instance by name (case-insensitive).
// Returns the instance and true if found, zero value and false otherwise.
func (e *Extension[T]) Find(name string) (T, bool) {
	name = strings.ToLower(name)
	
	e.mu.RLock()
	defer e.mu.RUnlock()
	
	instance, ok := e.instanceMap[name]
	return instance, ok
}

// List writes all registered names to the buffer, separated by the given separator.
func (e *Extension[T]) List(buf *bytes.Buffer, separator byte) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	
	first := true
	for name := range e.instanceMap {
		if !first {
			buf.WriteByte(separator)
		}
		buf.WriteString(name)
		first = false
	}
}

// ListNames returns all registered names.
func (e *Extension[T]) ListNames() []string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	
	names := make([]string, 0, len(e.instanceMap))
	for name := range e.instanceMap {
		names = append(names, name)
	}
	return names
}

// Count returns the number of registered instances.
func (e *Extension[T]) Count() int {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return len(e.instanceMap)
}

// Unregister removes an instance by name.
// Returns true if the instance was found and removed.
func (e *Extension[T]) Unregister(name string) bool {
	name = strings.ToLower(name)
	
	e.mu.Lock()
	defer e.mu.Unlock()
	
	if _, exists := e.instanceMap[name]; exists {
		delete(e.instanceMap, name)
		return true
	}
	return false
}

// Global extension registries for common types
var (
	namingServiceExtension   *Extension[NamingServiceFactory]
	loadBalancerExtension    *Extension[LoadBalancerFactory]
	protocolExtension        *Extension[ProtocolFactory]
	compressorExtension      *Extension[CompressorFactory]
	authenticatorExtension   *Extension[AuthenticatorFactory]
	concurrencyLimiterExtension *Extension[ConcurrencyLimiterFactory]
	
	initOnce sync.Once
)

// Factory interfaces for creating instances

// NamingServiceFactory creates NamingService instances
type NamingServiceFactory interface {
	Create() interface{}
}

// LoadBalancerFactory creates LoadBalancer instances
type LoadBalancerFactory interface {
	Create() interface{}
}

// ProtocolFactory creates Protocol instances
type ProtocolFactory interface {
	Create() interface{}
}

// CompressorFactory creates Compressor instances
type CompressorFactory interface {
	Create() interface{}
}

// AuthenticatorFactory creates Authenticator instances
type AuthenticatorFactory interface {
	Create() interface{}
}

// ConcurrencyLimiterFactory creates ConcurrencyLimiter instances
type ConcurrencyLimiterFactory interface {
	Create() interface{}
}

func initExtensions() {
	initOnce.Do(func() {
		namingServiceExtension = NewExtension[NamingServiceFactory]()
		loadBalancerExtension = NewExtension[LoadBalancerFactory]()
		protocolExtension = NewExtension[ProtocolFactory]()
		compressorExtension = NewExtension[CompressorFactory]()
		authenticatorExtension = NewExtension[AuthenticatorFactory]()
		concurrencyLimiterExtension = NewExtension[ConcurrencyLimiterFactory]()
	})
}

// GetNamingServiceExtension returns the global NamingService extension registry
func GetNamingServiceExtension() *Extension[NamingServiceFactory] {
	initExtensions()
	return namingServiceExtension
}

// GetLoadBalancerExtension returns the global LoadBalancer extension registry
func GetLoadBalancerExtension() *Extension[LoadBalancerFactory] {
	initExtensions()
	return loadBalancerExtension
}

// GetProtocolExtension returns the global Protocol extension registry
func GetProtocolExtension() *Extension[ProtocolFactory] {
	initExtensions()
	return protocolExtension
}

// GetCompressorExtension returns the global Compressor extension registry
func GetCompressorExtension() *Extension[CompressorFactory] {
	initExtensions()
	return compressorExtension
}

// GetAuthenticatorExtension returns the global Authenticator extension registry
func GetAuthenticatorExtension() *Extension[AuthenticatorFactory] {
	initExtensions()
	return authenticatorExtension
}

// GetConcurrencyLimiterExtension returns the global ConcurrencyLimiter extension registry
func GetConcurrencyLimiterExtension() *Extension[ConcurrencyLimiterFactory] {
	initExtensions()
	return concurrencyLimiterExtension
}

// SimpleFactory is a simple implementation of factory interface
type SimpleFactory[T any] struct {
	createFunc func() T
}

// NewSimpleFactory creates a new SimpleFactory
func NewSimpleFactory[T any](createFunc func() T) *SimpleFactory[T] {
	return &SimpleFactory[T]{createFunc: createFunc}
}

// Create creates a new instance
func (f *SimpleFactory[T]) Create() interface{} {
	return f.createFunc()
}
