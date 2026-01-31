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

// Package restful provides RESTful routing support
package restful

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"
)

// RestfulMethodPath represents a parsed RESTful path
type RestfulMethodPath struct {
	ServiceName string
	Prefix      string
	Postfix     string
	HasWildcard bool
	Pattern     *regexp.Regexp
}

// String returns the string representation of the path
func (p *RestfulMethodPath) String() string {
	if p.HasWildcard {
		return p.Prefix + "*" + p.Postfix
	}
	return p.Prefix + p.Postfix
}

// RestfulMapping maps a path to a method name
type RestfulMapping struct {
	Path       RestfulMethodPath
	MethodName string
}

// MethodProperty holds method information
type MethodProperty struct {
	ServiceName string
	MethodName  string
	Handler     interface{}
	Path        RestfulMethodPath
}

// ParseRestfulPath parses a RESTful path string into RestfulMethodPath
// Examples:
//   /api/users => ServiceName: "api", Prefix: "/users"
//   /api/users/* => ServiceName: "api", Prefix: "/users/", HasWildcard: true
//   /api/users/{id} => ServiceName: "api", Prefix: "/users/", HasWildcard: true
func ParseRestfulPath(pathIn string) (*RestfulMethodPath, error) {
	pathIn = strings.TrimSpace(pathIn)
	if pathIn == "" {
		return nil, fmt.Errorf("empty path")
	}
	
	// Ensure path starts with /
	if !strings.HasPrefix(pathIn, "/") {
		pathIn = "/" + pathIn
	}
	
	result := &RestfulMethodPath{}
	
	// Find service name (first path component)
	parts := strings.SplitN(pathIn[1:], "/", 2)
	result.ServiceName = parts[0]
	
	if len(parts) > 1 {
		remaining := "/" + parts[1]
		
		// Check for wildcards
		if strings.Contains(remaining, "*") {
			result.HasWildcard = true
			idx := strings.Index(remaining, "*")
			result.Prefix = remaining[:idx]
			result.Postfix = remaining[idx+1:]
		} else if strings.Contains(remaining, "{") {
			// Path parameter like {id}
			result.HasWildcard = true
			// Convert {param} to regex
			re := regexp.MustCompile(`\{[^}]+\}`)
			patternStr := re.ReplaceAllString(remaining, `([^/]+)`)
			pattern, err := regexp.Compile("^" + patternStr + "$")
			if err != nil {
				return nil, fmt.Errorf("invalid path pattern: %v", err)
			}
			result.Pattern = pattern
			
			idx := strings.Index(remaining, "{")
			result.Prefix = remaining[:idx]
			lastIdx := strings.LastIndex(remaining, "}")
			if lastIdx < len(remaining)-1 {
				result.Postfix = remaining[lastIdx+1:]
			}
		} else {
			result.Prefix = remaining
		}
	}
	
	return result, nil
}

// ParseRestfulMappings parses mapping string like "PATH1 => NAME1, PATH2 => NAME2"
func ParseRestfulMappings(mappings string) ([]RestfulMapping, error) {
	if mappings == "" {
		return nil, nil
	}
	
	var result []RestfulMapping
	
	// Split by comma
	parts := strings.Split(mappings, ",")
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		
		// Split by =>
		kv := strings.SplitN(part, "=>", 2)
		if len(kv) != 2 {
			return nil, fmt.Errorf("invalid mapping: %s", part)
		}
		
		path, err := ParseRestfulPath(strings.TrimSpace(kv[0]))
		if err != nil {
			return nil, fmt.Errorf("invalid path in mapping: %v", err)
		}
		
		result = append(result, RestfulMapping{
			Path:       *path,
			MethodName: strings.TrimSpace(kv[1]),
		})
	}
	
	return result, nil
}

// RestfulMap stores paths under the same service name
type RestfulMap struct {
	mu          sync.RWMutex
	serviceName string
	methods     map[string]*MethodProperty
	sortedPaths []*MethodProperty
}

// NewRestfulMap creates a new RestfulMap
func NewRestfulMap(serviceName string) *RestfulMap {
	return &RestfulMap{
		serviceName: serviceName,
		methods:     make(map[string]*MethodProperty),
	}
}

// AddMethod adds a method to the map
func (m *RestfulMap) AddMethod(path RestfulMethodPath, methodName string, handler interface{}) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	key := path.String()
	if _, exists := m.methods[key]; exists {
		return fmt.Errorf("path already registered: %s", key)
	}
	
	prop := &MethodProperty{
		ServiceName: m.serviceName,
		MethodName:  methodName,
		Handler:     handler,
		Path:        path,
	}
	
	m.methods[key] = prop
	return nil
}

// RemoveByPathString removes a method by path string
func (m *RestfulMap) RemoveByPathString(path string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	if _, exists := m.methods[path]; exists {
		delete(m.methods, path)
		return 1
	}
	return 0
}

// ClearMethods removes all methods
func (m *RestfulMap) ClearMethods() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.methods = make(map[string]*MethodProperty)
	m.sortedPaths = nil
}

// PrepareForFinding sorts paths for efficient lookup
func (m *RestfulMap) PrepareForFinding() {
	m.mu.Lock()
	defer m.mu.Unlock()
	
	m.sortedPaths = make([]*MethodProperty, 0, len(m.methods))
	for _, prop := range m.methods {
		m.sortedPaths = append(m.sortedPaths, prop)
	}
	
	// Sort by prefix length (longest first) for most specific match
	sort.Slice(m.sortedPaths, func(i, j int) bool {
		return len(m.sortedPaths[i].Path.Prefix) > len(m.sortedPaths[j].Path.Prefix)
	})
}

// FindMethodProperty finds a method by path
func (m *RestfulMap) FindMethodProperty(methodPath string) (*MethodProperty, string) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	
	for _, prop := range m.sortedPaths {
		unresolved := m.matchPath(methodPath, &prop.Path)
		if unresolved != "" || methodPath == prop.Path.Prefix+prop.Path.Postfix {
			return prop, unresolved
		}
	}
	
	return nil, ""
}

func (m *RestfulMap) matchPath(input string, path *RestfulMethodPath) string {
	// Exact match
	if !path.HasWildcard {
		if input == path.Prefix+path.Postfix {
			return ""
		}
		return ""
	}
	
	// Pattern match
	if path.Pattern != nil {
		if path.Pattern.MatchString(input) {
			return input
		}
		return ""
	}
	
	// Prefix match with wildcard
	if strings.HasPrefix(input, path.Prefix) {
		remaining := input[len(path.Prefix):]
		if path.Postfix == "" {
			return remaining
		}
		if strings.HasSuffix(remaining, path.Postfix) {
			return remaining[:len(remaining)-len(path.Postfix)]
		}
	}
	
	return ""
}

// ServiceName returns the service name
func (m *RestfulMap) ServiceName() string {
	return m.serviceName
}

// Size returns the number of methods
func (m *RestfulMap) Size() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.methods)
}

// RestfulRouter routes requests to handlers based on RESTful paths
type RestfulRouter struct {
	mu       sync.RWMutex
	services map[string]*RestfulMap
}

// NewRestfulRouter creates a new RestfulRouter
func NewRestfulRouter() *RestfulRouter {
	return &RestfulRouter{
		services: make(map[string]*RestfulMap),
	}
}

// AddMapping adds a RESTful mapping
func (r *RestfulRouter) AddMapping(mapping RestfulMapping, handler interface{}) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	
	serviceName := mapping.Path.ServiceName
	restfulMap, ok := r.services[serviceName]
	if !ok {
		restfulMap = NewRestfulMap(serviceName)
		r.services[serviceName] = restfulMap
	}
	
	return restfulMap.AddMethod(mapping.Path, mapping.MethodName, handler)
}

// AddMappingsFromString parses and adds multiple mappings
func (r *RestfulRouter) AddMappingsFromString(mappings string, handler interface{}) error {
	parsed, err := ParseRestfulMappings(mappings)
	if err != nil {
		return err
	}
	
	for _, mapping := range parsed {
		if err := r.AddMapping(mapping, handler); err != nil {
			return err
		}
	}
	
	return nil
}

// Prepare prepares all services for finding
func (r *RestfulRouter) Prepare() {
	r.mu.Lock()
	defer r.mu.Unlock()
	
	for _, service := range r.services {
		service.PrepareForFinding()
	}
}

// Route finds the handler for a path
func (r *RestfulRouter) Route(path string) (*MethodProperty, string) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	
	// Parse service name from path
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	
	parts := strings.SplitN(path[1:], "/", 2)
	if len(parts) == 0 {
		return nil, ""
	}
	
	serviceName := parts[0]
	restfulMap, ok := r.services[serviceName]
	if !ok {
		return nil, ""
	}
	
	return restfulMap.FindMethodProperty(path)
}
