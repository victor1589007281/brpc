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

package naming

import (
	"regexp"
	"strings"
)

// NamingServiceFilter filters servers from naming service
type NamingServiceFilter interface {
	// Accept returns true to take this server as a candidate
	// Returns false to filter it out
	Accept(server ServerNode) bool
}

// NoopFilter accepts all servers
type NoopFilter struct{}

// Accept always returns true
func (f *NoopFilter) Accept(server ServerNode) bool {
	return true
}

// TagFilter filters servers by tag
type TagFilter struct {
	requiredTags map[string]string
	excludeTags  map[string]string
}

// NewTagFilter creates a new TagFilter
func NewTagFilter() *TagFilter {
	return &TagFilter{
		requiredTags: make(map[string]string),
		excludeTags:  make(map[string]string),
	}
}

// RequireTag adds a required tag
func (f *TagFilter) RequireTag(key, value string) *TagFilter {
	f.requiredTags[key] = value
	return f
}

// ExcludeTag adds an excluded tag
func (f *TagFilter) ExcludeTag(key, value string) *TagFilter {
	f.excludeTags[key] = value
	return f
}

// Accept checks if server matches tag requirements
func (f *TagFilter) Accept(server ServerNode) bool {
	// Check required tags
	for key, value := range f.requiredTags {
		if server.Tag != key+"="+value && !strings.Contains(server.Tag, key+"="+value) {
			return false
		}
	}

	// Check excluded tags
	for key, value := range f.excludeTags {
		if server.Tag == key+"="+value || strings.Contains(server.Tag, key+"="+value) {
			return false
		}
	}

	return true
}

// ZoneFilter filters servers by zone/datacenter
type ZoneFilter struct {
	preferredZones []string
	allowedZones   []string
}

// NewZoneFilter creates a new ZoneFilter
func NewZoneFilter(preferredZones []string, allowedZones []string) *ZoneFilter {
	return &ZoneFilter{
		preferredZones: preferredZones,
		allowedZones:   allowedZones,
	}
}

// Accept checks if server is in allowed zones
func (f *ZoneFilter) Accept(server ServerNode) bool {
	if len(f.allowedZones) == 0 {
		return true
	}

	serverZone := extractZone(server)
	for _, zone := range f.allowedZones {
		if serverZone == zone {
			return true
		}
	}
	return false
}

// extractZone extracts zone from server tag
func extractZone(server ServerNode) string {
	// Parse zone from tag like "zone=us-west-1"
	parts := strings.Split(server.Tag, ",")
	for _, part := range parts {
		kv := strings.SplitN(part, "=", 2)
		if len(kv) == 2 && kv[0] == "zone" {
			return kv[1]
		}
	}
	return ""
}

// WeightFilter filters servers by weight threshold
type WeightFilter struct {
	minWeight int
}

// NewWeightFilter creates a new WeightFilter
func NewWeightFilter(minWeight int) *WeightFilter {
	return &WeightFilter{minWeight: minWeight}
}

// Accept checks if server weight is above threshold
func (f *WeightFilter) Accept(server ServerNode) bool {
	return server.Weight >= f.minWeight
}

// RegexFilter filters servers by regex pattern on address
type RegexFilter struct {
	pattern *regexp.Regexp
	include bool // true = include matching, false = exclude matching
}

// NewRegexFilter creates a new RegexFilter
func NewRegexFilter(pattern string, include bool) (*RegexFilter, error) {
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, err
	}
	return &RegexFilter{pattern: re, include: include}, nil
}

// Accept checks if server address matches pattern
func (f *RegexFilter) Accept(server ServerNode) bool {
	matches := f.pattern.MatchString(server.Addr)
	if f.include {
		return matches
	}
	return !matches
}

// CompositeFilter combines multiple filters with AND logic
type CompositeFilter struct {
	filters []NamingServiceFilter
}

// NewCompositeFilter creates a new CompositeFilter
func NewCompositeFilter(filters ...NamingServiceFilter) *CompositeFilter {
	return &CompositeFilter{filters: filters}
}

// Accept checks if server passes all filters
func (f *CompositeFilter) Accept(server ServerNode) bool {
	for _, filter := range f.filters {
		if !filter.Accept(server) {
			return false
		}
	}
	return true
}

// Add adds a filter to the composite
func (f *CompositeFilter) Add(filter NamingServiceFilter) {
	f.filters = append(f.filters, filter)
}

// OrFilter combines multiple filters with OR logic
type OrFilter struct {
	filters []NamingServiceFilter
}

// NewOrFilter creates a new OrFilter
func NewOrFilter(filters ...NamingServiceFilter) *OrFilter {
	return &OrFilter{filters: filters}
}

// Accept checks if server passes any filter
func (f *OrFilter) Accept(server ServerNode) bool {
	if len(f.filters) == 0 {
		return true
	}
	for _, filter := range f.filters {
		if filter.Accept(server) {
			return true
		}
	}
	return false
}

// FuncFilter wraps a function as NamingServiceFilter
type FuncFilter struct {
	fn func(ServerNode) bool
}

// NewFuncFilter creates a FuncFilter
func NewFuncFilter(fn func(ServerNode) bool) *FuncFilter {
	return &FuncFilter{fn: fn}
}

// Accept calls the wrapped function
func (f *FuncFilter) Accept(server ServerNode) bool {
	return f.fn(server)
}

// FilteredNamingService wraps a NamingService with a filter
type FilteredNamingService struct {
	service NamingService
	filter  NamingServiceFilter
}

// NewFilteredNamingService creates a new FilteredNamingService
func NewFilteredNamingService(service NamingService, filter NamingServiceFilter) *FilteredNamingService {
	return &FilteredNamingService{service: service, filter: filter}
}

// GetServers returns filtered servers
func (f *FilteredNamingService) GetServers(serviceName string) ([]ServerNode, error) {
	servers, err := f.service.GetServers(serviceName)
	if err != nil {
		return nil, err
	}

	filtered := make([]ServerNode, 0, len(servers))
	for _, server := range servers {
		if f.filter.Accept(server) {
			filtered = append(filtered, server)
		}
	}
	return filtered, nil
}

// Watch watches for service changes with filtering
func (f *FilteredNamingService) Watch(serviceName string, callback func([]ServerNode)) error {
	return f.service.Watch(serviceName, func(servers []ServerNode) {
		filtered := make([]ServerNode, 0, len(servers))
		for _, server := range servers {
			if f.filter.Accept(server) {
				filtered = append(filtered, server)
			}
		}
		callback(filtered)
	})
}

// Name returns the wrapped service name
func (f *FilteredNamingService) Name() string {
	return f.service.Name() + "_filtered"
}
