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

	"go-brpc/brpc/restful"
)

func TestRestfulMethodPathParsing(t *testing.T) {
	tests := []struct {
		pattern  string
		path     string
		expected bool
		params   map[string]string
	}{
		{"/users/{id}", "/users/123", true, map[string]string{"id": "123"}},
		{"/users/{id}/posts/{post_id}", "/users/123/posts/456", true, map[string]string{"id": "123", "post_id": "456"}},
		{"/api/v1/items", "/api/v1/items", true, map[string]string{}},
		{"/users/{id}", "/users", false, nil},
		{"/users/{id}", "/users/123/extra", false, nil},
		{"/items/{*path}", "/items/a/b/c", true, map[string]string{"path": "a/b/c"}},
	}

	for _, tt := range tests {
		rp := restful.NewRestfulMethodPath(tt.pattern)
		params := make(map[string]string)
		matched := rp.Match(tt.path, params)

		if matched != tt.expected {
			t.Errorf("Pattern %s, path %s: expected match=%v, got %v", tt.pattern, tt.path, tt.expected, matched)
		}

		if matched && tt.expected {
			for key, expectedVal := range tt.params {
				if params[key] != expectedVal {
					t.Errorf("Pattern %s, path %s: expected param %s=%s, got %s", tt.pattern, tt.path, key, expectedVal, params[key])
				}
			}
		}
	}
}

func TestRestfulMapping(t *testing.T) {
	rm := restful.NewRestfulMapping()

	// Add mappings
	rm.AddMapping("GET", "/users", "UserService", "List")
	rm.AddMapping("GET", "/users/{id}", "UserService", "Get")
	rm.AddMapping("POST", "/users", "UserService", "Create")
	rm.AddMapping("PUT", "/users/{id}", "UserService", "Update")
	rm.AddMapping("DELETE", "/users/{id}", "UserService", "Delete")

	// Test matches
	tests := []struct {
		method      string
		path        string
		expService  string
		expMethod   string
		expFound    bool
	}{
		{"GET", "/users", "UserService", "List", true},
		{"GET", "/users/123", "UserService", "Get", true},
		{"POST", "/users", "UserService", "Create", true},
		{"PUT", "/users/456", "UserService", "Update", true},
		{"DELETE", "/users/789", "UserService", "Delete", true},
		{"PATCH", "/users/123", "", "", false},
		{"GET", "/products", "", "", false},
	}

	for _, tt := range tests {
		params := make(map[string]string)
		service, method, found := rm.Match(tt.method, tt.path, params)

		if found != tt.expFound {
			t.Errorf("Method %s, Path %s: expected found=%v, got %v", tt.method, tt.path, tt.expFound, found)
		}

		if found {
			if service != tt.expService {
				t.Errorf("Method %s, Path %s: expected service=%s, got %s", tt.method, tt.path, tt.expService, service)
			}
			if method != tt.expMethod {
				t.Errorf("Method %s, Path %s: expected method=%s, got %s", tt.method, tt.path, tt.expMethod, method)
			}
		}
	}
}

func TestRestfulMap(t *testing.T) {
	rm := restful.NewRestfulMap()

	// Add routes
	rm.AddRoute("GET", "/api/items", "ItemService", "List")
	rm.AddRoute("GET", "/api/items/{id}", "ItemService", "Get")
	rm.AddRoute("POST", "/api/items", "ItemService", "Create")

	// Find routes
	tests := []struct {
		method   string
		path     string
		expected bool
	}{
		{"GET", "/api/items", true},
		{"GET", "/api/items/1", true},
		{"POST", "/api/items", true},
		{"DELETE", "/api/items/1", false},
	}

	for _, tt := range tests {
		params := make(map[string]string)
		_, _, found := rm.FindRoute(tt.method, tt.path, params)
		if found != tt.expected {
			t.Errorf("Method %s, Path %s: expected found=%v, got %v", tt.method, tt.path, tt.expected, found)
		}
	}
}

func TestRestfulPatternSorting(t *testing.T) {
	rm := restful.NewRestfulMapping()

	// Add patterns in non-sorted order
	rm.AddMapping("GET", "/users/{id}/posts/{pid}", "UserService", "GetPost")
	rm.AddMapping("GET", "/users/{id}", "UserService", "Get")
	rm.AddMapping("GET", "/users", "UserService", "List")
	rm.AddMapping("GET", "/users/{id}/posts", "UserService", "ListPosts")

	// More specific patterns should match first
	params := make(map[string]string)
	_, method, found := rm.Match("GET", "/users/123/posts/456", params)
	if !found || method != "GetPost" {
		t.Errorf("Expected GetPost, got %s, found=%v", method, found)
	}

	params = make(map[string]string)
	_, method, found = rm.Match("GET", "/users/123/posts", params)
	if !found || method != "ListPosts" {
		t.Errorf("Expected ListPosts, got %s, found=%v", method, found)
	}
}

func TestRestfulMappingParams(t *testing.T) {
	rm := restful.NewRestfulMapping()
	rm.AddMapping("GET", "/orders/{order_id}/items/{item_id}", "OrderService", "GetItem")

	params := make(map[string]string)
	_, _, found := rm.Match("GET", "/orders/ORD-001/items/ITEM-002", params)

	if !found {
		t.Fatal("Should find the route")
	}

	if params["order_id"] != "ORD-001" {
		t.Errorf("Expected order_id=ORD-001, got %s", params["order_id"])
	}

	if params["item_id"] != "ITEM-002" {
		t.Errorf("Expected item_id=ITEM-002, got %s", params["item_id"])
	}
}
