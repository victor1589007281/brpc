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

	"github.com/apache/brpc/go-brpc/brpc/uri"
)

func TestURIParse(t *testing.T) {
	u, err := uri.Parse("http://user:pass@example.com:8080/path/to/resource?foo=bar&baz=qux#section")
	if err != nil {
		t.Fatalf("Failed to parse URI: %v", err)
	}
	
	if u.Scheme() != "http" {
		t.Errorf("Expected scheme 'http', got '%s'", u.Scheme())
	}
	
	if u.Host() != "example.com" {
		t.Errorf("Expected host 'example.com', got '%s'", u.Host())
	}
	
	if u.Port() != 8080 {
		t.Errorf("Expected port 8080, got %d", u.Port())
	}
	
	if u.Path() != "/path/to/resource" {
		t.Errorf("Expected path '/path/to/resource', got '%s'", u.Path())
	}
	
	if u.Fragment() != "section" {
		t.Errorf("Expected fragment 'section', got '%s'", u.Fragment())
	}
	
	foo := u.GetQuery("foo")
	if foo == nil || *foo != "bar" {
		t.Errorf("Expected query foo='bar'")
	}
	
	baz := u.GetQuery("baz")
	if baz == nil || *baz != "qux" {
		t.Errorf("Expected query baz='qux'")
	}
}

func TestURIModification(t *testing.T) {
	u := uri.New()
	u.SetScheme("https")
	u.SetHost("api.example.com")
	u.SetPort(443)
	u.SetPath("/v1/users")
	u.SetQuery("limit", "10")
	u.SetQuery("offset", "20")
	
	if u.QueryCount() != 2 {
		t.Errorf("Expected 2 queries, got %d", u.QueryCount())
	}
	
	u.RemoveQuery("offset")
	if u.QueryCount() != 1 {
		t.Errorf("Expected 1 query after removal, got %d", u.QueryCount())
	}
	
	str := u.String()
	if str == "" {
		t.Error("URI string should not be empty")
	}
}

func TestURIH2Path(t *testing.T) {
	u := uri.New()
	u.SetH2Path("/api/v1?key=value#section")
	
	if u.Path() != "/api/v1" {
		t.Errorf("Expected path '/api/v1', got '%s'", u.Path())
	}
	
	key := u.GetQuery("key")
	if key == nil || *key != "value" {
		t.Errorf("Expected query key='value'")
	}
	
	if u.Fragment() != "section" {
		t.Errorf("Expected fragment 'section', got '%s'", u.Fragment())
	}
	
	h2Path := u.GenerateH2Path()
	if h2Path != "/api/v1?key=value#section" {
		t.Errorf("Unexpected H2 path: %s", h2Path)
	}
}

func TestQuerySplitter(t *testing.T) {
	query := "a=1&b=2&c=3"
	splitter := uri.NewQuerySplitter(query)
	
	count := 0
	for splitter.Next() {
		count++
		key := splitter.Key()
		value := splitter.Value()
		
		switch key {
		case "a":
			if value != "1" {
				t.Errorf("Expected a=1, got a=%s", value)
			}
		case "b":
			if value != "2" {
				t.Errorf("Expected b=2, got b=%s", value)
			}
		case "c":
			if value != "3" {
				t.Errorf("Expected c=3, got c=%s", value)
			}
		}
	}
	
	if count != 3 {
		t.Errorf("Expected 3 pairs, got %d", count)
	}
}

func TestQueryRemover(t *testing.T) {
	query := "a=1&b=2&c=3"
	remover := uri.NewQueryRemover(query)
	
	for remover.Next() {
		if remover.Key() == "b" {
			remover.RemoveCurrentKeyAndValue()
		}
	}
	
	modified := remover.ModifiedQuery()
	if modified != "a=1&c=3" {
		t.Errorf("Expected 'a=1&c=3', got '%s'", modified)
	}
}

func TestAppendQuery(t *testing.T) {
	// Empty query
	query := ""
	uri.AppendQuery(&query, "foo", "bar")
	if query != "foo=bar" {
		t.Errorf("Expected 'foo=bar', got '%s'", query)
	}
	
	// Existing query
	uri.AppendQuery(&query, "baz", "qux")
	if query != "foo=bar&baz=qux" {
		t.Errorf("Expected 'foo=bar&baz=qux', got '%s'", query)
	}
	
	// Path with ?
	path := "/api?"
	uri.AppendQuery(&path, "key", "value")
	if path != "/api?key=value" {
		t.Errorf("Expected '/api?key=value', got '%s'", path)
	}
}

func TestParseURL(t *testing.T) {
	scheme, host, port, err := uri.ParseURL("https://example.com:9090/path")
	if err != nil {
		t.Fatalf("ParseURL failed: %v", err)
	}
	
	if scheme != "https" {
		t.Errorf("Expected scheme 'https', got '%s'", scheme)
	}
	if host != "example.com" {
		t.Errorf("Expected host 'example.com', got '%s'", host)
	}
	if port != 9090 {
		t.Errorf("Expected port 9090, got %d", port)
	}
}
