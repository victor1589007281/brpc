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

// Package uri provides URI parsing and manipulation
package uri

import (
	"bytes"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// URI represents a parsed URI
// Format: scheme://userinfo@host:port/path?query#fragment
type URI struct {
	scheme    string
	userInfo  string
	host      string
	port      int
	path      string
	query     string
	fragment  string
	queryMap  map[string]string
	queryModified bool
	lastError error
}

// New creates a new empty URI
func New() *URI {
	return &URI{
		port:     -1,
		queryMap: make(map[string]string),
	}
}

// Parse parses a URL string and returns a URI
func Parse(rawURL string) (*URI, error) {
	u := New()
	if err := u.SetHttpURL(rawURL); err != nil {
		return nil, err
	}
	return u, nil
}

// SetHttpURL parses the URL and sets internal fields
func (u *URI) SetHttpURL(rawURL string) error {
	rawURL = strings.TrimSpace(rawURL)
	
	// Reset
	u.scheme = ""
	u.userInfo = ""
	u.host = ""
	u.port = -1
	u.path = ""
	u.query = ""
	u.fragment = ""
	u.queryMap = make(map[string]string)
	u.queryModified = false
	u.lastError = nil

	if rawURL == "" {
		return nil
	}

	// Parse using Go's url package
	parsed, err := url.Parse(rawURL)
	if err != nil {
		u.lastError = err
		return err
	}

	u.scheme = parsed.Scheme
	u.host = parsed.Hostname()
	if portStr := parsed.Port(); portStr != "" {
		if port, err := strconv.Atoi(portStr); err == nil {
			u.port = port
		}
	}
	u.path = parsed.Path
	if u.path == "" {
		u.path = "/"
	}
	u.query = parsed.RawQuery
	u.fragment = parsed.Fragment
	if parsed.User != nil {
		u.userInfo = parsed.User.String()
	}

	// Initialize query map
	u.initQueryMap()

	return nil
}

// Swap exchanges internal fields with another URI
func (u *URI) Swap(other *URI) {
	*u, *other = *other, *u
}

// Clear resets the URI to its default state
func (u *URI) Clear() {
	u.scheme = ""
	u.userInfo = ""
	u.host = ""
	u.port = -1
	u.path = ""
	u.query = ""
	u.fragment = ""
	u.queryMap = make(map[string]string)
	u.queryModified = false
	u.lastError = nil
}

// Status returns the last error
func (u *URI) Status() error {
	return u.lastError
}

// Scheme returns the scheme (http, https, etc.)
func (u *URI) Scheme() string {
	return u.scheme
}

// SetScheme sets the scheme
func (u *URI) SetScheme(scheme string) {
	u.scheme = scheme
}

// Host returns the host
func (u *URI) Host() string {
	return u.host
}

// SetHost sets the host
func (u *URI) SetHost(host string) {
	u.host = host
}

// Port returns the port (-1 if not set)
func (u *URI) Port() int {
	return u.port
}

// SetPort sets the port
func (u *URI) SetPort(port int) {
	u.port = port
}

// Path returns the path
func (u *URI) Path() string {
	return u.path
}

// SetPath sets the path
func (u *URI) SetPath(path string) {
	u.path = path
}

// UserInfo returns the user info
func (u *URI) UserInfo() string {
	return u.userInfo
}

// Fragment returns the fragment
func (u *URI) Fragment() string {
	return u.fragment
}

// Query returns the query string
func (u *URI) Query() string {
	if u.queryModified {
		u.query = u.buildQueryString()
		u.queryModified = false
	}
	return u.query
}

// GetQuery returns the value for a query parameter
func (u *URI) GetQuery(key string) *string {
	if val, ok := u.queryMap[key]; ok {
		return &val
	}
	return nil
}

// SetQuery sets a query parameter
func (u *URI) SetQuery(key, value string) {
	u.queryMap[key] = value
	u.queryModified = true
}

// RemoveQuery removes a query parameter
func (u *URI) RemoveQuery(key string) int {
	if _, ok := u.queryMap[key]; ok {
		delete(u.queryMap, key)
		u.queryModified = true
		return 1
	}
	return 0
}

// QueryCount returns the number of query parameters
func (u *URI) QueryCount() int {
	return len(u.queryMap)
}

// QueryIterator returns all query parameters
func (u *URI) QueryIterator() map[string]string {
	// Return a copy
	result := make(map[string]string, len(u.queryMap))
	for k, v := range u.queryMap {
		result[k] = v
	}
	return result
}

// SetHostAndPort sets host and optional port from a string like "host:port" or "host"
func (u *URI) SetHostAndPort(hostAndPort string) {
	if idx := strings.LastIndex(hostAndPort, ":"); idx != -1 {
		u.host = hostAndPort[:idx]
		if port, err := strconv.Atoi(hostAndPort[idx+1:]); err == nil {
			u.port = port
		}
	} else {
		u.host = hostAndPort
		u.port = -1
	}
}

// SetH2Path sets path/query/fragment from a string like "path?query#fragment"
func (u *URI) SetH2Path(h2Path string) {
	u.path = ""
	u.query = ""
	u.fragment = ""
	u.queryMap = make(map[string]string)
	u.queryModified = false

	// Extract fragment
	if idx := strings.Index(h2Path, "#"); idx != -1 {
		u.fragment = h2Path[idx+1:]
		h2Path = h2Path[:idx]
	}

	// Extract query
	if idx := strings.Index(h2Path, "?"); idx != -1 {
		u.query = h2Path[idx+1:]
		h2Path = h2Path[:idx]
		u.initQueryMap()
	}

	u.path = h2Path
	if u.path == "" {
		u.path = "/"
	}
}

// GenerateH2Path generates path?query#fragment
func (u *URI) GenerateH2Path() string {
	var buf bytes.Buffer
	buf.WriteString(u.path)
	if u.path == "" {
		buf.WriteString("/")
	}
	if query := u.Query(); query != "" {
		buf.WriteString("?")
		buf.WriteString(query)
	}
	if u.fragment != "" {
		buf.WriteString("#")
		buf.WriteString(u.fragment)
	}
	return buf.String()
}

// PrintWithoutHost prints components including and after path
func (u *URI) PrintWithoutHost() string {
	return u.GenerateH2Path()
}

// String returns the full URI string
func (u *URI) String() string {
	var buf bytes.Buffer

	if u.scheme != "" {
		buf.WriteString(u.scheme)
		buf.WriteString("://")
	}

	if u.userInfo != "" {
		buf.WriteString(u.userInfo)
		buf.WriteString("@")
	}

	buf.WriteString(u.host)

	if u.port > 0 {
		buf.WriteString(":")
		buf.WriteString(strconv.Itoa(u.port))
	}

	buf.WriteString(u.GenerateH2Path())

	return buf.String()
}

func (u *URI) initQueryMap() {
	u.queryMap = make(map[string]string)
	if u.query == "" {
		return
	}

	pairs := strings.Split(u.query, "&")
	for _, pair := range pairs {
		kv := strings.SplitN(pair, "=", 2)
		if len(kv) == 2 {
			key, _ := url.QueryUnescape(kv[0])
			value, _ := url.QueryUnescape(kv[1])
			u.queryMap[key] = value
		} else if len(kv) == 1 {
			key, _ := url.QueryUnescape(kv[0])
			u.queryMap[key] = ""
		}
	}
}

func (u *URI) buildQueryString() string {
	if len(u.queryMap) == 0 {
		return ""
	}

	var parts []string
	for k, v := range u.queryMap {
		if v == "" {
			parts = append(parts, url.QueryEscape(k))
		} else {
			parts = append(parts, fmt.Sprintf("%s=%s", url.QueryEscape(k), url.QueryEscape(v)))
		}
	}
	return strings.Join(parts, "&")
}

// QuerySplitter splits query parameters
type QuerySplitter struct {
	query string
	pairs []string
	idx   int
}

// NewQuerySplitter creates a new QuerySplitter
func NewQuerySplitter(query string) *QuerySplitter {
	return &QuerySplitter{
		query: query,
		pairs: strings.Split(query, "&"),
		idx:   -1,
	}
}

// Next moves to the next key-value pair
func (s *QuerySplitter) Next() bool {
	s.idx++
	return s.idx < len(s.pairs)
}

// Key returns the current key
func (s *QuerySplitter) Key() string {
	if s.idx < 0 || s.idx >= len(s.pairs) {
		return ""
	}
	kv := strings.SplitN(s.pairs[s.idx], "=", 2)
	key, _ := url.QueryUnescape(kv[0])
	return key
}

// Value returns the current value
func (s *QuerySplitter) Value() string {
	if s.idx < 0 || s.idx >= len(s.pairs) {
		return ""
	}
	kv := strings.SplitN(s.pairs[s.idx], "=", 2)
	if len(kv) < 2 {
		return ""
	}
	value, _ := url.QueryUnescape(kv[1])
	return value
}

// KeyAndValue returns the current key=value pair
func (s *QuerySplitter) KeyAndValue() string {
	if s.idx < 0 || s.idx >= len(s.pairs) {
		return ""
	}
	return s.pairs[s.idx]
}

// QueryRemover removes specific keys from a query string
type QueryRemover struct {
	original  string
	splitter  *QuerySplitter
	removed   map[int]bool
}

// NewQueryRemover creates a new QueryRemover
func NewQueryRemover(query string) *QueryRemover {
	return &QueryRemover{
		original: query,
		splitter: NewQuerySplitter(query),
		removed:  make(map[int]bool),
	}
}

// Next moves to the next key-value pair
func (r *QueryRemover) Next() bool {
	return r.splitter.Next()
}

// Key returns the current key
func (r *QueryRemover) Key() string {
	return r.splitter.Key()
}

// Value returns the current value
func (r *QueryRemover) Value() string {
	return r.splitter.Value()
}

// RemoveCurrentKeyAndValue marks the current key-value for removal
func (r *QueryRemover) RemoveCurrentKeyAndValue() {
	r.removed[r.splitter.idx] = true
}

// ModifiedQuery returns the query string with removed keys
func (r *QueryRemover) ModifiedQuery() string {
	var parts []string
	for i, pair := range r.splitter.pairs {
		if !r.removed[i] && pair != "" {
			parts = append(parts, pair)
		}
	}
	return strings.Join(parts, "&")
}

// AppendQuery appends key=value to a query string
func AppendQuery(queryString *string, key, value string) {
	encoded := fmt.Sprintf("%s=%s", url.QueryEscape(key), url.QueryEscape(value))
	
	if *queryString == "" {
		*queryString = encoded
		return
	}

	// Check if query already has ? or ends with ?
	if strings.HasSuffix(*queryString, "?") {
		*queryString += encoded
	} else if strings.Contains(*queryString, "?") {
		*queryString += "&" + encoded
	} else {
		*queryString += "?" + encoded
	}
}

// ParseURL extracts scheme, host, and port from a URL
func ParseURL(rawURL string) (scheme, host string, port int, err error) {
	port = -1
	
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return "", "", -1, err
	}

	scheme = parsed.Scheme
	host = parsed.Hostname()
	if portStr := parsed.Port(); portStr != "" {
		if p, e := strconv.Atoi(portStr); e == nil {
			port = p
		}
	}

	return scheme, host, port, nil
}
