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

// Package describable provides interfaces for self-describing objects
package describable

import (
	"bytes"
	"fmt"
	"io"
	"reflect"
	"strings"
)

// DescribeOptions contains options for describing objects
type DescribeOptions struct {
	Verbose bool
	UseHTML bool
	Indent  int
}

// DefaultDescribeOptions returns default options
func DefaultDescribeOptions() DescribeOptions {
	return DescribeOptions{
		Verbose: true,
		UseHTML: false,
		Indent:  0,
	}
}

// Describable is an interface for objects that can describe themselves
type Describable interface {
	Describe(w io.Writer, opts DescribeOptions)
}

// NonConstDescribable is like Describable but may modify state
type NonConstDescribable interface {
	Describe(w io.Writer, opts DescribeOptions)
}

// DescribeToString returns a string description of a Describable
func DescribeToString(d Describable, opts DescribeOptions) string {
	var buf bytes.Buffer
	d.Describe(&buf, opts)
	return buf.String()
}

// DescribeBrief returns a brief (non-verbose) description
func DescribeBrief(d Describable) string {
	opts := DefaultDescribeOptions()
	opts.Verbose = false
	return DescribeToString(d, opts)
}

// DescribeVerbose returns a verbose description
func DescribeVerbose(d Describable) string {
	opts := DefaultDescribeOptions()
	opts.Verbose = true
	return DescribeToString(d, opts)
}

// DescribeHTML returns an HTML description
func DescribeHTML(d Describable) string {
	opts := DefaultDescribeOptions()
	opts.UseHTML = true
	return DescribeToString(d, opts)
}

// TypeName returns the type name of an object
func TypeName(obj interface{}) string {
	if obj == nil {
		return "nil"
	}
	t := reflect.TypeOf(obj)
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	return t.Name()
}

// FullTypeName returns the full type name including package
func FullTypeName(obj interface{}) string {
	if obj == nil {
		return "nil"
	}
	t := reflect.TypeOf(obj)
	if t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	return t.PkgPath() + "." + t.Name()
}

// DefaultDescribe provides a default description implementation
func DefaultDescribe(obj interface{}, w io.Writer, opts DescribeOptions) {
	fmt.Fprintf(w, "%s", TypeName(obj))
}

// IndentingWriter wraps a writer to add indentation after newlines
type IndentingWriter struct {
	w              io.Writer
	indent         string
	atStartOfLine  bool
}

// NewIndentingWriter creates a new IndentingWriter
func NewIndentingWriter(w io.Writer, indent int) *IndentingWriter {
	return &IndentingWriter{
		w:             w,
		indent:        strings.Repeat(" ", indent),
		atStartOfLine: false,
	}
}

// Write implements io.Writer
func (iw *IndentingWriter) Write(p []byte) (n int, err error) {
	written := 0
	for _, b := range p {
		if iw.atStartOfLine && b != '\n' {
			if _, err := iw.w.Write([]byte(iw.indent)); err != nil {
				return written, err
			}
		}
		iw.atStartOfLine = (b == '\n')
		if _, err := iw.w.Write([]byte{b}); err != nil {
			return written, err
		}
		written++
	}
	return written, nil
}

// WithIndent creates an IndentingWriter with additional indentation
func (iw *IndentingWriter) WithIndent(additional int) *IndentingWriter {
	return &IndentingWriter{
		w:             iw,
		indent:        strings.Repeat(" ", additional),
		atStartOfLine: iw.atStartOfLine,
	}
}

// SimpleDescribable provides a simple implementation of Describable
type SimpleDescribable struct {
	name        string
	description string
}

// NewSimpleDescribable creates a new SimpleDescribable
func NewSimpleDescribable(name, description string) *SimpleDescribable {
	return &SimpleDescribable{
		name:        name,
		description: description,
	}
}

// Describe implements Describable
func (s *SimpleDescribable) Describe(w io.Writer, opts DescribeOptions) {
	if opts.Verbose {
		fmt.Fprintf(w, "%s: %s", s.name, s.description)
	} else {
		fmt.Fprintf(w, "%s", s.name)
	}
}

// FuncDescribable wraps a function as Describable
type FuncDescribable struct {
	fn func(w io.Writer, opts DescribeOptions)
}

// NewFuncDescribable creates a new FuncDescribable
func NewFuncDescribable(fn func(w io.Writer, opts DescribeOptions)) *FuncDescribable {
	return &FuncDescribable{fn: fn}
}

// Describe implements Describable
func (f *FuncDescribable) Describe(w io.Writer, opts DescribeOptions) {
	if f.fn != nil {
		f.fn(w, opts)
	}
}

// CompositeDescribable combines multiple Describables
type CompositeDescribable struct {
	items     []Describable
	separator string
}

// NewCompositeDescribable creates a new CompositeDescribable
func NewCompositeDescribable(separator string, items ...Describable) *CompositeDescribable {
	return &CompositeDescribable{
		items:     items,
		separator: separator,
	}
}

// Describe implements Describable
func (c *CompositeDescribable) Describe(w io.Writer, opts DescribeOptions) {
	for i, item := range c.items {
		if i > 0 {
			fmt.Fprint(w, c.separator)
		}
		item.Describe(w, opts)
	}
}

// Add adds a Describable to the composite
func (c *CompositeDescribable) Add(item Describable) {
	c.items = append(c.items, item)
}

// KeyValueDescribable describes key-value pairs
type KeyValueDescribable struct {
	pairs []struct {
		key   string
		value interface{}
	}
}

// NewKeyValueDescribable creates a new KeyValueDescribable
func NewKeyValueDescribable() *KeyValueDescribable {
	return &KeyValueDescribable{}
}

// Add adds a key-value pair
func (kv *KeyValueDescribable) Add(key string, value interface{}) *KeyValueDescribable {
	kv.pairs = append(kv.pairs, struct {
		key   string
		value interface{}
	}{key, value})
	return kv
}

// Describe implements Describable
func (kv *KeyValueDescribable) Describe(w io.Writer, opts DescribeOptions) {
	if opts.UseHTML {
		fmt.Fprint(w, "<table>")
		for _, p := range kv.pairs {
			fmt.Fprintf(w, "<tr><td>%s</td><td>%v</td></tr>", p.key, p.value)
		}
		fmt.Fprint(w, "</table>")
	} else {
		for i, p := range kv.pairs {
			if i > 0 {
				fmt.Fprint(w, ", ")
			}
			fmt.Fprintf(w, "%s=%v", p.key, p.value)
		}
	}
}
