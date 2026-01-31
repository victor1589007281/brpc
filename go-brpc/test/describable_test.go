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
	"bytes"
	"io"
	"strings"
	"testing"

	"go-brpc/brpc/describable"
)

type TestDescribable struct {
	name    string
	verbose string
}

func (t *TestDescribable) Describe(w io.Writer, opts describable.DescribeOptions) {
	if opts.Verbose {
		w.Write([]byte(t.verbose))
	} else {
		w.Write([]byte(t.name))
	}
}

func TestDescribableBasic(t *testing.T) {
	d := &TestDescribable{name: "Test", verbose: "Test (detailed description)"}

	brief := describable.DescribeBrief(d)
	if brief != "Test" {
		t.Errorf("Expected 'Test', got '%s'", brief)
	}

	verbose := describable.DescribeVerbose(d)
	if verbose != "Test (detailed description)" {
		t.Errorf("Expected verbose description, got '%s'", verbose)
	}
}

func TestSimpleDescribable(t *testing.T) {
	sd := describable.NewSimpleDescribable("MyComponent", "A simple component for testing")

	brief := describable.DescribeBrief(sd)
	if brief != "MyComponent" {
		t.Errorf("Expected 'MyComponent', got '%s'", brief)
	}

	verbose := describable.DescribeVerbose(sd)
	if !strings.Contains(verbose, "MyComponent") || !strings.Contains(verbose, "simple component") {
		t.Errorf("Unexpected verbose output: '%s'", verbose)
	}
}

func TestFuncDescribable(t *testing.T) {
	fd := describable.NewFuncDescribable(func(w io.Writer, opts describable.DescribeOptions) {
		w.Write([]byte("custom description"))
	})

	result := describable.DescribeBrief(fd)
	if result != "custom description" {
		t.Errorf("Expected 'custom description', got '%s'", result)
	}
}

func TestCompositeDescribable(t *testing.T) {
	d1 := describable.NewSimpleDescribable("First", "")
	d2 := describable.NewSimpleDescribable("Second", "")
	d3 := describable.NewSimpleDescribable("Third", "")

	composite := describable.NewCompositeDescribable(", ", d1, d2, d3)

	opts := describable.DescribeOptions{Verbose: false}
	result := describable.DescribeToString(composite, opts)

	if result != "First, Second, Third" {
		t.Errorf("Expected 'First, Second, Third', got '%s'", result)
	}
}

func TestKeyValueDescribable(t *testing.T) {
	kv := describable.NewKeyValueDescribable()
	kv.Add("name", "test")
	kv.Add("count", 42)
	kv.Add("enabled", true)

	opts := describable.DescribeOptions{Verbose: true}
	result := describable.DescribeToString(kv, opts)

	if !strings.Contains(result, "name=test") {
		t.Errorf("Expected 'name=test' in output: '%s'", result)
	}
	if !strings.Contains(result, "count=42") {
		t.Errorf("Expected 'count=42' in output: '%s'", result)
	}
}

func TestKeyValueDescribableHTML(t *testing.T) {
	kv := describable.NewKeyValueDescribable()
	kv.Add("key1", "value1")
	kv.Add("key2", "value2")

	opts := describable.DescribeOptions{Verbose: true, UseHTML: true}
	result := describable.DescribeToString(kv, opts)

	if !strings.Contains(result, "<table>") {
		t.Errorf("Expected HTML table in output: '%s'", result)
	}
	if !strings.Contains(result, "<td>key1</td>") {
		t.Errorf("Expected key1 in table: '%s'", result)
	}
}

func TestTypeName(t *testing.T) {
	type MyStruct struct{}
	obj := &MyStruct{}

	name := describable.TypeName(obj)
	if name != "MyStruct" {
		t.Errorf("Expected 'MyStruct', got '%s'", name)
	}

	// Test nil
	nilName := describable.TypeName(nil)
	if nilName != "nil" {
		t.Errorf("Expected 'nil', got '%s'", nilName)
	}
}

func TestIndentingWriter(t *testing.T) {
	var buf bytes.Buffer
	iw := describable.NewIndentingWriter(&buf, 2)

	iw.Write([]byte("line1\nline2\nline3"))

	result := buf.String()
	lines := strings.Split(result, "\n")

	// First line has no indent (atStartOfLine starts false)
	if lines[0] != "line1" {
		t.Errorf("First line should have no indent: '%s'", lines[0])
	}

	// Subsequent lines should be indented
	if !strings.HasPrefix(lines[1], "  ") {
		t.Errorf("Second line should be indented: '%s'", lines[1])
	}
}

func TestIndentingWriterNested(t *testing.T) {
	var buf bytes.Buffer
	iw1 := describable.NewIndentingWriter(&buf, 2)
	iw2 := iw1.WithIndent(2)

	iw2.Write([]byte("nested"))

	// Result depends on initial state
	result := buf.String()
	if result != "nested" {
		t.Errorf("Unexpected result: '%s'", result)
	}
}

func TestDefaultDescribe(t *testing.T) {
	type TestType struct{}
	obj := &TestType{}

	var buf bytes.Buffer
	describable.DefaultDescribe(obj, &buf, describable.DefaultDescribeOptions())

	result := buf.String()
	if result != "TestType" {
		t.Errorf("Expected 'TestType', got '%s'", result)
	}
}

func TestDescribeOptions(t *testing.T) {
	opts := describable.DefaultDescribeOptions()

	if !opts.Verbose {
		t.Error("Default should be verbose")
	}

	if opts.UseHTML {
		t.Error("Default should not use HTML")
	}

	if opts.Indent != 0 {
		t.Errorf("Default indent should be 0, got %d", opts.Indent)
	}
}

func TestCompositeDescribableAdd(t *testing.T) {
	composite := describable.NewCompositeDescribable(", ")
	composite.Add(describable.NewSimpleDescribable("A", ""))
	composite.Add(describable.NewSimpleDescribable("B", ""))

	opts := describable.DescribeOptions{Verbose: false}
	result := describable.DescribeToString(composite, opts)

	if result != "A, B" {
		t.Errorf("Expected 'A, B', got '%s'", result)
	}
}
