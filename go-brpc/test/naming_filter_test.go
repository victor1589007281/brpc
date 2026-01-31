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

	"go-brpc/brpc/naming"
)

func TestNoopFilter(t *testing.T) {
	filter := &naming.NoopFilter{}

	server := naming.ServerNode{Addr: "127.0.0.1:8080"}
	if !filter.Accept(server) {
		t.Error("NoopFilter should accept all servers")
	}
}

func TestWeightFilter(t *testing.T) {
	filter := naming.NewWeightFilter(5)

	server1 := naming.ServerNode{Addr: "127.0.0.1:8080", Weight: 10}
	server2 := naming.ServerNode{Addr: "127.0.0.1:8081", Weight: 3}

	if !filter.Accept(server1) {
		t.Error("Should accept server with weight >= 5")
	}

	if filter.Accept(server2) {
		t.Error("Should reject server with weight < 5")
	}
}

func TestTagFilter(t *testing.T) {
	filter := naming.NewTagFilter()
	filter.RequireTag("env", "prod")

	server1 := naming.ServerNode{Addr: "127.0.0.1:8080", Tag: "env=prod"}
	server2 := naming.ServerNode{Addr: "127.0.0.1:8081", Tag: "env=dev"}

	if !filter.Accept(server1) {
		t.Error("Should accept server with required tag")
	}

	if filter.Accept(server2) {
		t.Error("Should reject server without required tag")
	}
}

func TestTagFilterExclude(t *testing.T) {
	filter := naming.NewTagFilter()
	filter.ExcludeTag("status", "maintenance")

	server1 := naming.ServerNode{Addr: "127.0.0.1:8080", Tag: ""}
	server2 := naming.ServerNode{Addr: "127.0.0.1:8081", Tag: "status=maintenance"}

	if !filter.Accept(server1) {
		t.Error("Should accept server without excluded tag")
	}

	if filter.Accept(server2) {
		t.Error("Should reject server with excluded tag")
	}
}

func TestZoneFilter(t *testing.T) {
	filter := naming.NewZoneFilter([]string{"us-west-1"}, []string{"us-west-1", "us-west-2"})

	server1 := naming.ServerNode{Addr: "127.0.0.1:8080", Tag: "zone=us-west-1"}
	server2 := naming.ServerNode{Addr: "127.0.0.1:8081", Tag: "zone=eu-west-1"}

	if !filter.Accept(server1) {
		t.Error("Should accept server in allowed zone")
	}

	if filter.Accept(server2) {
		t.Error("Should reject server not in allowed zones")
	}
}

func TestRegexFilter(t *testing.T) {
	// Include matching
	filter1, err := naming.NewRegexFilter(`192\.168\.*`, true)
	if err != nil {
		t.Fatalf("Failed to create filter: %v", err)
	}

	server1 := naming.ServerNode{Addr: "192.168.1.1:8080"}
	server2 := naming.ServerNode{Addr: "10.0.0.1:8080"}

	if !filter1.Accept(server1) {
		t.Error("Should accept matching address")
	}

	if filter1.Accept(server2) {
		t.Error("Should reject non-matching address")
	}

	// Exclude matching
	filter2, _ := naming.NewRegexFilter(`192\.168\.*`, false)

	if filter2.Accept(server1) {
		t.Error("Should reject matching address when include=false")
	}

	if !filter2.Accept(server2) {
		t.Error("Should accept non-matching address when include=false")
	}
}

func TestCompositeFilter(t *testing.T) {
	weightFilter := naming.NewWeightFilter(5)
	tagFilter := naming.NewTagFilter().RequireTag("env", "prod")

	composite := naming.NewCompositeFilter(weightFilter, tagFilter)

	server1 := naming.ServerNode{Addr: "127.0.0.1:8080", Weight: 10, Tag: "env=prod"}
	server2 := naming.ServerNode{Addr: "127.0.0.1:8081", Weight: 10, Tag: "env=dev"}
	server3 := naming.ServerNode{Addr: "127.0.0.1:8082", Weight: 3, Tag: "env=prod"}

	if !composite.Accept(server1) {
		t.Error("Should accept server passing all filters")
	}

	if composite.Accept(server2) {
		t.Error("Should reject server failing tag filter")
	}

	if composite.Accept(server3) {
		t.Error("Should reject server failing weight filter")
	}
}

func TestOrFilter(t *testing.T) {
	filter1 := naming.NewWeightFilter(10)
	filter2 := naming.NewTagFilter().RequireTag("priority", "high")

	orFilter := naming.NewOrFilter(filter1, filter2)

	server1 := naming.ServerNode{Addr: "127.0.0.1:8080", Weight: 15}
	server2 := naming.ServerNode{Addr: "127.0.0.1:8081", Weight: 5, Tag: "priority=high"}
	server3 := naming.ServerNode{Addr: "127.0.0.1:8082", Weight: 5, Tag: "priority=low"}

	if !orFilter.Accept(server1) {
		t.Error("Should accept server passing weight filter")
	}

	if !orFilter.Accept(server2) {
		t.Error("Should accept server passing tag filter")
	}

	if orFilter.Accept(server3) {
		t.Error("Should reject server failing both filters")
	}
}

func TestFuncFilter(t *testing.T) {
	filter := naming.NewFuncFilter(func(server naming.ServerNode) bool {
		return server.Weight > 0 && server.Addr != ""
	})

	server1 := naming.ServerNode{Addr: "127.0.0.1:8080", Weight: 10}
	server2 := naming.ServerNode{Addr: "", Weight: 10}

	if !filter.Accept(server1) {
		t.Error("Should accept valid server")
	}

	if filter.Accept(server2) {
		t.Error("Should reject server with empty address")
	}
}

func TestCompositeFilterAdd(t *testing.T) {
	composite := naming.NewCompositeFilter()
	composite.Add(naming.NewWeightFilter(5))
	composite.Add(naming.NewWeightFilter(3))

	server := naming.ServerNode{Addr: "127.0.0.1:8080", Weight: 4}

	if composite.Accept(server) {
		t.Error("Should reject server failing first filter (weight >= 5)")
	}
}
