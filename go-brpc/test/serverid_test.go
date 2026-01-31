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

	"go-brpc/brpc/serverid"
)

func TestServerIdBasic(t *testing.T) {
	s1 := serverid.NewServerId(100)
	s2 := serverid.NewServerIdWithTag(100, "tag1")
	s3 := serverid.NewServerIdWithTag(100, "tag2")

	if s1.ID != 100 {
		t.Errorf("Expected ID 100, got %d", s1.ID)
	}

	if s1.Tag != "" {
		t.Errorf("Expected empty tag, got '%s'", s1.Tag)
	}

	if s2.Tag != "tag1" {
		t.Errorf("Expected tag 'tag1', got '%s'", s2.Tag)
	}

	// Test equality
	if s2.Equal(s3) {
		t.Error("s2 and s3 should not be equal (different tags)")
	}

	if !s1.Equal(serverid.NewServerId(100)) {
		t.Error("Should be equal when same ID and no tag")
	}
}

func TestServerIdLess(t *testing.T) {
	s1 := serverid.NewServerId(100)
	s2 := serverid.NewServerId(200)
	s3 := serverid.NewServerIdWithTag(100, "a")
	s4 := serverid.NewServerIdWithTag(100, "b")

	if !s1.Less(s2) {
		t.Error("s1 (100) should be less than s2 (200)")
	}

	if s2.Less(s1) {
		t.Error("s2 (200) should not be less than s1 (100)")
	}

	if !s3.Less(s4) {
		t.Error("s3 (tag 'a') should be less than s4 (tag 'b')")
	}
}

func TestServerIdString(t *testing.T) {
	s1 := serverid.NewServerId(100)
	s2 := serverid.NewServerIdWithTag(100, "mytag")

	str1 := s1.String()
	if str1 != "100" {
		t.Errorf("Expected '100', got '%s'", str1)
	}

	str2 := s2.String()
	if str2 == "" {
		t.Error("String should not be empty for tagged server")
	}
}

func TestServerIdHash(t *testing.T) {
	s1 := serverid.NewServerId(100)
	s2 := serverid.NewServerIdWithTag(100, "tag")
	s3 := serverid.NewServerIdWithTag(100, "tag")

	if s1.Hash() == s2.Hash() {
		t.Error("Hash should differ when tags differ")
	}

	if s2.Hash() != s3.Hash() {
		t.Error("Hash should be same for identical ServerIds")
	}
}

func TestServerId2SocketIdMapper(t *testing.T) {
	mapper := serverid.NewServerId2SocketIdMapper()

	s1 := serverid.NewServerId(100)
	s2 := serverid.NewServerId(100)
	s3 := serverid.NewServerId(200)

	// Add first server
	isNew := mapper.AddServer(s1)
	if !isNew {
		t.Error("First add should return isNew=true")
	}

	// Add same socket ID
	isNew = mapper.AddServer(s2)
	if isNew {
		t.Error("Second add of same ID should return isNew=false")
	}

	// Ref count should be 2
	if mapper.GetRefCount(100) != 2 {
		t.Errorf("Expected ref count 2, got %d", mapper.GetRefCount(100))
	}

	// Add different server
	isNew = mapper.AddServer(s3)
	if !isNew {
		t.Error("Adding new server should return isNew=true")
	}

	if mapper.Size() != 2 {
		t.Errorf("Expected size 2, got %d", mapper.Size())
	}
}

func TestServerId2SocketIdMapperRemove(t *testing.T) {
	mapper := serverid.NewServerId2SocketIdMapper()

	s1 := serverid.NewServerId(100)
	mapper.AddServer(s1)
	mapper.AddServer(s1) // ref count = 2

	// Remove first - should not disappear
	gone := mapper.RemoveServer(s1)
	if gone {
		t.Error("Should not be gone after first remove")
	}

	// Remove second - should disappear
	gone = mapper.RemoveServer(s1)
	if !gone {
		t.Error("Should be gone after second remove")
	}

	if mapper.Size() != 0 {
		t.Errorf("Expected size 0, got %d", mapper.Size())
	}
}

func TestServerId2SocketIdMapperBatch(t *testing.T) {
	mapper := serverid.NewServerId2SocketIdMapper()

	servers := []serverid.ServerId{
		serverid.NewServerId(100),
		serverid.NewServerId(100),
		serverid.NewServerId(200),
		serverid.NewServerId(300),
	}

	newIDs := mapper.AddServers(servers)

	if len(newIDs) != 3 {
		t.Errorf("Expected 3 new IDs, got %d", len(newIDs))
	}

	// Remove
	removed := mapper.RemoveServers(servers)

	// All should be removed except 100 (which had ref count 2)
	if len(removed) != 3 {
		t.Errorf("Expected 3 removed, got %d", len(removed))
	}
}

func TestServerIdList(t *testing.T) {
	list := serverid.NewServerIdList()

	s1 := serverid.NewServerId(100)
	s2 := serverid.NewServerId(200)

	list.Add(s1)
	list.Add(s2)

	if list.Size() != 2 {
		t.Errorf("Expected size 2, got %d", list.Size())
	}

	if !list.Contains(s1) {
		t.Error("List should contain s1")
	}

	list.Remove(s1)
	if list.Contains(s1) {
		t.Error("List should not contain s1 after remove")
	}

	if list.Size() != 1 {
		t.Errorf("Expected size 1 after remove, got %d", list.Size())
	}

	list.Clear()
	if list.Size() != 0 {
		t.Errorf("Expected size 0 after clear, got %d", list.Size())
	}
}

func TestServerIdListGet(t *testing.T) {
	list := serverid.NewServerIdList()

	list.Add(serverid.NewServerId(1))
	list.Add(serverid.NewServerId(2))
	list.Add(serverid.NewServerId(3))

	servers := list.Get()
	if len(servers) != 3 {
		t.Errorf("Expected 3 servers, got %d", len(servers))
	}

	// Modifying returned slice should not affect list
	servers[0] = serverid.NewServerId(999)
	if list.Contains(serverid.NewServerId(999)) {
		t.Error("Modifying returned slice should not affect list")
	}
}
