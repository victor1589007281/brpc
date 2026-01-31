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

// Package serverid provides server identification for load balancing
package serverid

import (
	"fmt"
	"hash/fnv"
	"sync"
)

// SocketID is a unique identifier for a socket/connection
type SocketID uint64

// ServerId represents a server inside LoadBalancer
type ServerId struct {
	ID  SocketID
	Tag string
}

// NewServerId creates a new ServerId
func NewServerId(id SocketID) ServerId {
	return ServerId{ID: id}
}

// NewServerIdWithTag creates a new ServerId with tag
func NewServerIdWithTag(id SocketID, tag string) ServerId {
	return ServerId{ID: id, Tag: tag}
}

// Equal checks if two ServerIds are equal
func (s ServerId) Equal(other ServerId) bool {
	return s.ID == other.ID && s.Tag == other.Tag
}

// Less compares two ServerIds for sorting
func (s ServerId) Less(other ServerId) bool {
	if s.ID != other.ID {
		return s.ID < other.ID
	}
	return s.Tag < other.Tag
}

// String returns string representation
func (s ServerId) String() string {
	if s.Tag == "" {
		return fmt.Sprintf("%d", s.ID)
	}
	return fmt.Sprintf("%d(tag=%s)", s.ID, s.Tag)
}

// Hash returns a hash value for the ServerId
func (s ServerId) Hash() uint64 {
	h := fnv.New64a()
	h.Write([]byte(s.Tag))
	return uint64(s.ID)*101 + h.Sum64()
}

// ServerId2SocketIdMapper statefully maps ServerId to SocketID
type ServerId2SocketIdMapper struct {
	mu      sync.RWMutex
	nrefMap map[SocketID]int
}

// NewServerId2SocketIdMapper creates a new mapper
func NewServerId2SocketIdMapper() *ServerId2SocketIdMapper {
	return &ServerId2SocketIdMapper{
		nrefMap: make(map[SocketID]int),
	}
}

// AddServer remembers duplicated count of server.ID
// Returns true if server.ID does not exist before
func (m *ServerId2SocketIdMapper) AddServer(server ServerId) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	count, exists := m.nrefMap[server.ID]
	m.nrefMap[server.ID] = count + 1
	return !exists
}

// RemoveServer removes 1 duplication of server.ID
// Returns true if server.ID does not exist after
func (m *ServerId2SocketIdMapper) RemoveServer(server ServerId) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	count, exists := m.nrefMap[server.ID]
	if !exists {
		return true
	}

	if count <= 1 {
		delete(m.nrefMap, server.ID)
		return true
	}

	m.nrefMap[server.ID] = count - 1
	return false
}

// AddServers remembers duplicated counts of all SocketID in servers
// Returns list of SocketID that do not exist before
func (m *ServerId2SocketIdMapper) AddServers(servers []ServerId) []SocketID {
	m.mu.Lock()
	defer m.mu.Unlock()

	newIDs := make([]SocketID, 0)
	for _, server := range servers {
		count, exists := m.nrefMap[server.ID]
		m.nrefMap[server.ID] = count + 1
		if !exists {
			newIDs = append(newIDs, server.ID)
		}
	}
	return newIDs
}

// RemoveServers removes 1 duplication of all SocketID in servers
// Returns list of SocketID that do not exist after
func (m *ServerId2SocketIdMapper) RemoveServers(servers []ServerId) []SocketID {
	m.mu.Lock()
	defer m.mu.Unlock()

	removedIDs := make([]SocketID, 0)
	for _, server := range servers {
		count, exists := m.nrefMap[server.ID]
		if !exists {
			removedIDs = append(removedIDs, server.ID)
			continue
		}

		if count <= 1 {
			delete(m.nrefMap, server.ID)
			removedIDs = append(removedIDs, server.ID)
		} else {
			m.nrefMap[server.ID] = count - 1
		}
	}
	return removedIDs
}

// GetRefCount returns the reference count for a SocketID
func (m *ServerId2SocketIdMapper) GetRefCount(id SocketID) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.nrefMap[id]
}

// Clear clears all mappings
func (m *ServerId2SocketIdMapper) Clear() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nrefMap = make(map[SocketID]int)
}

// Size returns the number of unique SocketIDs
func (m *ServerId2SocketIdMapper) Size() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.nrefMap)
}

// ServerIdList is a list of ServerIds
type ServerIdList struct {
	servers []ServerId
	mu      sync.RWMutex
}

// NewServerIdList creates a new ServerIdList
func NewServerIdList() *ServerIdList {
	return &ServerIdList{
		servers: make([]ServerId, 0),
	}
}

// Add adds a server to the list
func (l *ServerIdList) Add(server ServerId) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.servers = append(l.servers, server)
}

// Remove removes a server from the list
func (l *ServerIdList) Remove(server ServerId) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	for i, s := range l.servers {
		if s.Equal(server) {
			l.servers = append(l.servers[:i], l.servers[i+1:]...)
			return true
		}
	}
	return false
}

// Get returns all servers
func (l *ServerIdList) Get() []ServerId {
	l.mu.RLock()
	defer l.mu.RUnlock()

	result := make([]ServerId, len(l.servers))
	copy(result, l.servers)
	return result
}

// Size returns the number of servers
func (l *ServerIdList) Size() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.servers)
}

// Contains checks if a server is in the list
func (l *ServerIdList) Contains(server ServerId) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()

	for _, s := range l.servers {
		if s.Equal(server) {
			return true
		}
	}
	return false
}

// Clear clears the list
func (l *ServerIdList) Clear() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.servers = make([]ServerId, 0)
}
