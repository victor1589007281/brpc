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

package builtin

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// ConnectionInfo represents information about a connection
type ConnectionInfo struct {
	ID           uint64    `json:"id"`
	LocalAddr    string    `json:"local_addr"`
	RemoteAddr   string    `json:"remote_addr"`
	Protocol     string    `json:"protocol"`
	CreatedAt    time.Time `json:"created_at"`
	LastActive   time.Time `json:"last_active"`
	BytesSent    uint64    `json:"bytes_sent"`
	BytesRecv    uint64    `json:"bytes_recv"`
	RequestCount uint64    `json:"request_count"`
	State        string    `json:"state"`
	SSL          bool      `json:"ssl"`
}

// ConnectionsService manages and reports connection information
type ConnectionsService struct {
	mu          sync.RWMutex
	connections map[uint64]*ConnectionInfo
	nextID      atomic.Uint64
}

// NewConnectionsService creates a new ConnectionsService
func NewConnectionsService() *ConnectionsService {
	return &ConnectionsService{
		connections: make(map[uint64]*ConnectionInfo),
	}
}

// AddConnection adds a new connection
func (s *ConnectionsService) AddConnection(conn net.Conn, protocol string, ssl bool) uint64 {
	id := s.nextID.Add(1)
	
	info := &ConnectionInfo{
		ID:         id,
		LocalAddr:  conn.LocalAddr().String(),
		RemoteAddr: conn.RemoteAddr().String(),
		Protocol:   protocol,
		CreatedAt:  time.Now(),
		LastActive: time.Now(),
		State:      "established",
		SSL:        ssl,
	}
	
	s.mu.Lock()
	s.connections[id] = info
	s.mu.Unlock()
	
	return id
}

// RemoveConnection removes a connection
func (s *ConnectionsService) RemoveConnection(id uint64) {
	s.mu.Lock()
	delete(s.connections, id)
	s.mu.Unlock()
}

// UpdateConnection updates connection statistics
func (s *ConnectionsService) UpdateConnection(id uint64, bytesSent, bytesRecv uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	
	if info, ok := s.connections[id]; ok {
		info.BytesSent += bytesSent
		info.BytesRecv += bytesRecv
		info.RequestCount++
		info.LastActive = time.Now()
	}
}

// GetConnections returns all connection info
func (s *ConnectionsService) GetConnections() []*ConnectionInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	result := make([]*ConnectionInfo, 0, len(s.connections))
	for _, info := range s.connections {
		infoCopy := *info
		result = append(result, &infoCopy)
	}
	return result
}

// GetConnectionCount returns the number of connections
func (s *ConnectionsService) GetConnectionCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.connections)
}

// ConnectionsHandler returns an HTTP handler for connections info
func (s *ConnectionsService) ConnectionsHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		connections := s.GetConnections()
		
		format := r.URL.Query().Get("format")
		
		if format == "json" || r.Header.Get("Accept") == "application/json" {
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(connections)
			return
		}
		
		// HTML format
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		
		fmt.Fprintf(w, `<!DOCTYPE html>
<html>
<head>
<title>Connections</title>
<style>
body { font-family: Arial, sans-serif; margin: 20px; }
table { border-collapse: collapse; width: 100%%; }
th, td { border: 1px solid #ddd; padding: 8px; text-align: left; }
th { background-color: #4CAF50; color: white; }
tr:nth-child(even) { background-color: #f2f2f2; }
.count { font-size: 1.2em; margin-bottom: 20px; }
</style>
</head>
<body>
<h1>Active Connections</h1>
<div class="count">Total: %d connections</div>
<table>
<tr>
<th>ID</th>
<th>Remote Address</th>
<th>Local Address</th>
<th>Protocol</th>
<th>Created</th>
<th>Last Active</th>
<th>Bytes Sent</th>
<th>Bytes Recv</th>
<th>Requests</th>
<th>SSL</th>
</tr>
`, len(connections))
		
		for _, conn := range connections {
			ssl := "No"
			if conn.SSL {
				ssl = "Yes"
			}
			fmt.Fprintf(w, `<tr>
<td>%d</td>
<td>%s</td>
<td>%s</td>
<td>%s</td>
<td>%s</td>
<td>%s</td>
<td>%d</td>
<td>%d</td>
<td>%d</td>
<td>%s</td>
</tr>
`, conn.ID, conn.RemoteAddr, conn.LocalAddr, conn.Protocol,
				conn.CreatedAt.Format(time.RFC3339),
				conn.LastActive.Format(time.RFC3339),
				conn.BytesSent, conn.BytesRecv, conn.RequestCount, ssl)
		}
		
		fmt.Fprintf(w, `</table>
</body>
</html>`)
	}
}

// ConnectionSummary contains summary of connections
type ConnectionSummary struct {
	TotalConnections int            `json:"total_connections"`
	ByProtocol       map[string]int `json:"by_protocol"`
	ByState          map[string]int `json:"by_state"`
	TotalBytesSent   uint64         `json:"total_bytes_sent"`
	TotalBytesRecv   uint64         `json:"total_bytes_recv"`
	TotalRequests    uint64         `json:"total_requests"`
}

// GetSummary returns connection summary
func (s *ConnectionsService) GetSummary() *ConnectionSummary {
	s.mu.RLock()
	defer s.mu.RUnlock()
	
	summary := &ConnectionSummary{
		TotalConnections: len(s.connections),
		ByProtocol:       make(map[string]int),
		ByState:          make(map[string]int),
	}
	
	for _, info := range s.connections {
		summary.ByProtocol[info.Protocol]++
		summary.ByState[info.State]++
		summary.TotalBytesSent += info.BytesSent
		summary.TotalBytesRecv += info.BytesRecv
		summary.TotalRequests += info.RequestCount
	}
	
	return summary
}
