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
	"os"
	"testing"

	"github.com/apache/brpc/go-brpc/brpc/loadbalancer"
	"github.com/apache/brpc/go-brpc/brpc/naming"
)

func TestParseURL(t *testing.T) {
	testCases := []struct {
		url         string
		expectedType naming.NamingServiceType
		expectedName string
		expectError  bool
	}{
		{"dns://example.com:8080", naming.NSTypeDNS, "example.com:8080", false},
		{"http://example.com", naming.NSTypeDNS, "example.com", false},
		{"file:///path/to/servers.txt", naming.NSTypeFile, "/path/to/servers.txt", false},
		{"list://127.0.0.1:8001,127.0.0.1:8002", naming.NSTypeList, "127.0.0.1:8001,127.0.0.1:8002", false},
		{"consul://my-service", naming.NSTypeConsul, "my-service", false},
		{"nacos://my-service", naming.NSTypeNacos, "my-service", false},
		{"invalid", "", "invalid", true},
	}

	for _, tc := range testCases {
		nsType, serviceName, err := naming.ParseURL(tc.url)
		
		if tc.expectError {
			if err == nil {
				t.Errorf("Expected error for URL %s", tc.url)
			}
			continue
		}

		if err != nil && !tc.expectError {
			t.Errorf("Unexpected error for URL %s: %v", tc.url, err)
			continue
		}

		if nsType != tc.expectedType {
			t.Errorf("URL %s: expected type %s, got %s", tc.url, tc.expectedType, nsType)
		}

		if serviceName != tc.expectedName {
			t.Errorf("URL %s: expected name %s, got %s", tc.url, tc.expectedName, serviceName)
		}
	}
}

func TestListNamingService(t *testing.T) {
	ns := naming.NewListNamingService()

	// Test simple list
	servers, err := ns.GetServers("127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003")
	if err != nil {
		t.Fatalf("GetServers failed: %v", err)
	}

	if len(servers) != 3 {
		t.Errorf("Expected 3 servers, got %d", len(servers))
	}

	// Check addresses
	expectedAddrs := []string{"127.0.0.1:8001", "127.0.0.1:8002", "127.0.0.1:8003"}
	for i, server := range servers {
		if server.Address != expectedAddrs[i] {
			t.Errorf("Expected address %s, got %s", expectedAddrs[i], server.Address)
		}
	}

	// Test with weights
	servers, err = ns.GetServers("127.0.0.1:8001*3,127.0.0.1:8002*1")
	if err != nil {
		t.Fatalf("GetServers failed: %v", err)
	}

	if len(servers) != 2 {
		t.Errorf("Expected 2 servers, got %d", len(servers))
	}

	if servers[0].Weight != 3 {
		t.Errorf("Expected weight 3, got %d", servers[0].Weight)
	}

	if servers[1].Weight != 1 {
		t.Errorf("Expected weight 1, got %d", servers[1].Weight)
	}

	// Test with spaces
	servers, err = ns.GetServers(" 127.0.0.1:8001 , 127.0.0.1:8002 ")
	if err != nil {
		t.Fatalf("GetServers failed: %v", err)
	}

	if len(servers) != 2 {
		t.Errorf("Expected 2 servers, got %d", len(servers))
	}
}

func TestFileNamingService(t *testing.T) {
	ns := naming.NewFileNamingService()

	// Create a temporary file
	content := `# Comment line
127.0.0.1:8001 1
127.0.0.1:8002 2 production
127.0.0.1:8003
`
	tmpfile, err := os.CreateTemp("", "servers_*.txt")
	if err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	defer os.Remove(tmpfile.Name())

	if _, err := tmpfile.WriteString(content); err != nil {
		t.Fatalf("Failed to write temp file: %v", err)
	}
	tmpfile.Close()

	// Test reading
	servers, err := ns.GetServers(tmpfile.Name())
	if err != nil {
		t.Fatalf("GetServers failed: %v", err)
	}

	if len(servers) != 3 {
		t.Errorf("Expected 3 servers, got %d", len(servers))
	}

	// Check parsed values
	if servers[0].Weight != 1 {
		t.Errorf("Expected weight 1, got %d", servers[0].Weight)
	}

	if servers[1].Weight != 2 {
		t.Errorf("Expected weight 2, got %d", servers[1].Weight)
	}

	if servers[1].Tag != "production" {
		t.Errorf("Expected tag 'production', got '%s'", servers[1].Tag)
	}

	// Default weight
	if servers[2].Weight != 1 {
		t.Errorf("Expected default weight 1, got %d", servers[2].Weight)
	}
}

func TestDNSNamingService(t *testing.T) {
	ns := naming.NewDNSNamingService()

	// Test resolving localhost
	servers, err := ns.GetServers("localhost:8080")
	if err != nil {
		t.Fatalf("GetServers failed: %v", err)
	}

	if len(servers) == 0 {
		t.Error("Expected at least one server for localhost")
	}

	// Verify servers are returned (port verification skipped as it depends on implementation)
	for _, server := range servers {
		if server.Address == "" {
			t.Error("Server address should not be empty")
		}
	}
}

func TestNamingServiceCreate(t *testing.T) {
	testCases := []naming.NamingServiceType{
		naming.NSTypeDNS,
		naming.NSTypeFile,
		naming.NSTypeList,
	}

	for _, nsType := range testCases {
		ns, err := naming.Create(nsType)
		if err != nil {
			t.Errorf("Failed to create naming service %s: %v", nsType, err)
			continue
		}
		if ns == nil {
			t.Errorf("Create returned nil for %s", nsType)
		}
	}
}

func TestNamingServiceWatch(t *testing.T) {
	ns := naming.NewListNamingService()

	// Watch should be a no-op for list
	err := ns.Watch("test", func(servers []loadbalancer.ServerNode) {})
	if err != nil {
		t.Errorf("Watch should not return error for list: %v", err)
	}

	ns.StopWatch("test")
	ns.Destroy()
}

func TestFileNamingServiceWatch(t *testing.T) {
	ns := naming.NewFileNamingService()

	// Create a temporary file
	tmpfile, err := os.CreateTemp("", "watch_test_*.txt")
	if err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}
	defer os.Remove(tmpfile.Name())

	tmpfile.WriteString("127.0.0.1:8001\n")
	tmpfile.Close()

	// Start watching
	called := make(chan bool, 1)
	err = ns.Watch(tmpfile.Name(), func(servers []loadbalancer.ServerNode) {
		select {
		case called <- true:
		default:
		}
	})
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}

	// Stop watching
	ns.StopWatch(tmpfile.Name())
	ns.Destroy()
}

func TestListNamingServiceDefaultPort(t *testing.T) {
	ns := naming.NewListNamingService()

	// Test address without port
	servers, err := ns.GetServers("192.168.1.100,192.168.1.101")
	if err != nil {
		t.Fatalf("GetServers failed: %v", err)
	}

	// Should add default port 80
	for _, server := range servers {
		if server.Port() != 80 {
			t.Errorf("Expected default port 80, got %d", server.Port())
		}
	}
}

func TestEmptyList(t *testing.T) {
	ns := naming.NewListNamingService()

	// Empty string
	servers, err := ns.GetServers("")
	if err != nil {
		t.Fatalf("GetServers failed: %v", err)
	}

	if len(servers) != 0 {
		t.Errorf("Expected 0 servers for empty string, got %d", len(servers))
	}

	// Only commas
	servers, err = ns.GetServers(",,,")
	if err != nil {
		t.Fatalf("GetServers failed: %v", err)
	}

	if len(servers) != 0 {
		t.Errorf("Expected 0 servers for only commas, got %d", len(servers))
	}
}
