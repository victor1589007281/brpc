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

package naming

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ConsulConfig contains Consul configuration
type ConsulConfig struct {
	Address        string
	Token          string
	Datacenter     string
	WaitTime       time.Duration
	RefreshInterval time.Duration
}

// DefaultConsulConfig returns default Consul configuration
func DefaultConsulConfig() *ConsulConfig {
	return &ConsulConfig{
		Address:        "127.0.0.1:8500",
		WaitTime:       30 * time.Second,
		RefreshInterval: 10 * time.Second,
	}
}

// ConsulServiceEntry represents a Consul service entry
type ConsulServiceEntry struct {
	Node struct {
		ID      string `json:"ID"`
		Node    string `json:"Node"`
		Address string `json:"Address"`
	} `json:"Node"`
	Service struct {
		ID      string   `json:"ID"`
		Service string   `json:"Service"`
		Tags    []string `json:"Tags"`
		Address string   `json:"Address"`
		Port    int      `json:"Port"`
		Weights struct {
			Passing int `json:"Passing"`
			Warning int `json:"Warning"`
		} `json:"Weights"`
	} `json:"Service"`
	Checks []struct {
		Status string `json:"Status"`
	} `json:"Checks"`
}

// ConsulNamingService implements NamingService using Consul
type ConsulNamingService struct {
	config      *ConsulConfig
	client      *http.Client
	mu          sync.RWMutex
	services    map[string][]ServerNode
	watches     map[string][]func([]ServerNode)
	lastIndex   map[string]uint64
	stopCh      chan struct{}
}

// NewConsulNamingService creates a new ConsulNamingService
func NewConsulNamingService(config *ConsulConfig) *ConsulNamingService {
	if config == nil {
		config = DefaultConsulConfig()
	}
	
	return &ConsulNamingService{
		config:    config,
		client:    &http.Client{Timeout: config.WaitTime + 5*time.Second},
		services:  make(map[string][]ServerNode),
		watches:   make(map[string][]func([]ServerNode)),
		lastIndex: make(map[string]uint64),
		stopCh:    make(chan struct{}),
	}
}

// Name returns the naming service name
func (c *ConsulNamingService) Name() string {
	return "consul"
}

// GetServers returns servers for a service
func (c *ConsulNamingService) GetServers(serviceName string) ([]ServerNode, error) {
	c.mu.RLock()
	if servers, ok := c.services[serviceName]; ok {
		result := make([]ServerNode, len(servers))
		copy(result, servers)
		c.mu.RUnlock()
		return result, nil
	}
	c.mu.RUnlock()
	
	// Fetch from Consul
	return c.fetchServers(serviceName, 0)
}

func (c *ConsulNamingService) fetchServers(serviceName string, waitIndex uint64) ([]ServerNode, error) {
	url := fmt.Sprintf("http://%s/v1/health/service/%s?passing=true", c.config.Address, serviceName)
	
	if c.config.Datacenter != "" {
		url += "&dc=" + c.config.Datacenter
	}
	
	if waitIndex > 0 {
		url += fmt.Sprintf("&index=%d&wait=%s", waitIndex, c.config.WaitTime)
	}
	
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return nil, err
	}
	
	if c.config.Token != "" {
		req.Header.Set("X-Consul-Token", c.config.Token)
	}
	
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("consul returned status %d", resp.StatusCode)
	}
	
	// Parse X-Consul-Index header
	indexStr := resp.Header.Get("X-Consul-Index")
	if indexStr != "" {
		newIndex, _ := strconv.ParseUint(indexStr, 10, 64)
		c.mu.Lock()
		c.lastIndex[serviceName] = newIndex
		c.mu.Unlock()
	}
	
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	
	var entries []ConsulServiceEntry
	if err := json.Unmarshal(body, &entries); err != nil {
		return nil, err
	}
	
	servers := make([]ServerNode, 0, len(entries))
	for _, entry := range entries {
		// Determine address
		addr := entry.Service.Address
		if addr == "" {
			addr = entry.Node.Address
		}
		
		server := ServerNode{
			Addr:   fmt.Sprintf("%s:%d", addr, entry.Service.Port),
			Weight: entry.Service.Weights.Passing,
			Tag:    strings.Join(entry.Service.Tags, ","),
		}
		
		if server.Weight == 0 {
			server.Weight = 1
		}
		
		servers = append(servers, server)
	}
	
	// Update cache
	c.mu.Lock()
	c.services[serviceName] = servers
	c.mu.Unlock()
	
	return servers, nil
}

// Watch watches for service changes
func (c *ConsulNamingService) Watch(serviceName string, callback func([]ServerNode)) error {
	c.mu.Lock()
	c.watches[serviceName] = append(c.watches[serviceName], callback)
	c.mu.Unlock()
	
	// Start watching goroutine if not already running
	go c.watchService(serviceName)
	
	return nil
}

func (c *ConsulNamingService) watchService(serviceName string) {
	ticker := time.NewTicker(c.config.RefreshInterval)
	defer ticker.Stop()
	
	for {
		select {
		case <-c.stopCh:
			return
		case <-ticker.C:
			c.mu.RLock()
			lastIndex := c.lastIndex[serviceName]
			c.mu.RUnlock()
			
			servers, err := c.fetchServers(serviceName, lastIndex)
			if err != nil {
				continue
			}
			
			// Notify watchers
			c.mu.RLock()
			callbacks := c.watches[serviceName]
			c.mu.RUnlock()
			
			for _, cb := range callbacks {
				cb(servers)
			}
		}
	}
}

// Stop stops the naming service
func (c *ConsulNamingService) Stop() {
	close(c.stopCh)
}

// Register registers a service with Consul
func (c *ConsulNamingService) Register(serviceName string, addr string, port int, tags []string) error {
	registration := map[string]interface{}{
		"Name":    serviceName,
		"ID":      fmt.Sprintf("%s-%s-%d", serviceName, addr, port),
		"Address": addr,
		"Port":    port,
		"Tags":    tags,
		"Check": map[string]interface{}{
			"TCP":      fmt.Sprintf("%s:%d", addr, port),
			"Interval": "10s",
			"Timeout":  "5s",
		},
	}
	
	body, err := json.Marshal(registration)
	if err != nil {
		return err
	}
	
	url := fmt.Sprintf("http://%s/v1/agent/service/register", c.config.Address)
	req, err := http.NewRequest("PUT", url, strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	
	req.Header.Set("Content-Type", "application/json")
	if c.config.Token != "" {
		req.Header.Set("X-Consul-Token", c.config.Token)
	}
	
	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("consul register returned status %d", resp.StatusCode)
	}
	
	return nil
}

// Deregister deregisters a service from Consul
func (c *ConsulNamingService) Deregister(serviceID string) error {
	url := fmt.Sprintf("http://%s/v1/agent/service/deregister/%s", c.config.Address, serviceID)
	req, err := http.NewRequest("PUT", url, nil)
	if err != nil {
		return err
	}
	
	if c.config.Token != "" {
		req.Header.Set("X-Consul-Token", c.config.Token)
	}
	
	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("consul deregister returned status %d", resp.StatusCode)
	}
	
	return nil
}
