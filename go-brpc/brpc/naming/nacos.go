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
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// NacosConfig contains Nacos configuration
type NacosConfig struct {
	ServerAddr      string
	Namespace       string
	GroupName       string
	Username        string
	Password        string
	RefreshInterval time.Duration
}

// DefaultNacosConfig returns default Nacos configuration
func DefaultNacosConfig() *NacosConfig {
	return &NacosConfig{
		ServerAddr:      "127.0.0.1:8848",
		Namespace:       "public",
		GroupName:       "DEFAULT_GROUP",
		RefreshInterval: 10 * time.Second,
	}
}

// NacosServiceInstance represents a Nacos service instance
type NacosServiceInstance struct {
	InstanceID  string            `json:"instanceId"`
	IP          string            `json:"ip"`
	Port        int               `json:"port"`
	Weight      float64           `json:"weight"`
	Healthy     bool              `json:"healthy"`
	Enabled     bool              `json:"enabled"`
	Ephemeral   bool              `json:"ephemeral"`
	ClusterName string            `json:"clusterName"`
	ServiceName string            `json:"serviceName"`
	Metadata    map[string]string `json:"metadata"`
}

// NacosServiceList represents Nacos service list response
type NacosServiceList struct {
	Hosts []NacosServiceInstance `json:"hosts"`
}

// NacosNamingService implements NamingService using Nacos
type NacosNamingService struct {
	config    *NacosConfig
	client    *http.Client
	mu        sync.RWMutex
	services  map[string][]ServerNode
	watches   map[string][]func([]ServerNode)
	accessToken string
	tokenExpire int64
	stopCh    chan struct{}
}

// NewNacosNamingService creates a new NacosNamingService
func NewNacosNamingService(config *NacosConfig) *NacosNamingService {
	if config == nil {
		config = DefaultNacosConfig()
	}
	
	return &NacosNamingService{
		config:   config,
		client:   &http.Client{Timeout: 30 * time.Second},
		services: make(map[string][]ServerNode),
		watches:  make(map[string][]func([]ServerNode)),
		stopCh:   make(chan struct{}),
	}
}

// Name returns the naming service name
func (n *NacosNamingService) Name() string {
	return "nacos"
}

// login gets access token from Nacos
func (n *NacosNamingService) login() error {
	if n.config.Username == "" {
		return nil
	}
	
	// Check if token is still valid
	if n.accessToken != "" && time.Now().Unix() < n.tokenExpire-60 {
		return nil
	}
	
	data := url.Values{}
	data.Set("username", n.config.Username)
	data.Set("password", n.config.Password)
	
	loginURL := fmt.Sprintf("http://%s/nacos/v1/auth/login", n.config.ServerAddr)
	resp, err := n.client.PostForm(loginURL, data)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("nacos login failed with status %d", resp.StatusCode)
	}
	
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	
	var result struct {
		AccessToken string `json:"accessToken"`
		TokenTTL    int64  `json:"tokenTtl"`
	}
	
	if err := json.Unmarshal(body, &result); err != nil {
		return err
	}
	
	n.accessToken = result.AccessToken
	n.tokenExpire = time.Now().Unix() + result.TokenTTL
	
	return nil
}

// GetServers returns servers for a service
func (n *NacosNamingService) GetServers(serviceName string) ([]ServerNode, error) {
	n.mu.RLock()
	if servers, ok := n.services[serviceName]; ok {
		result := make([]ServerNode, len(servers))
		copy(result, servers)
		n.mu.RUnlock()
		return result, nil
	}
	n.mu.RUnlock()
	
	return n.fetchServers(serviceName)
}

func (n *NacosNamingService) fetchServers(serviceName string) ([]ServerNode, error) {
	// Login if needed
	if err := n.login(); err != nil {
		return nil, err
	}
	
	params := url.Values{}
	params.Set("serviceName", serviceName)
	params.Set("namespaceId", n.config.Namespace)
	params.Set("groupName", n.config.GroupName)
	params.Set("healthyOnly", "true")
	
	if n.accessToken != "" {
		params.Set("accessToken", n.accessToken)
	}
	
	apiURL := fmt.Sprintf("http://%s/nacos/v1/ns/instance/list?%s", n.config.ServerAddr, params.Encode())
	
	resp, err := n.client.Get(apiURL)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("nacos returned status %d", resp.StatusCode)
	}
	
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	
	var serviceList NacosServiceList
	if err := json.Unmarshal(body, &serviceList); err != nil {
		return nil, err
	}
	
	servers := make([]ServerNode, 0, len(serviceList.Hosts))
	for _, instance := range serviceList.Hosts {
		if !instance.Healthy || !instance.Enabled {
			continue
		}
		
		// Build tag from metadata
		var tags []string
		for k, v := range instance.Metadata {
			tags = append(tags, fmt.Sprintf("%s=%s", k, v))
		}
		
		server := ServerNode{
			Addr:   fmt.Sprintf("%s:%d", instance.IP, instance.Port),
			Weight: int(instance.Weight),
			Tag:    strings.Join(tags, ","),
		}
		
		if server.Weight == 0 {
			server.Weight = 1
		}
		
		servers = append(servers, server)
	}
	
	// Update cache
	n.mu.Lock()
	n.services[serviceName] = servers
	n.mu.Unlock()
	
	return servers, nil
}

// Watch watches for service changes
func (n *NacosNamingService) Watch(serviceName string, callback func([]ServerNode)) error {
	n.mu.Lock()
	n.watches[serviceName] = append(n.watches[serviceName], callback)
	n.mu.Unlock()
	
	go n.watchService(serviceName)
	
	return nil
}

func (n *NacosNamingService) watchService(serviceName string) {
	ticker := time.NewTicker(n.config.RefreshInterval)
	defer ticker.Stop()
	
	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			servers, err := n.fetchServers(serviceName)
			if err != nil {
				continue
			}
			
			n.mu.RLock()
			callbacks := n.watches[serviceName]
			n.mu.RUnlock()
			
			for _, cb := range callbacks {
				cb(servers)
			}
		}
	}
}

// Stop stops the naming service
func (n *NacosNamingService) Stop() {
	close(n.stopCh)
}

// Register registers a service with Nacos
func (n *NacosNamingService) Register(serviceName string, ip string, port int, weight float64, metadata map[string]string) error {
	if err := n.login(); err != nil {
		return err
	}
	
	params := url.Values{}
	params.Set("serviceName", serviceName)
	params.Set("ip", ip)
	params.Set("port", strconv.Itoa(port))
	params.Set("weight", strconv.FormatFloat(weight, 'f', 2, 64))
	params.Set("namespaceId", n.config.Namespace)
	params.Set("groupName", n.config.GroupName)
	params.Set("enabled", "true")
	params.Set("healthy", "true")
	params.Set("ephemeral", "true")
	
	if metadata != nil {
		metadataJSON, _ := json.Marshal(metadata)
		params.Set("metadata", string(metadataJSON))
	}
	
	if n.accessToken != "" {
		params.Set("accessToken", n.accessToken)
	}
	
	apiURL := fmt.Sprintf("http://%s/nacos/v1/ns/instance", n.config.ServerAddr)
	resp, err := n.client.PostForm(apiURL, params)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("nacos register failed: %s", string(body))
	}
	
	return nil
}

// Deregister deregisters a service from Nacos
func (n *NacosNamingService) Deregister(serviceName string, ip string, port int) error {
	if err := n.login(); err != nil {
		return err
	}
	
	params := url.Values{}
	params.Set("serviceName", serviceName)
	params.Set("ip", ip)
	params.Set("port", strconv.Itoa(port))
	params.Set("namespaceId", n.config.Namespace)
	params.Set("groupName", n.config.GroupName)
	
	if n.accessToken != "" {
		params.Set("accessToken", n.accessToken)
	}
	
	apiURL := fmt.Sprintf("http://%s/nacos/v1/ns/instance?%s", n.config.ServerAddr, params.Encode())
	req, err := http.NewRequest("DELETE", apiURL, nil)
	if err != nil {
		return err
	}
	
	resp, err := n.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("nacos deregister failed with status %d", resp.StatusCode)
	}
	
	return nil
}

// SendHeartbeat sends heartbeat to Nacos
func (n *NacosNamingService) SendHeartbeat(serviceName string, ip string, port int) error {
	if err := n.login(); err != nil {
		return err
	}
	
	beat := map[string]interface{}{
		"serviceName": serviceName,
		"ip":          ip,
		"port":        port,
		"weight":      1,
		"ephemeral":   true,
	}
	
	beatJSON, _ := json.Marshal(beat)
	
	params := url.Values{}
	params.Set("serviceName", serviceName)
	params.Set("beat", string(beatJSON))
	params.Set("namespaceId", n.config.Namespace)
	params.Set("groupName", n.config.GroupName)
	
	if n.accessToken != "" {
		params.Set("accessToken", n.accessToken)
	}
	
	apiURL := fmt.Sprintf("http://%s/nacos/v1/ns/instance/beat", n.config.ServerAddr)
	resp, err := n.client.PostForm(apiURL, params)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	
	return nil
}
