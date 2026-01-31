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

// Package naming provides naming service implementations
package naming

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apache/brpc/go-brpc/brpc/loadbalancer"
)

// NamingService defines the interface for naming services
type NamingService interface {
	// GetServers returns the list of servers for a service
	GetServers(serviceName string) ([]loadbalancer.ServerNode, error)
	// Watch watches for server changes
	Watch(serviceName string, callback func([]loadbalancer.ServerNode)) error
	// StopWatch stops watching
	StopWatch(serviceName string)
	// Destroy destroys the naming service
	Destroy()
}

// NamingServiceType represents the type of naming service
type NamingServiceType string

const (
	NSTypeDNS      NamingServiceType = "dns"
	NSTypeFile     NamingServiceType = "file"
	NSTypeList     NamingServiceType = "list"
	NSTypeHTTP     NamingServiceType = "http"
	NSTypeConsul   NamingServiceType = "consul"
	NSTypeNacos    NamingServiceType = "nacos"
	NSTypeDiscovery NamingServiceType = "discovery"
)

// ParseURL parses a naming service URL
// Formats:
//   - dns://<domain>
//   - file://<path>
//   - list://addr1,addr2,...
//   - http://<url>
//   - consul://<service>
//   - nacos://<service>
func ParseURL(url string) (NamingServiceType, string, error) {
	parts := strings.SplitN(url, "://", 2)
	if len(parts) == 1 {
		// No protocol, try to parse as address
		return "", url, errors.New("no protocol specified")
	}

	protocol := strings.ToLower(parts[0])
	serviceName := parts[1]

	switch protocol {
	case "dns", "http", "https":
		return NSTypeDNS, serviceName, nil
	case "file":
		return NSTypeFile, serviceName, nil
	case "list":
		return NSTypeList, serviceName, nil
	case "consul":
		return NSTypeConsul, serviceName, nil
	case "nacos":
		return NSTypeNacos, serviceName, nil
	case "discovery":
		return NSTypeDiscovery, serviceName, nil
	default:
		return "", serviceName, fmt.Errorf("unknown protocol: %s", protocol)
	}
}

// Create creates a naming service by type
func Create(nsType NamingServiceType) (NamingService, error) {
	switch nsType {
	case NSTypeDNS:
		return NewDNSNamingService(), nil
	case NSTypeFile:
		return NewFileNamingService(), nil
	case NSTypeList:
		return NewListNamingService(), nil
	case NSTypeConsul:
		return NewConsulNamingService(), nil
	case NSTypeNacos:
		return NewNacosNamingService(), nil
	default:
		return nil, fmt.Errorf("unknown naming service type: %s", nsType)
	}
}

// DNSNamingService implements DNS-based naming service
type DNSNamingService struct {
	mu         sync.RWMutex
	resolver   *net.Resolver
	cache      map[string][]loadbalancer.ServerNode
	cacheTime  map[string]time.Time
	ttl        time.Duration
	watchers   map[string]chan struct{}
}

// NewDNSNamingService creates a new DNSNamingService
func NewDNSNamingService() *DNSNamingService {
	return &DNSNamingService{
		resolver:  net.DefaultResolver,
		cache:     make(map[string][]loadbalancer.ServerNode),
		cacheTime: make(map[string]time.Time),
		ttl:       30 * time.Second,
		watchers:  make(map[string]chan struct{}),
	}
}

// GetServers resolves DNS and returns servers
func (ns *DNSNamingService) GetServers(serviceName string) ([]loadbalancer.ServerNode, error) {
	ns.mu.RLock()
	if servers, ok := ns.cache[serviceName]; ok {
		if time.Since(ns.cacheTime[serviceName]) < ns.ttl {
			ns.mu.RUnlock()
			return servers, nil
		}
	}
	ns.mu.RUnlock()

	// Parse host and port
	host, portStr, err := net.SplitHostPort(serviceName)
	if err != nil {
		host = serviceName
		portStr = "80"
	}
	port, _ := strconv.Atoi(portStr)

	// Resolve DNS
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ips, err := ns.resolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, fmt.Errorf("DNS lookup failed: %w", err)
	}

	servers := make([]loadbalancer.ServerNode, 0, len(ips))
	for _, ip := range ips {
		servers = append(servers, loadbalancer.ServerNode{
			Address: fmt.Sprintf("%s:%d", ip.String(), port),
			Weight:  1,
		})
	}

	// Update cache
	ns.mu.Lock()
	ns.cache[serviceName] = servers
	ns.cacheTime[serviceName] = time.Now()
	ns.mu.Unlock()

	return servers, nil
}

// Watch watches for DNS changes
func (ns *DNSNamingService) Watch(serviceName string, callback func([]loadbalancer.ServerNode)) error {
	ns.mu.Lock()
	stopCh := make(chan struct{})
	ns.watchers[serviceName] = stopCh
	ns.mu.Unlock()

	go func() {
		ticker := time.NewTicker(ns.ttl)
		defer ticker.Stop()

		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				servers, err := ns.GetServers(serviceName)
				if err == nil {
					callback(servers)
				}
			}
		}
	}()

	return nil
}

// StopWatch stops watching
func (ns *DNSNamingService) StopWatch(serviceName string) {
	ns.mu.Lock()
	defer ns.mu.Unlock()

	if ch, ok := ns.watchers[serviceName]; ok {
		close(ch)
		delete(ns.watchers, serviceName)
	}
}

// Destroy destroys the naming service
func (ns *DNSNamingService) Destroy() {
	ns.mu.Lock()
	defer ns.mu.Unlock()

	for _, ch := range ns.watchers {
		close(ch)
	}
	ns.watchers = make(map[string]chan struct{})
}

// FileNamingService implements file-based naming service
type FileNamingService struct {
	mu       sync.RWMutex
	watchers map[string]chan struct{}
}

// NewFileNamingService creates a new FileNamingService
func NewFileNamingService() *FileNamingService {
	return &FileNamingService{
		watchers: make(map[string]chan struct{}),
	}
}

// GetServers reads servers from file
func (ns *FileNamingService) GetServers(filePath string) ([]loadbalancer.ServerNode, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open file: %w", err)
	}
	defer file.Close()

	var servers []loadbalancer.ServerNode
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		// Parse line: address [weight] [tag]
		parts := strings.Fields(line)
		if len(parts) == 0 {
			continue
		}

		node := loadbalancer.ServerNode{
			Address: parts[0],
			Weight:  1,
		}

		if len(parts) > 1 {
			if w, err := strconv.Atoi(parts[1]); err == nil {
				node.Weight = w
			}
		}

		if len(parts) > 2 {
			node.Tag = parts[2]
		}

		servers = append(servers, node)
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("failed to read file: %w", err)
	}

	return servers, nil
}

// Watch watches for file changes
func (ns *FileNamingService) Watch(filePath string, callback func([]loadbalancer.ServerNode)) error {
	ns.mu.Lock()
	stopCh := make(chan struct{})
	ns.watchers[filePath] = stopCh
	ns.mu.Unlock()

	go func() {
		var lastModTime time.Time
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				info, err := os.Stat(filePath)
				if err != nil {
					continue
				}

				if info.ModTime().After(lastModTime) {
					lastModTime = info.ModTime()
					servers, err := ns.GetServers(filePath)
					if err == nil {
						callback(servers)
					}
				}
			}
		}
	}()

	return nil
}

// StopWatch stops watching
func (ns *FileNamingService) StopWatch(filePath string) {
	ns.mu.Lock()
	defer ns.mu.Unlock()

	if ch, ok := ns.watchers[filePath]; ok {
		close(ch)
		delete(ns.watchers, filePath)
	}
}

// Destroy destroys the naming service
func (ns *FileNamingService) Destroy() {
	ns.mu.Lock()
	defer ns.mu.Unlock()

	for _, ch := range ns.watchers {
		close(ch)
	}
	ns.watchers = make(map[string]chan struct{})
}

// ListNamingService implements list-based naming service
type ListNamingService struct {
	mu      sync.RWMutex
	servers map[string][]loadbalancer.ServerNode
}

// NewListNamingService creates a new ListNamingService
func NewListNamingService() *ListNamingService {
	return &ListNamingService{
		servers: make(map[string][]loadbalancer.ServerNode),
	}
}

// GetServers parses the address list
func (ns *ListNamingService) GetServers(addrList string) ([]loadbalancer.ServerNode, error) {
	ns.mu.RLock()
	if servers, ok := ns.servers[addrList]; ok {
		ns.mu.RUnlock()
		return servers, nil
	}
	ns.mu.RUnlock()

	// Parse comma-separated list
	addrs := strings.Split(addrList, ",")
	servers := make([]loadbalancer.ServerNode, 0, len(addrs))

	for _, addr := range addrs {
		addr = strings.TrimSpace(addr)
		if addr == "" {
			continue
		}

		// Parse weight if present: addr*weight
		weight := 1
		if idx := strings.LastIndex(addr, "*"); idx != -1 {
			if w, err := strconv.Atoi(addr[idx+1:]); err == nil {
				weight = w
				addr = addr[:idx]
			}
		}

		// Ensure port is present
		if _, _, err := net.SplitHostPort(addr); err != nil {
			// Try to add default port
			addr = addr + ":80"
		}

		servers = append(servers, loadbalancer.ServerNode{
			Address: addr,
			Weight:  weight,
		})
	}

	// Cache the result
	ns.mu.Lock()
	ns.servers[addrList] = servers
	ns.mu.Unlock()

	return servers, nil
}

// Watch is a no-op for list naming service
func (ns *ListNamingService) Watch(serviceName string, callback func([]loadbalancer.ServerNode)) error {
	// List is static, no need to watch
	return nil
}

// StopWatch is a no-op
func (ns *ListNamingService) StopWatch(serviceName string) {}

// Destroy is a no-op
func (ns *ListNamingService) Destroy() {}

// ConsulNamingService implements Consul-based naming service
type ConsulNamingService struct {
	mu       sync.RWMutex
	address  string
	watchers map[string]chan struct{}
}

// NewConsulNamingService creates a new ConsulNamingService
func NewConsulNamingService() *ConsulNamingService {
	return &ConsulNamingService{
		address:  "127.0.0.1:8500", // Default Consul address
		watchers: make(map[string]chan struct{}),
	}
}

// SetAddress sets the Consul address
func (ns *ConsulNamingService) SetAddress(address string) {
	ns.address = address
}

// GetServers gets servers from Consul
func (ns *ConsulNamingService) GetServers(serviceName string) ([]loadbalancer.ServerNode, error) {
	// In a real implementation, this would use the Consul API
	// For now, return a placeholder implementation
	return nil, fmt.Errorf("Consul support requires github.com/hashicorp/consul/api")
}

// Watch watches for service changes
func (ns *ConsulNamingService) Watch(serviceName string, callback func([]loadbalancer.ServerNode)) error {
	return fmt.Errorf("Consul watch not implemented")
}

// StopWatch stops watching
func (ns *ConsulNamingService) StopWatch(serviceName string) {
	ns.mu.Lock()
	defer ns.mu.Unlock()

	if ch, ok := ns.watchers[serviceName]; ok {
		close(ch)
		delete(ns.watchers, serviceName)
	}
}

// Destroy destroys the naming service
func (ns *ConsulNamingService) Destroy() {
	ns.mu.Lock()
	defer ns.mu.Unlock()

	for _, ch := range ns.watchers {
		close(ch)
	}
	ns.watchers = make(map[string]chan struct{})
}

// NacosNamingService implements Nacos-based naming service
type NacosNamingService struct {
	mu       sync.RWMutex
	address  string
	watchers map[string]chan struct{}
}

// NewNacosNamingService creates a new NacosNamingService
func NewNacosNamingService() *NacosNamingService {
	return &NacosNamingService{
		address:  "127.0.0.1:8848", // Default Nacos address
		watchers: make(map[string]chan struct{}),
	}
}

// SetAddress sets the Nacos address
func (ns *NacosNamingService) SetAddress(address string) {
	ns.address = address
}

// GetServers gets servers from Nacos
func (ns *NacosNamingService) GetServers(serviceName string) ([]loadbalancer.ServerNode, error) {
	// In a real implementation, this would use the Nacos SDK
	return nil, fmt.Errorf("Nacos support requires github.com/nacos-group/nacos-sdk-go/v2")
}

// Watch watches for service changes
func (ns *NacosNamingService) Watch(serviceName string, callback func([]loadbalancer.ServerNode)) error {
	return fmt.Errorf("Nacos watch not implemented")
}

// StopWatch stops watching
func (ns *NacosNamingService) StopWatch(serviceName string) {
	ns.mu.Lock()
	defer ns.mu.Unlock()

	if ch, ok := ns.watchers[serviceName]; ok {
		close(ch)
		delete(ns.watchers, serviceName)
	}
}

// Destroy destroys the naming service
func (ns *NacosNamingService) Destroy() {
	ns.mu.Lock()
	defer ns.mu.Unlock()

	for _, ch := range ns.watchers {
		close(ch)
	}
	ns.watchers = make(map[string]chan struct{})
}
