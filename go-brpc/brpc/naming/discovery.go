// Package naming provides naming service implementations.
// This file implements Discovery naming service (B站服务发现).
package naming

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// DiscoveryRegisterParam contains parameters for registering with Discovery.
type DiscoveryRegisterParam struct {
	AppID    string            `json:"appid"`
	Hostname string            `json:"hostname"`
	Env      string            `json:"env"`
	Zone     string            `json:"zone"`
	Region   string            `json:"region"`
	Addrs    string            `json:"addrs"` // comma-separated addresses
	Status   int               `json:"status"`
	Version  string            `json:"version"`
	Metadata map[string]string `json:"metadata"`
}

// IsValid checks if the parameter is valid.
func (p *DiscoveryRegisterParam) IsValid() bool {
	return p.AppID != "" && p.Addrs != ""
}

// DiscoveryClient is a client for Discovery service registration.
type DiscoveryClient struct {
	mu         sync.Mutex
	registered atomic.Bool
	params     DiscoveryRegisterParam
	cancelFunc context.CancelFunc
	doneChan   chan struct{}

	// Configuration
	DiscoveryServerAddr string
	HTTPClient          *http.Client
}

// NewDiscoveryClient creates a new Discovery client.
func NewDiscoveryClient() *DiscoveryClient {
	return &DiscoveryClient{
		HTTPClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// Register registers the service with Discovery.
func (c *DiscoveryClient) Register(params *DiscoveryRegisterParam) error {
	if c.registered.Load() {
		return nil
	}

	if !params.IsValid() {
		return fmt.Errorf("invalid register params")
	}

	c.mu.Lock()
	c.params = *params
	c.mu.Unlock()

	if err := c.doRegister(); err != nil {
		return err
	}

	c.registered.Store(true)

	// Start periodic renewal
	ctx, cancel := context.WithCancel(context.Background())
	c.cancelFunc = cancel
	c.doneChan = make(chan struct{})
	go c.periodicRenew(ctx)

	return nil
}

// Cancel unregisters the service from Discovery.
func (c *DiscoveryClient) Cancel() error {
	if !c.registered.Load() {
		return nil
	}

	c.mu.Lock()
	if c.cancelFunc != nil {
		c.cancelFunc()
	}
	c.mu.Unlock()

	if c.doneChan != nil {
		<-c.doneChan
	}

	return c.doCancel()
}

func (c *DiscoveryClient) doRegister() error {
	c.mu.Lock()
	params := c.params
	serverAddr := c.DiscoveryServerAddr
	c.mu.Unlock()

	if serverAddr == "" {
		return fmt.Errorf("discovery server address not set")
	}

	data := url.Values{}
	data.Set("appid", params.AppID)
	data.Set("hostname", params.Hostname)
	data.Set("env", params.Env)
	data.Set("zone", params.Zone)
	data.Set("region", params.Region)
	data.Set("addrs", params.Addrs)
	data.Set("status", strconv.Itoa(params.Status))
	data.Set("version", params.Version)

	if len(params.Metadata) > 0 {
		metaJSON, _ := json.Marshal(params.Metadata)
		data.Set("metadata", string(metaJSON))
	}

	resp, err := c.HTTPClient.PostForm(serverAddr+"/discovery/register", data)
	if err != nil {
		return fmt.Errorf("register failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("register failed with status: %d", resp.StatusCode)
	}

	return nil
}

func (c *DiscoveryClient) doRenew() error {
	c.mu.Lock()
	params := c.params
	serverAddr := c.DiscoveryServerAddr
	c.mu.Unlock()

	if serverAddr == "" {
		return fmt.Errorf("discovery server address not set")
	}

	data := url.Values{}
	data.Set("appid", params.AppID)
	data.Set("hostname", params.Hostname)
	data.Set("env", params.Env)

	resp, err := c.HTTPClient.PostForm(serverAddr+"/discovery/renew", data)
	if err != nil {
		return fmt.Errorf("renew failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("renew failed with status: %d", resp.StatusCode)
	}

	return nil
}

func (c *DiscoveryClient) doCancel() error {
	c.mu.Lock()
	params := c.params
	serverAddr := c.DiscoveryServerAddr
	c.mu.Unlock()

	if serverAddr == "" {
		return nil
	}

	data := url.Values{}
	data.Set("appid", params.AppID)
	data.Set("hostname", params.Hostname)
	data.Set("env", params.Env)

	resp, err := c.HTTPClient.PostForm(serverAddr+"/discovery/cancel", data)
	if err != nil {
		return fmt.Errorf("cancel failed: %w", err)
	}
	defer resp.Body.Close()

	c.registered.Store(false)
	return nil
}

func (c *DiscoveryClient) periodicRenew(ctx context.Context) {
	defer close(c.doneChan)

	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := c.doRenew(); err != nil {
				// Log error but continue
				continue
			}
		}
	}
}

// DiscoveryNamingService fetches server list from Discovery.
type DiscoveryNamingService struct {
	*PeriodicNamingService

	// Configuration
	DiscoveryServerAddr string
	HTTPClient          *http.Client
	Env                 string
}

// NewDiscoveryNamingService creates a new Discovery naming service.
func NewDiscoveryNamingService(serverAddr, env string) *DiscoveryNamingService {
	dns := &DiscoveryNamingService{
		PeriodicNamingService: NewPeriodicNamingService(),
		DiscoveryServerAddr:   serverAddr,
		Env:                   env,
		HTTPClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}

	dns.GetServersFunc = dns.getServers
	return dns
}

func (dns *DiscoveryNamingService) getServers(serviceName string) ([]ServerNode, error) {
	if dns.DiscoveryServerAddr == "" {
		return nil, fmt.Errorf("discovery server address not set")
	}

	url := fmt.Sprintf("%s/discovery/fetch?appid=%s&env=%s",
		dns.DiscoveryServerAddr, serviceName, dns.Env)

	resp, err := dns.HTTPClient.Get(url)
	if err != nil {
		return nil, fmt.Errorf("fetch failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch failed with status: %d", resp.StatusCode)
	}

	var result struct {
		Code int `json:"code"`
		Data struct {
			Instances map[string][]struct {
				Addrs    []string          `json:"addrs"`
				Hostname string            `json:"hostname"`
				Status   int               `json:"status"`
				Metadata map[string]string `json:"metadata"`
			} `json:"instances"`
		} `json:"data"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, fmt.Errorf("decode response failed: %w", err)
	}

	var servers []ServerNode
	for zone, instances := range result.Data.Instances {
		for _, inst := range instances {
			if inst.Status != 1 { // 1 means healthy
				continue
			}
			for _, addr := range inst.Addrs {
				servers = append(servers, ServerNode{
					Host: addr,
					Tag:  zone,
					Meta: inst.Metadata,
				})
			}
		}
	}

	return servers, nil
}

// Describe returns a description of this naming service.
func (dns *DiscoveryNamingService) Describe() string {
	return fmt.Sprintf("DiscoveryNamingService{server=%s, env=%s}", dns.DiscoveryServerAddr, dns.Env)
}

// New creates a new instance of this naming service.
func (dns *DiscoveryNamingService) New() NamingService {
	return NewDiscoveryNamingService(dns.DiscoveryServerAddr, dns.Env)
}

// Destroy cleans up resources.
func (dns *DiscoveryNamingService) Destroy() {
	dns.Stop()
}
