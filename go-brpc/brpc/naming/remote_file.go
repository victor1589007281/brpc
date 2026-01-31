// Package naming provides naming service implementations.
// This file implements RemoteFileNamingService.
package naming

import (
	"bufio"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// RemoteFileNamingService fetches server list from a remote file via HTTP.
type RemoteFileNamingService struct {
	*PeriodicNamingService

	// ServerAddr is the HTTP server address.
	ServerAddr string
	// Path is the file path on the server.
	Path string
	// HTTPClient for making requests.
	HTTPClient *http.Client
}

// NewRemoteFileNamingService creates a new remote file naming service.
func NewRemoteFileNamingService(serverAddr, path string) *RemoteFileNamingService {
	rfns := &RemoteFileNamingService{
		PeriodicNamingService: NewPeriodicNamingService(),
		ServerAddr:            serverAddr,
		Path:                  path,
		HTTPClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}

	rfns.GetServersFunc = rfns.getServers
	return rfns
}

func (rfns *RemoteFileNamingService) getServers(serviceName string) ([]ServerNode, error) {
	url := rfns.ServerAddr
	if !strings.HasPrefix(url, "http://") && !strings.HasPrefix(url, "https://") {
		url = "http://" + url
	}
	url = url + rfns.Path

	resp, err := rfns.HTTPClient.Get(url)
	if err != nil {
		return nil, fmt.Errorf("fetch remote file failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("fetch failed with status: %d", resp.StatusCode)
	}

	return rfns.parseServerList(resp.Body)
}

func (rfns *RemoteFileNamingService) parseServerList(r io.Reader) ([]ServerNode, error) {
	var servers []ServerNode
	scanner := bufio.NewScanner(r)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())

		// Skip empty lines and comments
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}

		// Parse line format: host:port [tag]
		parts := strings.Fields(line)
		if len(parts) == 0 {
			continue
		}

		addr := parts[0]
		tag := ""
		if len(parts) > 1 {
			tag = parts[1]
		}

		servers = append(servers, ServerNode{
			Host: addr,
			Tag:  tag,
		})
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("parse server list failed: %w", err)
	}

	return servers, nil
}

// Describe returns a description of this naming service.
func (rfns *RemoteFileNamingService) Describe() string {
	return fmt.Sprintf("RemoteFileNamingService{server=%s, path=%s}", rfns.ServerAddr, rfns.Path)
}

// New creates a new instance of this naming service.
func (rfns *RemoteFileNamingService) New() NamingService {
	return NewRemoteFileNamingService(rfns.ServerAddr, rfns.Path)
}

// Destroy cleans up resources.
func (rfns *RemoteFileNamingService) Destroy() {
	rfns.Stop()
}
