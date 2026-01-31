// Package naming provides naming service implementations.
// This file implements ServerNode with metadata support.
package naming

import (
	"fmt"
	"net"
	"strconv"
	"strings"
)

// ServerNode represents a server in a naming service with metadata support.
type ServerNode struct {
	Host string            // host address (IP or hostname with optional port)
	Tag  string            // tag for grouping/routing
	Meta map[string]string // metadata key-value pairs
}

// NewServerNode creates a new ServerNode.
func NewServerNode(host string) ServerNode {
	return ServerNode{
		Host: host,
		Meta: make(map[string]string),
	}
}

// NewServerNodeWithTag creates a new ServerNode with a tag.
func NewServerNodeWithTag(host, tag string) ServerNode {
	return ServerNode{
		Host: host,
		Tag:  tag,
		Meta: make(map[string]string),
	}
}

// NewServerNodeWithPort creates a new ServerNode with explicit host and port.
func NewServerNodeWithPort(host string, port int) ServerNode {
	return ServerNode{
		Host: fmt.Sprintf("%s:%d", host, port),
		Meta: make(map[string]string),
	}
}

// GetHost returns the host part (without port).
func (n *ServerNode) GetHost() string {
	host, _, err := net.SplitHostPort(n.Host)
	if err != nil {
		// No port in the address
		return n.Host
	}
	return host
}

// GetPort returns the port number, or 0 if not specified.
func (n *ServerNode) GetPort() int {
	_, portStr, err := net.SplitHostPort(n.Host)
	if err != nil {
		return 0
	}
	port, _ := strconv.Atoi(portStr)
	return port
}

// SetMeta sets a metadata value.
func (n *ServerNode) SetMeta(key, value string) {
	if n.Meta == nil {
		n.Meta = make(map[string]string)
	}
	n.Meta[key] = value
}

// GetMeta gets a metadata value.
func (n *ServerNode) GetMeta(key string) string {
	if n.Meta == nil {
		return ""
	}
	return n.Meta[key]
}

// GetMetaOrDefault gets a metadata value with a default.
func (n *ServerNode) GetMetaOrDefault(key, defaultValue string) string {
	if n.Meta == nil {
		return defaultValue
	}
	if v, ok := n.Meta[key]; ok {
		return v
	}
	return defaultValue
}

// HasMeta checks if a metadata key exists.
func (n *ServerNode) HasMeta(key string) bool {
	if n.Meta == nil {
		return false
	}
	_, ok := n.Meta[key]
	return ok
}

// DeleteMeta deletes a metadata key.
func (n *ServerNode) DeleteMeta(key string) {
	if n.Meta != nil {
		delete(n.Meta, key)
	}
}

// GetWeight returns the weight from metadata, default 100.
func (n *ServerNode) GetWeight() int {
	if n.Meta == nil {
		return 100
	}
	if w, ok := n.Meta["weight"]; ok {
		if weight, err := strconv.Atoi(w); err == nil {
			return weight
		}
	}
	return 100
}

// SetWeight sets the weight in metadata.
func (n *ServerNode) SetWeight(weight int) {
	n.SetMeta("weight", strconv.Itoa(weight))
}

// IsHealthy returns the health status from metadata, default true.
func (n *ServerNode) IsHealthy() bool {
	if n.Meta == nil {
		return true
	}
	if h, ok := n.Meta["healthy"]; ok {
		return h == "true" || h == "1"
	}
	return true
}

// SetHealthy sets the health status in metadata.
func (n *ServerNode) SetHealthy(healthy bool) {
	if healthy {
		n.SetMeta("healthy", "true")
	} else {
		n.SetMeta("healthy", "false")
	}
}

// GetRegion returns the region from metadata.
func (n *ServerNode) GetRegion() string {
	return n.GetMeta("region")
}

// SetRegion sets the region in metadata.
func (n *ServerNode) SetRegion(region string) {
	n.SetMeta("region", region)
}

// GetZone returns the zone from metadata.
func (n *ServerNode) GetZone() string {
	return n.GetMeta("zone")
}

// SetZone sets the zone in metadata.
func (n *ServerNode) SetZone(zone string) {
	n.SetMeta("zone", zone)
}

// GetVersion returns the version from metadata.
func (n *ServerNode) GetVersion() string {
	return n.GetMeta("version")
}

// SetVersion sets the version in metadata.
func (n *ServerNode) SetVersion(version string) {
	n.SetMeta("version", version)
}

// Equal checks if two server nodes are equal.
func (n *ServerNode) Equal(other *ServerNode) bool {
	return n.Host == other.Host && n.Tag == other.Tag
}

// Less compares two server nodes for sorting.
func (n *ServerNode) Less(other *ServerNode) bool {
	if n.Host != other.Host {
		return n.Host < other.Host
	}
	return n.Tag < other.Tag
}

// String returns a string representation.
func (n *ServerNode) String() string {
	var sb strings.Builder
	sb.WriteString(n.Host)
	if n.Tag != "" {
		sb.WriteString("(tag=")
		sb.WriteString(n.Tag)
		sb.WriteString(")")
	}
	return sb.String()
}

// Clone creates a deep copy of the server node.
func (n *ServerNode) Clone() ServerNode {
	clone := ServerNode{
		Host: n.Host,
		Tag:  n.Tag,
	}
	if n.Meta != nil {
		clone.Meta = make(map[string]string, len(n.Meta))
		for k, v := range n.Meta {
			clone.Meta[k] = v
		}
	}
	return clone
}

// ServerNodeList is a list of server nodes.
type ServerNodeList []ServerNode

// Find finds a server node by host.
func (l ServerNodeList) Find(host string) (ServerNode, bool) {
	for _, n := range l {
		if n.Host == host {
			return n, true
		}
	}
	return ServerNode{}, false
}

// FindByTag finds all server nodes with a specific tag.
func (l ServerNodeList) FindByTag(tag string) ServerNodeList {
	var result ServerNodeList
	for _, n := range l {
		if n.Tag == tag {
			result = append(result, n)
		}
	}
	return result
}

// FilterHealthy returns only healthy nodes.
func (l ServerNodeList) FilterHealthy() ServerNodeList {
	var result ServerNodeList
	for _, n := range l {
		if n.IsHealthy() {
			result = append(result, n)
		}
	}
	return result
}

// FilterByMeta returns nodes matching a metadata filter.
func (l ServerNodeList) FilterByMeta(key, value string) ServerNodeList {
	var result ServerNodeList
	for _, n := range l {
		if n.GetMeta(key) == value {
			result = append(result, n)
		}
	}
	return result
}

// Hosts returns just the host addresses.
func (l ServerNodeList) Hosts() []string {
	hosts := make([]string, len(l))
	for i, n := range l {
		hosts[i] = n.Host
	}
	return hosts
}

// Clone creates a deep copy of the list.
func (l ServerNodeList) Clone() ServerNodeList {
	result := make(ServerNodeList, len(l))
	for i, n := range l {
		result[i] = n.Clone()
	}
	return result
}
