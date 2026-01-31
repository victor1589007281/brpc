package test

import (
	"go-brpc/brpc/naming"
	"testing"
)

func TestServerNodeBasic(t *testing.T) {
	node := naming.NewServerNode("127.0.0.1:8080")

	if node.Host != "127.0.0.1:8080" {
		t.Errorf("Expected host '127.0.0.1:8080', got '%s'", node.Host)
	}

	if node.GetHost() != "127.0.0.1" {
		t.Errorf("Expected GetHost '127.0.0.1', got '%s'", node.GetHost())
	}

	if node.GetPort() != 8080 {
		t.Errorf("Expected port 8080, got %d", node.GetPort())
	}
}

func TestServerNodeWithTag(t *testing.T) {
	node := naming.NewServerNodeWithTag("192.168.1.1:9090", "zone-a")

	if node.Tag != "zone-a" {
		t.Errorf("Expected tag 'zone-a', got '%s'", node.Tag)
	}
}

func TestServerNodeMetadata(t *testing.T) {
	node := naming.NewServerNode("localhost:80")

	// Set meta
	node.SetMeta("key1", "value1")
	node.SetMeta("key2", "value2")

	// Get meta
	if node.GetMeta("key1") != "value1" {
		t.Errorf("Expected 'value1', got '%s'", node.GetMeta("key1"))
	}

	// Get non-existent
	if node.GetMeta("key3") != "" {
		t.Error("Non-existent key should return empty string")
	}

	// Get with default
	if node.GetMetaOrDefault("key3", "default") != "default" {
		t.Error("Should return default value")
	}

	// Has meta
	if !node.HasMeta("key1") {
		t.Error("Should have key1")
	}
	if node.HasMeta("key3") {
		t.Error("Should not have key3")
	}

	// Delete meta
	node.DeleteMeta("key1")
	if node.HasMeta("key1") {
		t.Error("key1 should be deleted")
	}
}

func TestServerNodeWeight(t *testing.T) {
	node := naming.NewServerNode("host:80")

	// Default weight
	if node.GetWeight() != 100 {
		t.Errorf("Expected default weight 100, got %d", node.GetWeight())
	}

	// Set weight
	node.SetWeight(50)
	if node.GetWeight() != 50 {
		t.Errorf("Expected weight 50, got %d", node.GetWeight())
	}
}

func TestServerNodeHealth(t *testing.T) {
	node := naming.NewServerNode("host:80")

	// Default healthy
	if !node.IsHealthy() {
		t.Error("Should be healthy by default")
	}

	// Set unhealthy
	node.SetHealthy(false)
	if node.IsHealthy() {
		t.Error("Should be unhealthy")
	}

	// Set healthy
	node.SetHealthy(true)
	if !node.IsHealthy() {
		t.Error("Should be healthy again")
	}
}

func TestServerNodeRegionZone(t *testing.T) {
	node := naming.NewServerNode("host:80")

	node.SetRegion("us-west")
	node.SetZone("us-west-2a")
	node.SetVersion("1.0.0")

	if node.GetRegion() != "us-west" {
		t.Errorf("Expected region 'us-west', got '%s'", node.GetRegion())
	}

	if node.GetZone() != "us-west-2a" {
		t.Errorf("Expected zone 'us-west-2a', got '%s'", node.GetZone())
	}

	if node.GetVersion() != "1.0.0" {
		t.Errorf("Expected version '1.0.0', got '%s'", node.GetVersion())
	}
}

func TestServerNodeEquality(t *testing.T) {
	node1 := naming.NewServerNodeWithTag("host:80", "tag1")
	node2 := naming.NewServerNodeWithTag("host:80", "tag1")
	node3 := naming.NewServerNodeWithTag("host:80", "tag2")

	if !node1.Equal(&node2) {
		t.Error("node1 and node2 should be equal")
	}

	if node1.Equal(&node3) {
		t.Error("node1 and node3 should not be equal")
	}
}

func TestServerNodeLess(t *testing.T) {
	node1 := naming.NewServerNodeWithTag("a:80", "tag")
	node2 := naming.NewServerNodeWithTag("b:80", "tag")
	node3 := naming.NewServerNodeWithTag("a:80", "tag2")

	if !node1.Less(&node2) {
		t.Error("node1 should be less than node2")
	}

	if !node1.Less(&node3) {
		t.Error("node1 should be less than node3 (same host, different tag)")
	}
}

func TestServerNodeClone(t *testing.T) {
	node := naming.NewServerNodeWithTag("host:80", "tag")
	node.SetMeta("key", "value")

	clone := node.Clone()

	if !node.Equal(&clone) {
		t.Error("Clone should be equal to original")
	}

	// Modify clone
	clone.SetMeta("key", "modified")
	if node.GetMeta("key") == "modified" {
		t.Error("Modifying clone should not affect original")
	}
}

func TestServerNodeList(t *testing.T) {
	list := naming.ServerNodeList{
		naming.NewServerNodeWithTag("host1:80", "zone-a"),
		naming.NewServerNodeWithTag("host2:80", "zone-a"),
		naming.NewServerNodeWithTag("host3:80", "zone-b"),
	}

	// Find
	node, found := list.Find("host1:80")
	if !found {
		t.Error("Should find host1:80")
	}
	if node.Host != "host1:80" {
		t.Error("Found wrong node")
	}

	// Find by tag
	zoneA := list.FindByTag("zone-a")
	if len(zoneA) != 2 {
		t.Errorf("Expected 2 nodes in zone-a, got %d", len(zoneA))
	}

	// Hosts
	hosts := list.Hosts()
	if len(hosts) != 3 {
		t.Errorf("Expected 3 hosts, got %d", len(hosts))
	}
}

func TestServerNodeListFilterHealthy(t *testing.T) {
	list := naming.ServerNodeList{
		naming.NewServerNode("host1:80"),
		naming.NewServerNode("host2:80"),
		naming.NewServerNode("host3:80"),
	}

	list[1].SetHealthy(false)

	healthy := list.FilterHealthy()
	if len(healthy) != 2 {
		t.Errorf("Expected 2 healthy nodes, got %d", len(healthy))
	}
}

func TestServerNodeListFilterByMeta(t *testing.T) {
	list := naming.ServerNodeList{
		naming.NewServerNode("host1:80"),
		naming.NewServerNode("host2:80"),
		naming.NewServerNode("host3:80"),
	}

	list[0].SetMeta("env", "prod")
	list[1].SetMeta("env", "prod")
	list[2].SetMeta("env", "staging")

	prod := list.FilterByMeta("env", "prod")
	if len(prod) != 2 {
		t.Errorf("Expected 2 prod nodes, got %d", len(prod))
	}
}

func TestServerNodeListClone(t *testing.T) {
	list := naming.ServerNodeList{
		naming.NewServerNodeWithTag("host1:80", "tag1"),
	}
	list[0].SetMeta("key", "value")

	clone := list.Clone()

	// Modify clone
	clone[0].SetMeta("key", "modified")

	// Original should be unchanged
	if list[0].GetMeta("key") != "value" {
		t.Error("Original should be unchanged")
	}
}
