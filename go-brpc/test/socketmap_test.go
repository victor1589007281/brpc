package test

import (
	"go-brpc/brpc/socketmap"
	"testing"
)

func TestChannelSignature(t *testing.T) {
	sig1 := &socketmap.ChannelSignature{}
	sig2 := &socketmap.ChannelSignature{}

	if !sig1.Equal(sig2) {
		t.Error("Empty signatures should be equal")
	}

	sig1.Data[0] = 123
	sig1.Data[1] = 456

	if sig1.Equal(sig2) {
		t.Error("Different signatures should not be equal")
	}

	sig2.Data[0] = 123
	sig2.Data[1] = 456

	if !sig1.Equal(sig2) {
		t.Error("Same signatures should be equal")
	}

	sig1.Reset()
	if sig1.Data[0] != 0 || sig1.Data[1] != 0 {
		t.Error("Reset should zero the signature")
	}
}

func TestSocketMapKey(t *testing.T) {
	key1 := &socketmap.SocketMapKey{
		Peer: socketmap.ServerNode{Host: "127.0.0.1", Port: 8080, Tag: "test"},
	}
	key2 := &socketmap.SocketMapKey{
		Peer: socketmap.ServerNode{Host: "127.0.0.1", Port: 8080, Tag: "test"},
	}

	if !key1.Equal(key2) {
		t.Error("Same keys should be equal")
	}

	key2.Peer.Port = 8081
	if key1.Equal(key2) {
		t.Error("Keys with different ports should not be equal")
	}

	// Test hash
	hash1 := key1.Hash()
	if hash1 == 0 {
		t.Error("Hash should not be zero")
	}
}

type mockSocketCreator struct {
	nextID socketmap.SocketID
}

func (m *mockSocketCreator) CreateSocket(opts *socketmap.SocketOptions) (socketmap.SocketID, error) {
	m.nextID++
	return m.nextID, nil
}

func TestSocketMap(t *testing.T) {
	sm := socketmap.NewSocketMap()
	creator := &mockSocketCreator{}

	opts := &socketmap.SocketMapOptions{
		SocketCreator:    creator,
		SuggestedMapSize: 16,
	}
	if err := sm.Init(opts); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	key := &socketmap.SocketMapKey{
		Peer: socketmap.ServerNode{Host: "127.0.0.1", Port: 8080},
	}

	// Insert
	id1, err := sm.Insert(key, nil, false, nil)
	if err != nil {
		t.Fatalf("Insert failed: %v", err)
	}
	if id1 == 0 {
		t.Error("Socket ID should not be zero")
	}

	// Find
	id2, found := sm.Find(key)
	if !found {
		t.Error("Should find inserted socket")
	}
	if id1 != id2 {
		t.Error("Found socket ID should match inserted ID")
	}

	// Insert again should return same ID
	id3, err := sm.Insert(key, nil, false, nil)
	if err != nil {
		t.Fatalf("Second insert failed: %v", err)
	}
	if id3 != id1 {
		t.Error("Should return same socket on second insert")
	}

	// Size
	if sm.Size() != 1 {
		t.Errorf("Expected size 1, got %d", sm.Size())
	}

	// Remove
	sm.Remove(key, id1)

	// List
	ids := sm.List()
	if len(ids) != 1 { // Still in map until cleanup
		t.Logf("List returned %d IDs", len(ids))
	}

	sm.Close()
}

func TestSocketMapMultipleKeys(t *testing.T) {
	sm := socketmap.NewSocketMap()
	creator := &mockSocketCreator{}

	opts := &socketmap.SocketMapOptions{
		SocketCreator:    creator,
		SuggestedMapSize: 16,
	}
	sm.Init(opts)

	key1 := &socketmap.SocketMapKey{
		Peer: socketmap.ServerNode{Host: "127.0.0.1", Port: 8080},
	}
	key2 := &socketmap.SocketMapKey{
		Peer: socketmap.ServerNode{Host: "127.0.0.1", Port: 8081},
	}

	id1, _ := sm.Insert(key1, nil, false, nil)
	id2, _ := sm.Insert(key2, nil, false, nil)

	if id1 == id2 {
		t.Error("Different keys should have different socket IDs")
	}

	if sm.Size() != 2 {
		t.Errorf("Expected size 2, got %d", sm.Size())
	}

	sm.Close()
}
