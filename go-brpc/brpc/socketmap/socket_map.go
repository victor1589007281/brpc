// Package socketmap provides socket management with channel signatures for connection reuse.
package socketmap

import (
	"sync"
	"time"
)

// ChannelSignature represents a unique signature for a channel.
// Different signatures mean that the Channel needs separate sockets.
type ChannelSignature struct {
	Data [2]uint64
}

// Reset resets the signature to zero.
func (cs *ChannelSignature) Reset() {
	cs.Data[0] = 0
	cs.Data[1] = 0
}

// Equal checks if two signatures are equal.
func (cs *ChannelSignature) Equal(other *ChannelSignature) bool {
	return cs.Data[0] == other.Data[0] && cs.Data[1] == other.Data[1]
}

// ServerNode represents a server with address and tag.
type ServerNode struct {
	Host string
	Port int
	Tag  string
}

// SocketMapKey uniquely defines a Socket.
// Socket can't be shared between 2 different SocketMapKeys.
type SocketMapKey struct {
	Peer             ServerNode
	ChannelSignature ChannelSignature
}

// Equal checks if two keys are equal.
func (k *SocketMapKey) Equal(other *SocketMapKey) bool {
	return k.Peer.Host == other.Peer.Host &&
		k.Peer.Port == other.Peer.Port &&
		k.Peer.Tag == other.Peer.Tag &&
		k.ChannelSignature.Equal(&other.ChannelSignature)
}

// Hash returns a hash value for the key.
func (k *SocketMapKey) Hash() uint64 {
	h := uint64(0)
	for _, c := range k.Peer.Host {
		h = h*31 + uint64(c)
	}
	h = h*31 + uint64(k.Peer.Port)
	for _, c := range k.Peer.Tag {
		h = h*31 + uint64(c)
	}
	h = h*101 + k.ChannelSignature.Data[1]
	return h
}

// SocketID represents a unique socket identifier.
type SocketID uint64

// SocketCreator creates sockets on demand.
type SocketCreator interface {
	CreateSocket(opts *SocketOptions) (SocketID, error)
}

// SocketOptions contains options for creating a socket.
type SocketOptions struct {
	RemoteHost string
	RemotePort int
	Tag        string
	SSLContext interface{}
	UseRDMA    bool
}

// HealthCheckOption contains health check options.
type HealthCheckOption struct {
	IntervalSec int
	TimeoutMs   int
}

// SocketMapOptions contains options for SocketMap.
type SocketMapOptions struct {
	// SocketCreator for creating sockets by need.
	SocketCreator SocketCreator

	// Initial size of the map.
	SuggestedMapSize int

	// Idle timeout in seconds. Pooled connections without data transmission
	// for so many seconds will be closed.
	IdleTimeoutSecond int

	// Defer close of connections for so many seconds even if not used.
	DeferCloseSecond int
}

// DefaultSocketMapOptions returns default options.
func DefaultSocketMapOptions() *SocketMapOptions {
	return &SocketMapOptions{
		SuggestedMapSize:  1024,
		IdleTimeoutSecond: 0,
		DeferCloseSecond:  0,
	}
}

// SingleConnection represents a single connection in the map.
type SingleConnection struct {
	RefCount int
	SocketID SocketID
	NoRefUs  int64
}

// SocketMap shares sockets to the same EndPoint.
type SocketMap struct {
	options SocketMapOptions
	mu      sync.RWMutex
	sockets map[uint64]*SingleConnection
	keys    map[uint64]*SocketMapKey

	closeIdleStop chan struct{}
	closeIdleDone chan struct{}
}

// NewSocketMap creates a new SocketMap.
func NewSocketMap() *SocketMap {
	return &SocketMap{
		sockets: make(map[uint64]*SingleConnection),
		keys:    make(map[uint64]*SocketMapKey),
	}
}

// Init initializes the SocketMap with options.
func (sm *SocketMap) Init(opts *SocketMapOptions) error {
	if opts == nil {
		opts = DefaultSocketMapOptions()
	}
	sm.options = *opts

	if sm.options.SuggestedMapSize > 0 {
		sm.sockets = make(map[uint64]*SingleConnection, sm.options.SuggestedMapSize)
		sm.keys = make(map[uint64]*SocketMapKey, sm.options.SuggestedMapSize)
	}

	// Start idle connection watcher if needed
	if sm.options.IdleTimeoutSecond > 0 || sm.options.DeferCloseSecond > 0 {
		sm.closeIdleStop = make(chan struct{})
		sm.closeIdleDone = make(chan struct{})
		go sm.watchConnections()
	}

	return nil
}

// Insert tries to share the Socket to the key.
// If the Socket does not exist, create one.
func (sm *SocketMap) Insert(key *SocketMapKey, sslCtx interface{}, useRDMA bool, hcOption *HealthCheckOption) (SocketID, error) {
	hash := key.Hash()

	sm.mu.Lock()
	defer sm.mu.Unlock()

	// Check if socket already exists
	if conn, ok := sm.sockets[hash]; ok {
		// Verify the key matches
		if existingKey, keyOk := sm.keys[hash]; keyOk && existingKey.Equal(key) {
			conn.RefCount++
			conn.NoRefUs = 0
			return conn.SocketID, nil
		}
	}

	// Create new socket
	if sm.options.SocketCreator == nil {
		return 0, ErrNoSocketCreator
	}

	opts := &SocketOptions{
		RemoteHost: key.Peer.Host,
		RemotePort: key.Peer.Port,
		Tag:        key.Peer.Tag,
		SSLContext: sslCtx,
		UseRDMA:    useRDMA,
	}

	socketID, err := sm.options.SocketCreator.CreateSocket(opts)
	if err != nil {
		return 0, err
	}

	sm.sockets[hash] = &SingleConnection{
		RefCount: 1,
		SocketID: socketID,
		NoRefUs:  0,
	}
	keyCopy := *key
	sm.keys[hash] = &keyCopy

	return socketID, nil
}

// Find finds the SocketID associated with the key.
func (sm *SocketMap) Find(key *SocketMapKey) (SocketID, bool) {
	hash := key.Hash()

	sm.mu.RLock()
	defer sm.mu.RUnlock()

	if conn, ok := sm.sockets[hash]; ok {
		if existingKey, keyOk := sm.keys[hash]; keyOk && existingKey.Equal(key) {
			return conn.SocketID, true
		}
	}
	return 0, false
}

// Remove removes a reference to the socket.
// When ref count reaches 0, the socket will be scheduled for cleanup.
func (sm *SocketMap) Remove(key *SocketMapKey, expectedID SocketID) {
	hash := key.Hash()

	sm.mu.Lock()
	defer sm.mu.Unlock()

	conn, ok := sm.sockets[hash]
	if !ok {
		return
	}

	if conn.SocketID != expectedID {
		return
	}

	conn.RefCount--
	if conn.RefCount <= 0 {
		if sm.options.DeferCloseSecond > 0 {
			conn.NoRefUs = time.Now().UnixMicro()
		} else {
			delete(sm.sockets, hash)
			delete(sm.keys, hash)
		}
	}
}

// List returns all socket IDs.
func (sm *SocketMap) List() []SocketID {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	ids := make([]SocketID, 0, len(sm.sockets))
	for _, conn := range sm.sockets {
		ids = append(ids, conn.SocketID)
	}
	return ids
}

// Size returns the number of sockets.
func (sm *SocketMap) Size() int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return len(sm.sockets)
}

// Close closes the SocketMap and stops background tasks.
func (sm *SocketMap) Close() {
	if sm.closeIdleStop != nil {
		close(sm.closeIdleStop)
		<-sm.closeIdleDone
	}
}

func (sm *SocketMap) watchConnections() {
	defer close(sm.closeIdleDone)

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-sm.closeIdleStop:
			return
		case <-ticker.C:
			sm.cleanupIdleConnections()
		}
	}
}

func (sm *SocketMap) cleanupIdleConnections() {
	now := time.Now().UnixMicro()
	idleTimeoutUs := int64(sm.options.IdleTimeoutSecond) * 1000000
	deferCloseUs := int64(sm.options.DeferCloseSecond) * 1000000

	sm.mu.Lock()
	defer sm.mu.Unlock()

	var toDelete []uint64
	for hash, conn := range sm.sockets {
		if conn.RefCount <= 0 && conn.NoRefUs > 0 {
			if deferCloseUs > 0 && (now-conn.NoRefUs) > deferCloseUs {
				toDelete = append(toDelete, hash)
			}
		} else if idleTimeoutUs > 0 {
			// TODO: Check last activity time
		}
	}

	for _, hash := range toDelete {
		delete(sm.sockets, hash)
		delete(sm.keys, hash)
	}
}

// Error definitions
type SocketMapError string

func (e SocketMapError) Error() string { return string(e) }

const (
	ErrNoSocketCreator SocketMapError = "no socket creator configured"
)

// Global socket map instance
var (
	globalSocketMap     *SocketMap
	globalSocketMapOnce sync.Once
)

// GetGlobalSocketMap returns the global socket map.
func GetGlobalSocketMap() *SocketMap {
	globalSocketMapOnce.Do(func() {
		globalSocketMap = NewSocketMap()
		globalSocketMap.Init(DefaultSocketMapOptions())
	})
	return globalSocketMap
}

// GlobalSocketMapInsert inserts a socket into the global map.
func GlobalSocketMapInsert(key *SocketMapKey, sslCtx interface{}, useRDMA bool, hcOption *HealthCheckOption) (SocketID, error) {
	return GetGlobalSocketMap().Insert(key, sslCtx, useRDMA, hcOption)
}

// GlobalSocketMapFind finds a socket in the global map.
func GlobalSocketMapFind(key *SocketMapKey) (SocketID, bool) {
	return GetGlobalSocketMap().Find(key)
}

// GlobalSocketMapRemove removes a socket from the global map.
func GlobalSocketMapRemove(key *SocketMapKey) {
	// Note: We don't have expected ID in this simplified version
}

// GlobalSocketMapList lists all sockets in the global map.
func GlobalSocketMapList() []SocketID {
	return GetGlobalSocketMap().List()
}
