// Package brpc provides the main entry point for the go-brpc library.
// This file implements global initialization.
package brpc

import (
	"sync"

	// Import all protocol implementations for registration
	_ "go-brpc/brpc/protocol"
)

var (
	globalInitOnce sync.Once
	globalInitDone bool
)

// GlobalInitializeOrDie initializes all global components.
// This function registers all naming services, load balancers, compress handlers, etc.
// It should be called once at startup. Multiple calls are safe but have no effect.
func GlobalInitializeOrDie() {
	globalInitOnce.Do(func() {
		// Initialize protocols (done via init() in protocol packages)
		initializeProtocols()

		// Initialize naming services
		initializeNamingServices()

		// Initialize load balancers
		initializeLoadBalancers()

		// Initialize compress handlers
		initializeCompressHandlers()

		// Initialize concurrency limiters
		initializeConcurrencyLimiters()

		globalInitDone = true
	})
}

// IsGlobalInitialized returns true if GlobalInitializeOrDie has been called.
func IsGlobalInitialized() bool {
	return globalInitDone
}

func initializeProtocols() {
	// Protocols are registered via init() in their respective files:
	// - baidu_std
	// - http
	// - redis
	// - memcache
	// - thrift
	// - nshead
	// - esp
	// - rtmp
}

func initializeNamingServices() {
	// Naming services are created on demand
	// Available implementations:
	// - DNS naming service
	// - File naming service
	// - List naming service
	// - Consul naming service
	// - Nacos naming service
	// - Discovery naming service
	// - Remote file naming service
	// - etcd naming service
	// - ZooKeeper naming service
}

func initializeLoadBalancers() {
	// Load balancers are created on demand
	// Available implementations:
	// - Round robin
	// - Random
	// - Consistent hashing
	// - Locality aware
	// - Weighted round robin
	// - Weighted randomized
	// - Dynamic partition
}

func initializeCompressHandlers() {
	// Compress handlers are registered via init()
	// Available implementations:
	// - gzip
	// - zlib
	// - snappy
	// - lz4
}

func initializeConcurrencyLimiters() {
	// Concurrency limiters are created on demand
	// Available implementations:
	// - Constant concurrency limiter
	// - Auto concurrency limiter
	// - Timeout concurrency limiter
}

// Version returns the library version.
func Version() string {
	return "1.0.0"
}

// DefaultOptions contains default options for common use cases.
var DefaultOptions = struct {
	// Server options
	ServerIdleTimeoutMs   int
	ServerMaxConcurrency  int
	ServerNumThreads      int

	// Channel options
	ChannelTimeoutMs     int
	ChannelMaxRetry      int
	ChannelConnectTimeoutMs int

	// Protocol options
	DefaultProtocol string
}{
	ServerIdleTimeoutMs:    -1,    // No timeout
	ServerMaxConcurrency:   0,     // Unlimited
	ServerNumThreads:       0,     // Auto-detect

	ChannelTimeoutMs:       500,   // 500ms
	ChannelMaxRetry:        3,
	ChannelConnectTimeoutMs: 200,  // 200ms

	DefaultProtocol: "baidu_std",
}
