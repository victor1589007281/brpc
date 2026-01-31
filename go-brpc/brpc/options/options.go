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

// Package options defines RPC options and configurations
package options

import "time"

// ProtocolType represents the RPC protocol type
type ProtocolType int

const (
	ProtocolUnknown ProtocolType = iota
	ProtocolBaiduStd
	ProtocolHTTP
	ProtocolHTTP2
	ProtocolGRPC
	ProtocolHuluPbrpc
	ProtocolSofaPbrpc
	ProtocolRedis
	ProtocolMemcache
	ProtocolThrift
	ProtocolRTMP
)

// String returns the name of the protocol type
func (p ProtocolType) String() string {
	switch p {
	case ProtocolBaiduStd:
		return "baidu_std"
	case ProtocolHTTP:
		return "http"
	case ProtocolHTTP2:
		return "h2"
	case ProtocolGRPC:
		return "grpc"
	case ProtocolHuluPbrpc:
		return "hulu_pbrpc"
	case ProtocolSofaPbrpc:
		return "sofa_pbrpc"
	case ProtocolRedis:
		return "redis"
	case ProtocolMemcache:
		return "memcache"
	case ProtocolThrift:
		return "thrift"
	case ProtocolRTMP:
		return "rtmp"
	default:
		return "unknown"
	}
}

// ParseProtocolType parses protocol type from string
func ParseProtocolType(s string) ProtocolType {
	switch s {
	case "baidu_std":
		return ProtocolBaiduStd
	case "http":
		return ProtocolHTTP
	case "h2", "http2":
		return ProtocolHTTP2
	case "grpc":
		return ProtocolGRPC
	case "hulu_pbrpc":
		return ProtocolHuluPbrpc
	case "sofa_pbrpc":
		return ProtocolSofaPbrpc
	case "redis":
		return ProtocolRedis
	case "memcache":
		return ProtocolMemcache
	case "thrift":
		return ProtocolThrift
	case "rtmp":
		return ProtocolRTMP
	default:
		return ProtocolUnknown
	}
}

// ConnectionType represents the connection type
type ConnectionType int

const (
	ConnectionTypeUnknown ConnectionType = iota
	ConnectionTypeSingle                 // Single connection, all requests share one connection
	ConnectionTypePooled                 // Connection pool, reuse connections
	ConnectionTypeShort                  // Short connection, new connection per request
)

// String returns the name of the connection type
func (c ConnectionType) String() string {
	switch c {
	case ConnectionTypeSingle:
		return "single"
	case ConnectionTypePooled:
		return "pooled"
	case ConnectionTypeShort:
		return "short"
	default:
		return "unknown"
	}
}

// ParseConnectionType parses connection type from string
func ParseConnectionType(s string) ConnectionType {
	switch s {
	case "single":
		return ConnectionTypeSingle
	case "pooled":
		return ConnectionTypePooled
	case "short":
		return ConnectionTypeShort
	default:
		return ConnectionTypeUnknown
	}
}

// CompressType represents the compression type
type CompressType int

const (
	CompressTypeNone CompressType = iota
	CompressTypeGzip
	CompressTypeZlib
	CompressTypeSnappy
	CompressTypeLZ4
)

// String returns the name of the compress type
func (c CompressType) String() string {
	switch c {
	case CompressTypeNone:
		return "none"
	case CompressTypeGzip:
		return "gzip"
	case CompressTypeZlib:
		return "zlib"
	case CompressTypeSnappy:
		return "snappy"
	case CompressTypeLZ4:
		return "lz4"
	default:
		return "unknown"
	}
}

// LoadBalancerType represents the load balancer type
type LoadBalancerType int

const (
	LoadBalancerRoundRobin LoadBalancerType = iota
	LoadBalancerRandom
	LoadBalancerWeightedRoundRobin
	LoadBalancerWeightedRandom
	LoadBalancerConsistentHash
	LoadBalancerLocalityAware
)

// String returns the name of the load balancer type
func (l LoadBalancerType) String() string {
	switch l {
	case LoadBalancerRoundRobin:
		return "rr"
	case LoadBalancerRandom:
		return "random"
	case LoadBalancerWeightedRoundRobin:
		return "wrr"
	case LoadBalancerWeightedRandom:
		return "wr"
	case LoadBalancerConsistentHash:
		return "c_murmurhash"
	case LoadBalancerLocalityAware:
		return "la"
	default:
		return "rr"
	}
}

// ParseLoadBalancerType parses load balancer type from string
func ParseLoadBalancerType(s string) LoadBalancerType {
	switch s {
	case "rr", "round_robin":
		return LoadBalancerRoundRobin
	case "random":
		return LoadBalancerRandom
	case "wrr", "weighted_round_robin":
		return LoadBalancerWeightedRoundRobin
	case "wr", "weighted_random":
		return LoadBalancerWeightedRandom
	case "c_murmurhash", "c_md5", "consistent_hash":
		return LoadBalancerConsistentHash
	case "la", "locality_aware":
		return LoadBalancerLocalityAware
	default:
		return LoadBalancerRoundRobin
	}
}

// ServerOptions contains server-side configurations
type ServerOptions struct {
	// Port to listen on
	Port int
	// Address to bind (optional, defaults to 0.0.0.0)
	Address string
	// Number of worker goroutines, 0 means use runtime.NumCPU()
	NumThreads int
	// Maximum concurrent requests
	MaxConcurrency int
	// Idle timeout for connections
	IdleTimeoutSec int
	// PID file path
	PidFile string
	// Enable builtin services
	HasBuiltinServices bool
	// Internal port for builtin services
	InternalPort int
	// SSL/TLS options
	SSLOptions *SSLOptions
	// Enable authentication
	Auth Authenticator
}

// NewServerOptions creates default server options
func NewServerOptions() *ServerOptions {
	return &ServerOptions{
		Port:               8080,
		NumThreads:         0,
		MaxConcurrency:     0, // unlimited
		IdleTimeoutSec:     -1,
		HasBuiltinServices: true,
		InternalPort:       -1,
	}
}

// ChannelOptions contains client-side configurations
type ChannelOptions struct {
	// Connection timeout in milliseconds
	ConnectTimeoutMs int32
	// RPC timeout in milliseconds
	TimeoutMs int32
	// Backup request timeout in milliseconds
	BackupRequestMs int32
	// Maximum retry count
	MaxRetry int
	// Protocol type
	Protocol ProtocolType
	// Connection type
	ConnectionType ConnectionType
	// Enable circuit breaker
	EnableCircuitBreaker bool
	// SSL/TLS options
	SSLOptions *SSLOptions
	// Authentication
	Auth Authenticator
	// Connection group (channels with same group share connections)
	ConnectionGroup string
	// Succeed even if no server found
	SucceedWithoutServer bool
}

// NewChannelOptions creates default channel options
func NewChannelOptions() *ChannelOptions {
	return &ChannelOptions{
		ConnectTimeoutMs:     200,
		TimeoutMs:            500,
		BackupRequestMs:      -1,
		MaxRetry:             3,
		Protocol:             ProtocolBaiduStd,
		ConnectionType:       ConnectionTypeSingle,
		EnableCircuitBreaker: false,
		SucceedWithoutServer: true,
	}
}

// SSLOptions contains SSL/TLS configurations
type SSLOptions struct {
	// Path to certificate file
	CertFile string
	// Path to private key file
	KeyFile string
	// Path to CA certificate file (for client verification)
	CAFile string
	// Server name for SNI
	ServerName string
	// Skip server certificate verification (insecure)
	InsecureSkipVerify bool
	// Client authentication mode
	ClientAuth ClientAuthType
}

// ClientAuthType represents client authentication type
type ClientAuthType int

const (
	NoClientCert ClientAuthType = iota
	RequestClientCert
	RequireAnyClientCert
	VerifyClientCertIfGiven
	RequireAndVerifyClientCert
)

// Authenticator is the interface for authentication
type Authenticator interface {
	// GenerateCredential generates authentication credential
	GenerateCredential(authStr string) (string, error)
	// VerifyCredential verifies authentication credential
	VerifyCredential(authStr string, clientAddr string) error
}

// RetryPolicy defines retry behavior
type RetryPolicy interface {
	// DoRetry returns true if the RPC should be retried
	DoRetry(errorCode int) bool
}

// DefaultRetryPolicy is the default retry policy
type DefaultRetryPolicy struct{}

// DoRetry implements RetryPolicy
func (p *DefaultRetryPolicy) DoRetry(errorCode int) bool {
	// Retry on connection failures and timeouts
	switch errorCode {
	case 1009, 1008, 1011, 2003: // EFAILEDSOCKET, ERPCTIMEDOUT, EOVERCROWDED, ELOGOFF
		return true
	default:
		return false
	}
}

// BackupRequestPolicy defines backup request behavior
type BackupRequestPolicy interface {
	// GetBackupRequestMs returns backup request timeout in milliseconds
	// Returns -1 if backup request should not be sent
	GetBackupRequestMs() int32
}

// Timeout helpers
const (
	InfiniteTimeout = time.Duration(-1)
)

// ServiceOptions contains per-service configurations
type ServiceOptions struct {
	// Service ownership
	Ownership ServiceOwnership
	// RESTful URL mappings
	RestfulMappings string
	// Allow accessing service via default URL
	AllowDefaultURL bool
	// Allow converting HTTP body to protobuf
	AllowHTTPBodyToPB bool
}

// ServiceOwnership indicates service ownership
type ServiceOwnership int

const (
	ServerOwnsService ServiceOwnership = iota
	ServerDoesntOwnService
)

// NewServiceOptions creates default service options
func NewServiceOptions() *ServiceOptions {
	return &ServiceOptions{
		Ownership:         ServerDoesntOwnService,
		AllowDefaultURL:   false,
		AllowHTTPBodyToPB: true,
	}
}
