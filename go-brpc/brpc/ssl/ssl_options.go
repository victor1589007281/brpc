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

// Package ssl provides SSL/TLS configuration options
package ssl

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
)

// SSLOptions contains SSL/TLS configuration options
type SSLOptions struct {
	// Enable enables SSL/TLS
	Enable bool

	// CertFile is the path to the certificate file
	CertFile string

	// KeyFile is the path to the private key file
	KeyFile string

	// CAFile is the path to the CA certificate file for client verification
	CAFile string

	// ServerName is used to verify the hostname
	ServerName string

	// InsecureSkipVerify skips certificate verification (not recommended for production)
	InsecureSkipVerify bool

	// MinVersion is the minimum TLS version (e.g., tls.VersionTLS12)
	MinVersion uint16

	// MaxVersion is the maximum TLS version (e.g., tls.VersionTLS13)
	MaxVersion uint16

	// CipherSuites is a list of cipher suites to use
	CipherSuites []uint16

	// ClientAuth specifies how to handle client certificates
	ClientAuth tls.ClientAuthType

	// ALPN protocols
	NextProtos []string

	// SessionTicketsDisabled disables session tickets
	SessionTicketsDisabled bool

	// RenegotiationSupport controls TLS renegotiation
	RenegotiationSupport tls.RenegotiationSupport
}

// DefaultClientSSLOptions returns default SSL options for clients
func DefaultClientSSLOptions() *SSLOptions {
	return &SSLOptions{
		Enable:     false,
		MinVersion: tls.VersionTLS12,
		MaxVersion: tls.VersionTLS13,
	}
}

// DefaultServerSSLOptions returns default SSL options for servers
func DefaultServerSSLOptions() *SSLOptions {
	return &SSLOptions{
		Enable:     false,
		MinVersion: tls.VersionTLS12,
		MaxVersion: tls.VersionTLS13,
		ClientAuth: tls.NoClientCert,
	}
}

// BuildClientTLSConfig builds a tls.Config for client use
func (o *SSLOptions) BuildClientTLSConfig() (*tls.Config, error) {
	if !o.Enable {
		return nil, nil
	}

	config := &tls.Config{
		InsecureSkipVerify: o.InsecureSkipVerify,
		ServerName:         o.ServerName,
		MinVersion:         o.MinVersion,
		MaxVersion:         o.MaxVersion,
		CipherSuites:       o.CipherSuites,
		NextProtos:         o.NextProtos,
		RenegotiationSupport: o.RenegotiationSupport,
	}

	// Load client certificate if provided
	if o.CertFile != "" && o.KeyFile != "" {
		cert, err := tls.LoadX509KeyPair(o.CertFile, o.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("failed to load client certificate: %v", err)
		}
		config.Certificates = []tls.Certificate{cert}
	}

	// Load CA certificate for server verification
	if o.CAFile != "" {
		caCert, err := os.ReadFile(o.CAFile)
		if err != nil {
			return nil, fmt.Errorf("failed to read CA file: %v", err)
		}
		caCertPool := x509.NewCertPool()
		if !caCertPool.AppendCertsFromPEM(caCert) {
			return nil, fmt.Errorf("failed to parse CA certificate")
		}
		config.RootCAs = caCertPool
	}

	return config, nil
}

// BuildServerTLSConfig builds a tls.Config for server use
func (o *SSLOptions) BuildServerTLSConfig() (*tls.Config, error) {
	if !o.Enable {
		return nil, nil
	}

	if o.CertFile == "" || o.KeyFile == "" {
		return nil, fmt.Errorf("certificate and key files are required for server")
	}

	cert, err := tls.LoadX509KeyPair(o.CertFile, o.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load server certificate: %v", err)
	}

	config := &tls.Config{
		Certificates:           []tls.Certificate{cert},
		MinVersion:             o.MinVersion,
		MaxVersion:             o.MaxVersion,
		CipherSuites:           o.CipherSuites,
		ClientAuth:             o.ClientAuth,
		NextProtos:             o.NextProtos,
		SessionTicketsDisabled: o.SessionTicketsDisabled,
	}

	// Load CA certificate for client verification
	if o.CAFile != "" {
		caCert, err := os.ReadFile(o.CAFile)
		if err != nil {
			return nil, fmt.Errorf("failed to read CA file: %v", err)
		}
		caCertPool := x509.NewCertPool()
		if !caCertPool.AppendCertsFromPEM(caCert) {
			return nil, fmt.Errorf("failed to parse CA certificate")
		}
		config.ClientCAs = caCertPool
	}

	return config, nil
}

// ChannelSSLOptions contains SSL options for channel connections
type ChannelSSLOptions struct {
	SSLOptions

	// VerifyDepth is the maximum depth for certificate chain verification
	VerifyDepth int

	// Ciphers is a colon-separated list of cipher suite names
	Ciphers string

	// Protocols is a comma-separated list of protocols
	Protocols string

	// SNI Server Name Indication
	SNI string
}

// DefaultChannelSSLOptions returns default channel SSL options
func DefaultChannelSSLOptions() *ChannelSSLOptions {
	return &ChannelSSLOptions{
		SSLOptions:  *DefaultClientSSLOptions(),
		VerifyDepth: 10,
	}
}

// ServerSSLOptions contains SSL options for server
type ServerSSLOptions struct {
	SSLOptions

	// ForceSsl forces all connections to use SSL
	ForceSSL bool

	// DefaultCert is used when SNI doesn't match any certificate
	DefaultCert *CertKeyPair

	// SNICerts maps server names to certificates
	SNICerts map[string]*CertKeyPair

	// SessionTimeout is the SSL session timeout in seconds
	SessionTimeout int

	// SessionCacheSize is the size of the SSL session cache
	SessionCacheSize int
}

// CertKeyPair holds a certificate and key pair
type CertKeyPair struct {
	CertFile string
	KeyFile  string
}

// DefaultServerSSLOptionsExt returns default extended server SSL options
func DefaultServerSSLOptionsExt() *ServerSSLOptions {
	return &ServerSSLOptions{
		SSLOptions:       *DefaultServerSSLOptions(),
		SessionTimeout:   300,
		SessionCacheSize: 1024,
	}
}

// BuildTLSConfig builds a tls.Config for server with SNI support
func (o *ServerSSLOptions) BuildTLSConfig() (*tls.Config, error) {
	config, err := o.SSLOptions.BuildServerTLSConfig()
	if err != nil {
		return nil, err
	}

	if config == nil {
		return nil, nil
	}

	// Add SNI certificates
	if len(o.SNICerts) > 0 {
		config.GetCertificate = func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			if pair, ok := o.SNICerts[hello.ServerName]; ok {
				cert, err := tls.LoadX509KeyPair(pair.CertFile, pair.KeyFile)
				if err != nil {
					return nil, err
				}
				return &cert, nil
			}
			// Return default cert
			if len(config.Certificates) > 0 {
				return &config.Certificates[0], nil
			}
			return nil, fmt.Errorf("no certificate for %s", hello.ServerName)
		}
	}

	return config, nil
}

// SSLContext wraps a tls.Config with additional utilities
type SSLContext struct {
	config *tls.Config
}

// NewSSLContext creates a new SSLContext from options
func NewSSLContext(opts *SSLOptions, isServer bool) (*SSLContext, error) {
	var config *tls.Config
	var err error

	if isServer {
		config, err = opts.BuildServerTLSConfig()
	} else {
		config, err = opts.BuildClientTLSConfig()
	}

	if err != nil {
		return nil, err
	}

	return &SSLContext{config: config}, nil
}

// TLSConfig returns the underlying tls.Config
func (c *SSLContext) TLSConfig() *tls.Config {
	return c.config
}

// Clone creates a copy of the SSL context
func (c *SSLContext) Clone() *SSLContext {
	if c.config == nil {
		return &SSLContext{}
	}
	return &SSLContext{config: c.config.Clone()}
}

// CipherSuiteNames returns human-readable names of configured cipher suites
func CipherSuiteNames(suites []uint16) []string {
	names := make([]string, len(suites))
	for i, suite := range suites {
		names[i] = tls.CipherSuiteName(suite)
	}
	return names
}

// RecommendedCipherSuites returns a list of recommended cipher suites
func RecommendedCipherSuites() []uint16 {
	return []uint16{
		tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
		tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
		tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
		tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
		tls.TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
		tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
	}
}
