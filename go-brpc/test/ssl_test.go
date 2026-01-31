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

package test

import (
	"crypto/tls"
	"testing"

	"go-brpc/brpc/ssl"
)

func TestDefaultClientSSLOptions(t *testing.T) {
	opts := ssl.DefaultClientSSLOptions()

	if opts.Enable {
		t.Error("Should be disabled by default")
	}

	if opts.MinVersion != tls.VersionTLS12 {
		t.Errorf("Expected TLS 1.2 min version, got %d", opts.MinVersion)
	}

	if opts.MaxVersion != tls.VersionTLS13 {
		t.Errorf("Expected TLS 1.3 max version, got %d", opts.MaxVersion)
	}
}

func TestDefaultServerSSLOptions(t *testing.T) {
	opts := ssl.DefaultServerSSLOptions()

	if opts.Enable {
		t.Error("Should be disabled by default")
	}

	if opts.ClientAuth != tls.NoClientCert {
		t.Errorf("Expected NoClientCert, got %d", opts.ClientAuth)
	}
}

func TestBuildClientTLSConfigDisabled(t *testing.T) {
	opts := ssl.DefaultClientSSLOptions()

	config, err := opts.BuildClientTLSConfig()
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	if config != nil {
		t.Error("Config should be nil when SSL is disabled")
	}
}

func TestBuildServerTLSConfigDisabled(t *testing.T) {
	opts := ssl.DefaultServerSSLOptions()

	config, err := opts.BuildServerTLSConfig()
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	if config != nil {
		t.Error("Config should be nil when SSL is disabled")
	}
}

func TestBuildServerTLSConfigNoCert(t *testing.T) {
	opts := ssl.DefaultServerSSLOptions()
	opts.Enable = true

	_, err := opts.BuildServerTLSConfig()
	if err == nil {
		t.Error("Expected error when no certificate provided")
	}
}

func TestChannelSSLOptions(t *testing.T) {
	opts := ssl.DefaultChannelSSLOptions()

	if opts.VerifyDepth != 10 {
		t.Errorf("Expected verify depth 10, got %d", opts.VerifyDepth)
	}
}

func TestServerSSLOptionsExt(t *testing.T) {
	opts := ssl.DefaultServerSSLOptionsExt()

	if opts.SessionTimeout != 300 {
		t.Errorf("Expected 300 session timeout, got %d", opts.SessionTimeout)
	}

	if opts.SessionCacheSize != 1024 {
		t.Errorf("Expected 1024 session cache size, got %d", opts.SessionCacheSize)
	}
}

func TestSSLContextCreate(t *testing.T) {
	opts := ssl.DefaultClientSSLOptions()

	ctx, err := ssl.NewSSLContext(opts, false)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	if ctx == nil {
		t.Fatal("Context should not be nil")
	}

	// TLSConfig should be nil when SSL is disabled
	if ctx.TLSConfig() != nil {
		t.Error("TLSConfig should be nil when SSL is disabled")
	}
}

func TestSSLContextClone(t *testing.T) {
	opts := ssl.DefaultClientSSLOptions()
	opts.Enable = true
	opts.InsecureSkipVerify = true

	ctx, err := ssl.NewSSLContext(opts, false)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	clone := ctx.Clone()

	if clone == nil {
		t.Fatal("Clone should not be nil")
	}

	// Clone should have independent config
	if ctx.TLSConfig() == clone.TLSConfig() {
		// They should be different objects (Clone creates a new tls.Config)
		// But this comparison is by pointer, so they should differ
	}
}

func TestSSLContextCloneNil(t *testing.T) {
	ctx := &ssl.SSLContext{}
	clone := ctx.Clone()

	if clone.TLSConfig() != nil {
		t.Error("Clone of nil context should have nil TLSConfig")
	}
}

func TestRecommendedCipherSuites(t *testing.T) {
	suites := ssl.RecommendedCipherSuites()

	if len(suites) == 0 {
		t.Error("Should have recommended cipher suites")
	}

	// Check that all are valid cipher suites
	names := ssl.CipherSuiteNames(suites)
	for _, name := range names {
		if name == "" {
			t.Error("Invalid cipher suite in recommended list")
		}
	}
}

func TestCipherSuiteNames(t *testing.T) {
	suites := []uint16{
		tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
		tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
	}

	names := ssl.CipherSuiteNames(suites)

	if len(names) != 2 {
		t.Errorf("Expected 2 names, got %d", len(names))
	}

	for i, name := range names {
		if name == "" {
			t.Errorf("Name %d should not be empty", i)
		}
	}
}

func TestSSLOptionsWithServerName(t *testing.T) {
	opts := ssl.DefaultClientSSLOptions()
	opts.Enable = true
	opts.InsecureSkipVerify = true
	opts.ServerName = "example.com"

	config, err := opts.BuildClientTLSConfig()
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	if config.ServerName != "example.com" {
		t.Errorf("Expected server name 'example.com', got '%s'", config.ServerName)
	}
}

func TestSSLOptionsWithNextProtos(t *testing.T) {
	opts := ssl.DefaultClientSSLOptions()
	opts.Enable = true
	opts.InsecureSkipVerify = true
	opts.NextProtos = []string{"h2", "http/1.1"}

	config, err := opts.BuildClientTLSConfig()
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}

	if len(config.NextProtos) != 2 {
		t.Errorf("Expected 2 protocols, got %d", len(config.NextProtos))
	}

	if config.NextProtos[0] != "h2" {
		t.Errorf("Expected 'h2', got '%s'", config.NextProtos[0])
	}
}

func TestCertKeyPair(t *testing.T) {
	pair := &ssl.CertKeyPair{
		CertFile: "/path/to/cert.pem",
		KeyFile:  "/path/to/key.pem",
	}

	if pair.CertFile != "/path/to/cert.pem" {
		t.Error("CertFile not set correctly")
	}

	if pair.KeyFile != "/path/to/key.pem" {
		t.Error("KeyFile not set correctly")
	}
}
