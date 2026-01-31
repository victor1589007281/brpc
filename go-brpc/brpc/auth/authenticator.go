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

// Package auth provides authentication interfaces and implementations
package auth

import (
	"encoding/base64"
	"fmt"
	"net"
	"strings"
)

// AuthContext holds authentication context information
type AuthContext struct {
	user      string
	group     string
	roles     string
	starter   string
	isService bool
}

// NewAuthContext creates a new AuthContext
func NewAuthContext() *AuthContext {
	return &AuthContext{}
}

// User returns the authenticated user
func (c *AuthContext) User() string {
	return c.user
}

// SetUser sets the authenticated user
func (c *AuthContext) SetUser(user string) {
	c.user = user
}

// Group returns the user's group
func (c *AuthContext) Group() string {
	return c.group
}

// SetGroup sets the user's group
func (c *AuthContext) SetGroup(group string) {
	c.group = group
}

// Roles returns the user's roles
func (c *AuthContext) Roles() string {
	return c.roles
}

// SetRoles sets the user's roles
func (c *AuthContext) SetRoles(roles string) {
	c.roles = roles
}

// Starter returns the starter information
func (c *AuthContext) Starter() string {
	return c.starter
}

// SetStarter sets the starter information
func (c *AuthContext) SetStarter(starter string) {
	c.starter = starter
}

// IsService returns whether this is a service context
func (c *AuthContext) IsService() bool {
	return c.isService
}

// SetIsService sets whether this is a service context
func (c *AuthContext) SetIsService(isService bool) {
	c.isService = isService
}

// String returns a string representation
func (c *AuthContext) String() string {
	kind := "user"
	if c.isService {
		kind = "service"
	}
	return fmt.Sprintf("[name=%s [This is a %s], group=%s, roles=%s, starter=%s]",
		c.user, kind, c.group, c.roles, c.starter)
}

// Authenticator is the interface for authentication
type Authenticator interface {
	// GenerateCredential generates credential information for client
	// Returns credential string and error
	GenerateCredential() (string, error)

	// VerifyCredential verifies credential from client
	// Returns error if verification fails
	VerifyCredential(authStr string, clientAddr net.Addr, outCtx *AuthContext) error

	// GetUnauthorizedErrorText returns error text for unauthorized access
	GetUnauthorizedErrorText() string
}

// NoopAuthenticator is an authenticator that always succeeds
type NoopAuthenticator struct{}

// GenerateCredential returns empty credential
func (a *NoopAuthenticator) GenerateCredential() (string, error) {
	return "", nil
}

// VerifyCredential always succeeds
func (a *NoopAuthenticator) VerifyCredential(authStr string, clientAddr net.Addr, outCtx *AuthContext) error {
	return nil
}

// GetUnauthorizedErrorText returns empty string
func (a *NoopAuthenticator) GetUnauthorizedErrorText() string {
	return ""
}

// BasicAuthenticator implements HTTP Basic authentication
type BasicAuthenticator struct {
	username string
	password string
	realm    string
}

// NewBasicAuthenticator creates a new BasicAuthenticator
func NewBasicAuthenticator(username, password, realm string) *BasicAuthenticator {
	return &BasicAuthenticator{
		username: username,
		password: password,
		realm:    realm,
	}
}

// GenerateCredential generates Basic auth credential
func (a *BasicAuthenticator) GenerateCredential() (string, error) {
	credential := base64.StdEncoding.EncodeToString([]byte(a.username + ":" + a.password))
	return "Basic " + credential, nil
}

// VerifyCredential verifies Basic auth credential
func (a *BasicAuthenticator) VerifyCredential(authStr string, clientAddr net.Addr, outCtx *AuthContext) error {
	if !strings.HasPrefix(authStr, "Basic ") {
		return fmt.Errorf("invalid auth scheme")
	}

	decoded, err := base64.StdEncoding.DecodeString(authStr[6:])
	if err != nil {
		return fmt.Errorf("failed to decode credential: %v", err)
	}

	parts := strings.SplitN(string(decoded), ":", 2)
	if len(parts) != 2 {
		return fmt.Errorf("invalid credential format")
	}

	if parts[0] != a.username || parts[1] != a.password {
		return fmt.Errorf("authentication failed")
	}

	if outCtx != nil {
		outCtx.SetUser(parts[0])
	}

	return nil
}

// GetUnauthorizedErrorText returns WWW-Authenticate header value
func (a *BasicAuthenticator) GetUnauthorizedErrorText() string {
	return fmt.Sprintf("Basic realm=\"%s\"", a.realm)
}

// TokenAuthenticator implements token-based authentication
type TokenAuthenticator struct {
	token     string
	validator func(token string) (*AuthContext, error)
}

// NewTokenAuthenticator creates a new TokenAuthenticator
func NewTokenAuthenticator(token string) *TokenAuthenticator {
	return &TokenAuthenticator{token: token}
}

// NewTokenAuthenticatorWithValidator creates a TokenAuthenticator with custom validator
func NewTokenAuthenticatorWithValidator(validator func(token string) (*AuthContext, error)) *TokenAuthenticator {
	return &TokenAuthenticator{validator: validator}
}

// GenerateCredential generates Bearer token credential
func (a *TokenAuthenticator) GenerateCredential() (string, error) {
	return "Bearer " + a.token, nil
}

// VerifyCredential verifies Bearer token
func (a *TokenAuthenticator) VerifyCredential(authStr string, clientAddr net.Addr, outCtx *AuthContext) error {
	if !strings.HasPrefix(authStr, "Bearer ") {
		return fmt.Errorf("invalid auth scheme")
	}

	token := authStr[7:]

	if a.validator != nil {
		ctx, err := a.validator(token)
		if err != nil {
			return err
		}
		if outCtx != nil && ctx != nil {
			*outCtx = *ctx
		}
		return nil
	}

	if token != a.token {
		return fmt.Errorf("invalid token")
	}

	return nil
}

// GetUnauthorizedErrorText returns error text for Bearer auth
func (a *TokenAuthenticator) GetUnauthorizedErrorText() string {
	return "Bearer"
}

// CompositeAuthenticator tries multiple authenticators
type CompositeAuthenticator struct {
	authenticators []Authenticator
}

// NewCompositeAuthenticator creates a new CompositeAuthenticator
func NewCompositeAuthenticator(authenticators ...Authenticator) *CompositeAuthenticator {
	return &CompositeAuthenticator{authenticators: authenticators}
}

// GenerateCredential uses the first authenticator
func (a *CompositeAuthenticator) GenerateCredential() (string, error) {
	if len(a.authenticators) == 0 {
		return "", fmt.Errorf("no authenticators configured")
	}
	return a.authenticators[0].GenerateCredential()
}

// VerifyCredential tries each authenticator until one succeeds
func (a *CompositeAuthenticator) VerifyCredential(authStr string, clientAddr net.Addr, outCtx *AuthContext) error {
	var lastErr error
	for _, auth := range a.authenticators {
		err := auth.VerifyCredential(authStr, clientAddr, outCtx)
		if err == nil {
			return nil
		}
		lastErr = err
	}
	if lastErr != nil {
		return lastErr
	}
	return fmt.Errorf("no authenticators configured")
}

// GetUnauthorizedErrorText returns combined error text
func (a *CompositeAuthenticator) GetUnauthorizedErrorText() string {
	var texts []string
	for _, auth := range a.authenticators {
		if text := auth.GetUnauthorizedErrorText(); text != "" {
			texts = append(texts, text)
		}
	}
	return strings.Join(texts, ", ")
}
