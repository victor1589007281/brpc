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
	"testing"

	"go-brpc/brpc/auth"
)

func TestAuthContext(t *testing.T) {
	ctx := auth.NewAuthContext()

	ctx.SetUser("testuser")
	ctx.SetGroup("testgroup")
	ctx.SetRoles("admin,user")
	ctx.SetStarter("service1")
	ctx.SetIsService(true)

	if ctx.User() != "testuser" {
		t.Errorf("Expected user 'testuser', got '%s'", ctx.User())
	}

	if ctx.Group() != "testgroup" {
		t.Errorf("Expected group 'testgroup', got '%s'", ctx.Group())
	}

	if ctx.Roles() != "admin,user" {
		t.Errorf("Expected roles 'admin,user', got '%s'", ctx.Roles())
	}

	if !ctx.IsService() {
		t.Error("Expected IsService to be true")
	}

	str := ctx.String()
	if str == "" {
		t.Error("String() should return non-empty string")
	}
}

func TestNoopAuthenticator(t *testing.T) {
	auth := &auth.NoopAuthenticator{}

	cred, err := auth.GenerateCredential()
	if err != nil {
		t.Errorf("GenerateCredential failed: %v", err)
	}
	if cred != "" {
		t.Errorf("Expected empty credential, got '%s'", cred)
	}

	ctx := auth.NewAuthContext()
	err = auth.VerifyCredential("anything", nil, ctx)
	if err != nil {
		t.Errorf("VerifyCredential should succeed: %v", err)
	}

	if auth.GetUnauthorizedErrorText() != "" {
		t.Error("GetUnauthorizedErrorText should return empty")
	}
}

func TestBasicAuthenticator(t *testing.T) {
	ba := auth.NewBasicAuthenticator("user", "pass", "test")

	// Test generate credential
	cred, err := ba.GenerateCredential()
	if err != nil {
		t.Fatalf("GenerateCredential failed: %v", err)
	}

	if cred == "" {
		t.Fatal("Credential should not be empty")
	}

	// Test verify correct credential
	ctx := auth.NewAuthContext()
	err = ba.VerifyCredential(cred, nil, ctx)
	if err != nil {
		t.Errorf("VerifyCredential should succeed: %v", err)
	}

	if ctx.User() != "user" {
		t.Errorf("Expected user 'user', got '%s'", ctx.User())
	}

	// Test verify wrong credential
	err = ba.VerifyCredential("Basic invalid", nil, nil)
	if err == nil {
		t.Error("VerifyCredential should fail with invalid credential")
	}

	// Test wrong scheme
	err = ba.VerifyCredential("Bearer token", nil, nil)
	if err == nil {
		t.Error("VerifyCredential should fail with wrong scheme")
	}

	// Test GetUnauthorizedErrorText
	text := ba.GetUnauthorizedErrorText()
	if text == "" {
		t.Error("GetUnauthorizedErrorText should not be empty")
	}
}

func TestTokenAuthenticator(t *testing.T) {
	ta := auth.NewTokenAuthenticator("secret-token")

	// Test generate credential
	cred, err := ta.GenerateCredential()
	if err != nil {
		t.Fatalf("GenerateCredential failed: %v", err)
	}

	if cred != "Bearer secret-token" {
		t.Errorf("Expected 'Bearer secret-token', got '%s'", cred)
	}

	// Test verify correct token
	err = ta.VerifyCredential(cred, nil, nil)
	if err != nil {
		t.Errorf("VerifyCredential should succeed: %v", err)
	}

	// Test verify wrong token
	err = ta.VerifyCredential("Bearer wrong-token", nil, nil)
	if err == nil {
		t.Error("VerifyCredential should fail with wrong token")
	}
}

func TestTokenAuthenticatorWithValidator(t *testing.T) {
	ta := auth.NewTokenAuthenticatorWithValidator(func(token string) (*auth.AuthContext, error) {
		if token == "valid-token" {
			ctx := auth.NewAuthContext()
			ctx.SetUser("validated-user")
			return ctx, nil
		}
		return nil, nil
	})

	ctx := auth.NewAuthContext()
	err := ta.VerifyCredential("Bearer valid-token", nil, ctx)
	if err != nil {
		t.Errorf("VerifyCredential should succeed: %v", err)
	}

	if ctx.User() != "validated-user" {
		t.Errorf("Expected 'validated-user', got '%s'", ctx.User())
	}
}

func TestCompositeAuthenticator(t *testing.T) {
	basic := auth.NewBasicAuthenticator("user", "pass", "realm")
	token := auth.NewTokenAuthenticator("token")

	composite := auth.NewCompositeAuthenticator(basic, token)

	// Should generate credential from first authenticator
	cred, err := composite.GenerateCredential()
	if err != nil {
		t.Fatalf("GenerateCredential failed: %v", err)
	}

	// Verify with basic auth credential
	err = composite.VerifyCredential(cred, nil, nil)
	if err != nil {
		t.Errorf("VerifyCredential should succeed with basic: %v", err)
	}

	// Verify with token
	err = composite.VerifyCredential("Bearer token", nil, nil)
	if err != nil {
		t.Errorf("VerifyCredential should succeed with token: %v", err)
	}

	// Verify with invalid credential
	err = composite.VerifyCredential("Invalid credential", nil, nil)
	if err == nil {
		t.Error("VerifyCredential should fail with invalid credential")
	}
}
