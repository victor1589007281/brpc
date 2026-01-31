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
	"context"
	"testing"

	"go-brpc/brpc/interceptor"
)

type mockController struct{}

func (m *mockController) GetRequestID() uint64 { return 12345 }

func TestInterceptorBasic(t *testing.T) {
	called := false
	i := interceptor.NewFuncInterceptor(func(ctx context.Context, serviceName, methodName string, request, response interface{}, controller interface{}) bool {
		called = true
		if serviceName != "TestService" {
			t.Errorf("Expected TestService, got %s", serviceName)
		}
		if methodName != "Echo" {
			t.Errorf("Expected Echo, got %s", methodName)
		}
		return true
	})

	result := i.Intercept(context.Background(), "TestService", "Echo", nil, nil, nil)
	if !called {
		t.Error("Interceptor was not called")
	}
	if !result {
		t.Error("Interceptor should return true")
	}
}

func TestInterceptorReject(t *testing.T) {
	i := interceptor.NewFuncInterceptor(func(ctx context.Context, serviceName, methodName string, request, response interface{}, controller interface{}) bool {
		// Reject requests to certain methods
		return methodName != "Forbidden"
	})

	result := i.Intercept(context.Background(), "Service", "Allowed", nil, nil, nil)
	if !result {
		t.Error("Should allow 'Allowed' method")
	}

	result = i.Intercept(context.Background(), "Service", "Forbidden", nil, nil, nil)
	if result {
		t.Error("Should reject 'Forbidden' method")
	}
}

func TestInterceptorChain(t *testing.T) {
	order := []string{}

	i1 := interceptor.NewFuncInterceptor(func(ctx context.Context, serviceName, methodName string, request, response interface{}, controller interface{}) bool {
		order = append(order, "first")
		return true
	})

	i2 := interceptor.NewFuncInterceptor(func(ctx context.Context, serviceName, methodName string, request, response interface{}, controller interface{}) bool {
		order = append(order, "second")
		return true
	})

	i3 := interceptor.NewFuncInterceptor(func(ctx context.Context, serviceName, methodName string, request, response interface{}, controller interface{}) bool {
		order = append(order, "third")
		return true
	})

	chain := interceptor.NewInterceptorChain(i1, i2, i3)
	result := chain.Intercept(context.Background(), "Service", "Method", nil, nil, nil)

	if !result {
		t.Error("Chain should return true when all pass")
	}

	if len(order) != 3 {
		t.Errorf("Expected 3 interceptors called, got %d", len(order))
	}

	if order[0] != "first" || order[1] != "second" || order[2] != "third" {
		t.Errorf("Unexpected order: %v", order)
	}
}

func TestInterceptorChainShortCircuit(t *testing.T) {
	order := []string{}

	i1 := interceptor.NewFuncInterceptor(func(ctx context.Context, serviceName, methodName string, request, response interface{}, controller interface{}) bool {
		order = append(order, "first")
		return true
	})

	i2 := interceptor.NewFuncInterceptor(func(ctx context.Context, serviceName, methodName string, request, response interface{}, controller interface{}) bool {
		order = append(order, "second")
		return false // Reject
	})

	i3 := interceptor.NewFuncInterceptor(func(ctx context.Context, serviceName, methodName string, request, response interface{}, controller interface{}) bool {
		order = append(order, "third")
		return true
	})

	chain := interceptor.NewInterceptorChain(i1, i2, i3)
	result := chain.Intercept(context.Background(), "Service", "Method", nil, nil, nil)

	if result {
		t.Error("Chain should return false when one rejects")
	}

	if len(order) != 2 {
		t.Errorf("Expected 2 interceptors called (short-circuit), got %d", len(order))
	}
}

func TestLoggingInterceptor(t *testing.T) {
	logged := false
	li := interceptor.NewLoggingInterceptor(func(format string, args ...interface{}) {
		logged = true
	})

	result := li.Intercept(context.Background(), "TestService", "TestMethod", nil, nil, &mockController{})
	if !result {
		t.Error("Logging interceptor should allow all requests")
	}
	if !logged {
		t.Error("Logging interceptor should have logged")
	}
}

func TestAuthInterceptor(t *testing.T) {
	ai := interceptor.NewAuthInterceptor(func(ctx context.Context, controller interface{}) bool {
		return ctx.Value("authenticated") == true
	})

	// Unauthenticated
	result := ai.Intercept(context.Background(), "Service", "Method", nil, nil, nil)
	if result {
		t.Error("Should reject unauthenticated request")
	}

	// Authenticated
	ctx := context.WithValue(context.Background(), "authenticated", true)
	result = ai.Intercept(ctx, "Service", "Method", nil, nil, nil)
	if !result {
		t.Error("Should allow authenticated request")
	}
}

func TestMethodFilterInterceptor(t *testing.T) {
	mfi := interceptor.NewMethodFilterInterceptor([]string{"Allowed1", "Allowed2"}, nil)

	result := mfi.Intercept(context.Background(), "Service", "Allowed1", nil, nil, nil)
	if !result {
		t.Error("Should allow Allowed1")
	}

	result = mfi.Intercept(context.Background(), "Service", "Allowed2", nil, nil, nil)
	if !result {
		t.Error("Should allow Allowed2")
	}

	result = mfi.Intercept(context.Background(), "Service", "Forbidden", nil, nil, nil)
	if result {
		t.Error("Should reject Forbidden")
	}
}

func TestMethodFilterInterceptorBlacklist(t *testing.T) {
	mfi := interceptor.NewMethodFilterInterceptor(nil, []string{"Forbidden"})

	result := mfi.Intercept(context.Background(), "Service", "Allowed", nil, nil, nil)
	if !result {
		t.Error("Should allow non-blacklisted method")
	}

	result = mfi.Intercept(context.Background(), "Service", "Forbidden", nil, nil, nil)
	if result {
		t.Error("Should reject blacklisted method")
	}
}
