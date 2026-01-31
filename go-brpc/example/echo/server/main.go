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

// Example echo server demonstrating go-brpc usage
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"

	"github.com/apache/brpc/go-brpc/brpc"
	"github.com/apache/brpc/go-brpc/brpc/controller"
)

var (
	port = flag.Int("port", 8080, "Port to listen on")
)

// EchoRequest represents an echo request
type EchoRequest struct {
	Message string `json:"message"`
}

// EchoResponse represents an echo response
type EchoResponse struct {
	Message string `json:"message"`
}

// EchoService implements the echo service
type EchoService struct{}

// ServiceName returns the service name
func (s *EchoService) ServiceName() string {
	return "EchoService"
}

// MethodNames returns the list of method names
func (s *EchoService) MethodNames() []string {
	return []string{"Echo"}
}

// CallMethod handles method calls
func (s *EchoService) CallMethod(ctx context.Context, methodName string, cntl *controller.Controller, request, response interface{}) error {
	switch methodName {
	case "Echo":
		return s.Echo(ctx, cntl, request, response)
	default:
		return fmt.Errorf("unknown method: %s", methodName)
	}
}

// Echo handles the Echo method
func (s *EchoService) Echo(ctx context.Context, cntl *controller.Controller, request, response interface{}) error {
	// Parse request
	reqData, ok := request.([]byte)
	if !ok {
		return fmt.Errorf("invalid request type")
	}

	var req EchoRequest
	if err := json.Unmarshal(reqData, &req); err != nil {
		return fmt.Errorf("failed to parse request: %w", err)
	}

	log.Printf("Received Echo request: %s (log_id=%d)", req.Message, cntl.LogID())

	// Build response
	resp := EchoResponse{
		Message: req.Message,
	}

	respData, err := json.Marshal(resp)
	if err != nil {
		return fmt.Errorf("failed to marshal response: %w", err)
	}

	// Set response
	if respPtr, ok := response.(*interface{}); ok {
		*respPtr = respData
	}

	return nil
}

func main() {
	flag.Parse()

	// Create server
	server := brpc.NewServer()

	// Set version
	server.SetVersion("1.0.0")

	// Add echo service
	if err := server.AddService(&EchoService{}); err != nil {
		log.Fatalf("Failed to add service: %v", err)
	}

	// Configure server options
	opts := brpc.NewServerOptions()
	opts.Port = *port
	opts.MaxConcurrency = 1000
	opts.IdleTimeoutSec = 60

	// Start server
	log.Printf("Starting Echo server on port %d...", *port)
	if err := server.Start(opts); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}

	log.Printf("Echo server started successfully")

	// Run until interrupted
	server.RunUntilAskedToQuit()

	log.Println("Server shutdown complete")
}
