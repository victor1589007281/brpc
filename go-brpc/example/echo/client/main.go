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

// Example echo client demonstrating go-brpc usage
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/apache/brpc/go-brpc/brpc"
)

var (
	serverAddr = flag.String("server", "127.0.0.1:8080", "Server address")
	message    = flag.String("message", "Hello, brpc!", "Message to send")
	timeoutMs  = flag.Int("timeout", 1000, "Timeout in milliseconds")
)

// EchoRequest represents an echo request
type EchoRequest struct {
	Message string `json:"message"`
}

// EchoResponse represents an echo response
type EchoResponse struct {
	Message string `json:"message"`
}

func main() {
	flag.Parse()

	// Create channel
	ch := brpc.NewChannel()

	// Configure channel options
	opts := brpc.NewChannelOptions()
	opts.TimeoutMs = int32(*timeoutMs)
	opts.MaxRetry = 3
	opts.Protocol = brpc.ProtocolBaiduStd

	// Initialize channel
	log.Printf("Connecting to %s...", *serverAddr)
	if err := ch.Init(*serverAddr, opts); err != nil {
		log.Fatalf("Failed to init channel: %v", err)
	}
	defer ch.Close()

	// Create controller
	cntl := brpc.NewController()
	cntl.SetTimeoutMs(int32(*timeoutMs))
	cntl.SetLogID(uint64(time.Now().UnixNano()))

	// Create request
	req := EchoRequest{Message: *message}
	reqData, err := json.Marshal(req)
	if err != nil {
		log.Fatalf("Failed to marshal request: %v", err)
	}

	// Call method
	log.Printf("Sending Echo request: %s", *message)
	
	var respData []byte
	var resp interface{} = &respData
	
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(*timeoutMs)*time.Millisecond)
	defer cancel()

	err = ch.CallMethod(ctx, "EchoService", "Echo", cntl, reqData, &resp)

	if err != nil {
		log.Fatalf("RPC failed: %v", err)
	}

	if cntl.Failed() {
		log.Fatalf("RPC failed: [%d] %s", cntl.ErrorCode(), cntl.ErrorText())
	}

	// Parse response
	respBytes, ok := resp.(*[]byte)
	if !ok {
		log.Fatalf("Invalid response type")
	}

	var echoResp EchoResponse
	if err := json.Unmarshal(*respBytes, &echoResp); err != nil {
		log.Fatalf("Failed to parse response: %v", err)
	}

	fmt.Printf("Response: %s\n", echoResp.Message)
	fmt.Printf("Latency: %d us\n", cntl.LatencyUs())
}
