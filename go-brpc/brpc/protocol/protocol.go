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

// Package protocol defines protocol interfaces and implementations
package protocol

import (
	"net"

	"github.com/apache/brpc/go-brpc/brpc/controller"
)

// RequestHandler is the callback for handling requests
type RequestHandler func(cntl *controller.Controller, serviceName, methodName string, request interface{}, response interface{}) error

// Protocol defines the interface for RPC protocols
type Protocol interface {
	// Name returns the protocol name
	Name() string

	// Detect checks if the header matches this protocol
	Detect(header []byte) bool

	// ProcessRequest processes incoming requests
	ProcessRequest(conn net.Conn, header []byte, cntl *controller.Controller, handler RequestHandler) error

	// SerializeRequest serializes the request
	SerializeRequest(cntl *controller.Controller, request interface{}) ([]byte, error)

	// ParseResponse parses the response
	ParseResponse(data []byte, cntl *controller.Controller, response interface{}) error

	// PackRequest packs the request for sending
	PackRequest(cntl *controller.Controller, correlationID uint64, service, method string, request []byte) ([]byte, error)

	// SupportClient returns true if the protocol supports client-side
	SupportClient() bool

	// SupportServer returns true if the protocol supports server-side
	SupportServer() bool
}

// BaseProtocol provides common protocol functionality
type BaseProtocol struct {
	name string
}

// Name returns the protocol name
func (p *BaseProtocol) Name() string {
	return p.name
}
