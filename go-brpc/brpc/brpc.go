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

// Package brpc provides the main entry point for go-brpc
package brpc

import (
	"github.com/apache/brpc/go-brpc/brpc/channel"
	"github.com/apache/brpc/go-brpc/brpc/controller"
	"github.com/apache/brpc/go-brpc/brpc/options"
	"github.com/apache/brpc/go-brpc/brpc/server"
)

// Version is the version of go-brpc
const Version = "1.0.0"

// NewServer creates a new Server
func NewServer() *server.Server {
	return server.New()
}

// NewChannel creates a new Channel
func NewChannel() *channel.Channel {
	return channel.New()
}

// NewController creates a new Controller
func NewController() *controller.Controller {
	return controller.New()
}

// NewServerOptions creates default server options
func NewServerOptions() *options.ServerOptions {
	return options.NewServerOptions()
}

// NewChannelOptions creates default channel options
func NewChannelOptions() *options.ChannelOptions {
	return options.NewChannelOptions()
}

// Type aliases for convenience
type (
	Server         = server.Server
	Channel        = channel.Channel
	Controller     = controller.Controller
	ServerOptions  = options.ServerOptions
	ChannelOptions = options.ChannelOptions
	Service        = server.Service
)

// Protocol type aliases
type (
	ProtocolType   = options.ProtocolType
	ConnectionType = options.ConnectionType
	CompressType   = options.CompressType
)

// Protocol type constants
const (
	ProtocolBaiduStd = options.ProtocolBaiduStd
	ProtocolHTTP     = options.ProtocolHTTP
	ProtocolHTTP2    = options.ProtocolHTTP2
	ProtocolGRPC     = options.ProtocolGRPC
)

// Connection type constants
const (
	ConnectionTypeSingle = options.ConnectionTypeSingle
	ConnectionTypePooled = options.ConnectionTypePooled
	ConnectionTypeShort  = options.ConnectionTypeShort
)

// Compress type constants
const (
	CompressTypeNone   = options.CompressTypeNone
	CompressTypeGzip   = options.CompressTypeGzip
	CompressTypeSnappy = options.CompressTypeSnappy
)
