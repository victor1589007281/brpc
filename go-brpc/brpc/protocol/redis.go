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

package protocol

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// RedisReplyType represents the type of Redis reply
type RedisReplyType int

const (
	RedisReplyString RedisReplyType = iota
	RedisReplyError
	RedisReplyInteger
	RedisReplyNil
	RedisReplyArray
	RedisReplyStatus
)

// RedisReply represents a Redis RESP reply
type RedisReply struct {
	Type     RedisReplyType
	Str      string
	Integer  int64
	Array    []*RedisReply
	Err      error
}

// IsNil checks if the reply is nil
func (r *RedisReply) IsNil() bool {
	return r.Type == RedisReplyNil
}

// IsError checks if the reply is an error
func (r *RedisReply) IsError() bool {
	return r.Type == RedisReplyError
}

// String returns string representation
func (r *RedisReply) String() string {
	switch r.Type {
	case RedisReplyString, RedisReplyStatus:
		return r.Str
	case RedisReplyError:
		return fmt.Sprintf("ERR: %s", r.Str)
	case RedisReplyInteger:
		return strconv.FormatInt(r.Integer, 10)
	case RedisReplyNil:
		return "(nil)"
	case RedisReplyArray:
		var parts []string
		for i, item := range r.Array {
			parts = append(parts, fmt.Sprintf("%d) %s", i+1, item.String()))
		}
		return strings.Join(parts, "\n")
	default:
		return ""
	}
}

// RedisRequest represents a Redis request with pipelined commands
type RedisRequest struct {
	commands [][]string
	hasError bool
}

// NewRedisRequest creates a new RedisRequest
func NewRedisRequest() *RedisRequest {
	return &RedisRequest{
		commands: make([][]string, 0),
	}
}

// AddCommand adds a command to the request
func (r *RedisRequest) AddCommand(args ...string) bool {
	if len(args) == 0 {
		r.hasError = true
		return false
	}
	r.commands = append(r.commands, args)
	return true
}

// AddCommandByComponents adds a command using string components
func (r *RedisRequest) AddCommandByComponents(components []string) bool {
	return r.AddCommand(components...)
}

// CommandSize returns the number of commands
func (r *RedisRequest) CommandSize() int {
	return len(r.commands)
}

// HasError returns whether there was an error adding commands
func (r *RedisRequest) HasError() bool {
	return r.hasError
}

// SerializeTo serializes the request to RESP format
func (r *RedisRequest) SerializeTo(w io.Writer) error {
	for _, cmd := range r.commands {
		// Write array header
		if _, err := fmt.Fprintf(w, "*%d\r\n", len(cmd)); err != nil {
			return err
		}

		// Write each argument as bulk string
		for _, arg := range cmd {
			if _, err := fmt.Fprintf(w, "$%d\r\n%s\r\n", len(arg), arg); err != nil {
				return err
			}
		}
	}
	return nil
}

// Bytes returns the serialized request as bytes
func (r *RedisRequest) Bytes() ([]byte, error) {
	var buf bytes.Buffer
	if err := r.SerializeTo(&buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Clear resets the request
func (r *RedisRequest) Clear() {
	r.commands = r.commands[:0]
	r.hasError = false
}

// RedisResponse represents a Redis response with multiple replies
type RedisResponse struct {
	replies []*RedisReply
}

// NewRedisResponse creates a new RedisResponse
func NewRedisResponse() *RedisResponse {
	return &RedisResponse{
		replies: make([]*RedisReply, 0),
	}
}

// ReplySize returns the number of replies
func (r *RedisResponse) ReplySize() int {
	return len(r.replies)
}

// Reply returns the reply at index
func (r *RedisResponse) Reply(index int) *RedisReply {
	if index < 0 || index >= len(r.replies) {
		return &RedisReply{Type: RedisReplyNil}
	}
	return r.replies[index]
}

// AddReply adds a reply
func (r *RedisResponse) AddReply(reply *RedisReply) {
	r.replies = append(r.replies, reply)
}

// Clear resets the response
func (r *RedisResponse) Clear() {
	r.replies = r.replies[:0]
}

// RedisParser parses Redis RESP protocol
type RedisParser struct {
	reader *bufio.Reader
}

// NewRedisParser creates a new RedisParser
func NewRedisParser(reader io.Reader) *RedisParser {
	return &RedisParser{
		reader: bufio.NewReader(reader),
	}
}

// Parse parses a single Redis reply
func (p *RedisParser) Parse() (*RedisReply, error) {
	line, err := p.reader.ReadString('\n')
	if err != nil {
		return nil, err
	}

	if len(line) < 2 {
		return nil, fmt.Errorf("invalid reply line")
	}

	// Remove \r\n
	line = strings.TrimSuffix(line, "\r\n")
	if len(line) == 0 {
		return nil, fmt.Errorf("empty reply line")
	}

	switch line[0] {
	case '+': // Simple string
		return &RedisReply{
			Type: RedisReplyStatus,
			Str:  line[1:],
		}, nil

	case '-': // Error
		return &RedisReply{
			Type: RedisReplyError,
			Str:  line[1:],
		}, nil

	case ':': // Integer
		n, err := strconv.ParseInt(line[1:], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid integer: %v", err)
		}
		return &RedisReply{
			Type:    RedisReplyInteger,
			Integer: n,
		}, nil

	case '$': // Bulk string
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return nil, fmt.Errorf("invalid bulk string length: %v", err)
		}

		if n < 0 {
			return &RedisReply{Type: RedisReplyNil}, nil
		}

		// Read the bulk string data
		data := make([]byte, n+2) // +2 for \r\n
		if _, err := io.ReadFull(p.reader, data); err != nil {
			return nil, err
		}

		return &RedisReply{
			Type: RedisReplyString,
			Str:  string(data[:n]),
		}, nil

	case '*': // Array
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return nil, fmt.Errorf("invalid array length: %v", err)
		}

		if n < 0 {
			return &RedisReply{Type: RedisReplyNil}, nil
		}

		array := make([]*RedisReply, n)
		for i := 0; i < n; i++ {
			reply, err := p.Parse()
			if err != nil {
				return nil, err
			}
			array[i] = reply
		}

		return &RedisReply{
			Type:  RedisReplyArray,
			Array: array,
		}, nil

	default:
		return nil, fmt.Errorf("unknown reply type: %c", line[0])
	}
}

// ParseMultiple parses multiple replies
func (p *RedisParser) ParseMultiple(count int) ([]*RedisReply, error) {
	replies := make([]*RedisReply, 0, count)
	for i := 0; i < count; i++ {
		reply, err := p.Parse()
		if err != nil {
			return replies, err
		}
		replies = append(replies, reply)
	}
	return replies, nil
}

// RedisCommandHandler handles Redis commands on the server side
type RedisCommandHandler interface {
	// Run handles a Redis command
	Run(args []string, output *RedisReply) RedisCommandHandlerResult
}

// RedisCommandHandlerResult represents the result of handling a command
type RedisCommandHandlerResult int

const (
	// RedisCmdHandled indicates the command was handled successfully
	RedisCmdHandled RedisCommandHandlerResult = iota
	// RedisCmdContinue indicates the command handler is in transaction mode
	RedisCmdContinue
	// RedisCmdBatched indicates the command is batched
	RedisCmdBatched
)

// RedisService contains command handlers for Redis server mode
type RedisService struct {
	handlers map[string]RedisCommandHandler
}

// NewRedisService creates a new RedisService
func NewRedisService() *RedisService {
	return &RedisService{
		handlers: make(map[string]RedisCommandHandler),
	}
}

// AddCommandHandler registers a command handler
func (s *RedisService) AddCommandHandler(name string, handler RedisCommandHandler) bool {
	if _, exists := s.handlers[strings.ToUpper(name)]; exists {
		return false
	}
	s.handlers[strings.ToUpper(name)] = handler
	return true
}

// FindCommandHandler finds a command handler
func (s *RedisService) FindCommandHandler(name string) RedisCommandHandler {
	return s.handlers[strings.ToUpper(name)]
}

// RedisProtocol implements the Redis RESP protocol
type RedisProtocol struct {
	BaseProtocol
}

// NewRedisProtocol creates a new RedisProtocol
func NewRedisProtocol() *RedisProtocol {
	return &RedisProtocol{
		BaseProtocol: BaseProtocol{
			name:       "redis",
			clientOnly: false,
		},
	}
}

// Name returns the protocol name
func (p *RedisProtocol) Name() string {
	return "redis"
}

// SerializeRequest serializes a Redis request
func (p *RedisProtocol) SerializeRequest(request interface{}) ([]byte, error) {
	switch req := request.(type) {
	case *RedisRequest:
		return req.Bytes()
	case []string:
		r := NewRedisRequest()
		r.AddCommand(req...)
		return r.Bytes()
	case string:
		r := NewRedisRequest()
		r.AddCommand(strings.Fields(req)...)
		return r.Bytes()
	default:
		return nil, fmt.Errorf("unsupported request type: %T", request)
	}
}

// ParseResponse parses a Redis response
func (p *RedisProtocol) ParseResponse(data []byte) (interface{}, error) {
	parser := NewRedisParser(bytes.NewReader(data))
	return parser.Parse()
}

// ParseRequest parses a Redis request from raw data
func (p *RedisProtocol) ParseRequest(data []byte) (interface{}, error) {
	parser := NewRedisParser(bytes.NewReader(data))
	reply, err := parser.Parse()
	if err != nil {
		return nil, err
	}

	// Convert array reply to command
	if reply.Type != RedisReplyArray || len(reply.Array) == 0 {
		return nil, fmt.Errorf("invalid Redis command format")
	}

	args := make([]string, len(reply.Array))
	for i, item := range reply.Array {
		if item.Type != RedisReplyString {
			return nil, fmt.Errorf("invalid Redis command argument")
		}
		args[i] = item.Str
	}

	return args, nil
}

// SerializeResponse serializes a Redis response
func (p *RedisProtocol) SerializeResponse(response interface{}) ([]byte, error) {
	var buf bytes.Buffer

	switch resp := response.(type) {
	case *RedisReply:
		if err := serializeReply(&buf, resp); err != nil {
			return nil, err
		}
	case string:
		fmt.Fprintf(&buf, "+%s\r\n", resp)
	case int64:
		fmt.Fprintf(&buf, ":%d\r\n", resp)
	case error:
		fmt.Fprintf(&buf, "-%s\r\n", resp.Error())
	case nil:
		buf.WriteString("$-1\r\n")
	default:
		return nil, fmt.Errorf("unsupported response type: %T", response)
	}

	return buf.Bytes(), nil
}

func serializeReply(w io.Writer, reply *RedisReply) error {
	switch reply.Type {
	case RedisReplyStatus:
		_, err := fmt.Fprintf(w, "+%s\r\n", reply.Str)
		return err
	case RedisReplyError:
		_, err := fmt.Fprintf(w, "-%s\r\n", reply.Str)
		return err
	case RedisReplyInteger:
		_, err := fmt.Fprintf(w, ":%d\r\n", reply.Integer)
		return err
	case RedisReplyString:
		_, err := fmt.Fprintf(w, "$%d\r\n%s\r\n", len(reply.Str), reply.Str)
		return err
	case RedisReplyNil:
		_, err := w.Write([]byte("$-1\r\n"))
		return err
	case RedisReplyArray:
		if _, err := fmt.Fprintf(w, "*%d\r\n", len(reply.Array)); err != nil {
			return err
		}
		for _, item := range reply.Array {
			if err := serializeReply(w, item); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("unknown reply type")
	}
}

func init() {
	RegisterProtocol(NewRedisProtocol())
}
