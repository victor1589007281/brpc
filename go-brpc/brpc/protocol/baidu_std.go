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
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync/atomic"

	"github.com/apache/brpc/go-brpc/brpc/controller"
	"github.com/apache/brpc/go-brpc/brpc/errno"
)

// BaiduStd protocol header constants
const (
	// Magic string "PRPC"
	BaiduStdMagic   = "PRPC"
	BaiduStdVersion = 0

	// Header size: 12 bytes
	// 4 bytes magic + 4 bytes body_size + 4 bytes meta_size
	BaiduStdHeaderSize = 12
)

// BaiduStdHeader represents the baidu_std protocol header
type BaiduStdHeader struct {
	Magic    [4]byte
	BodySize uint32
	MetaSize uint32
}

// BaiduStdMeta represents the request/response meta
type BaiduStdMeta struct {
	CorrelationID uint64
	ServiceName   string
	MethodName    string
	LogID         uint64
	CompressType  int32
	ErrorCode     int32
	ErrorText     string
	Attachment    []byte
}

// BaiduStdProtocol implements the baidu_std protocol
type BaiduStdProtocol struct {
	BaseProtocol
	correlationID uint64
}

// NewBaiduStdProtocol creates a new BaiduStdProtocol
func NewBaiduStdProtocol() *BaiduStdProtocol {
	return &BaiduStdProtocol{
		BaseProtocol: BaseProtocol{name: "baidu_std"},
	}
}

// Detect checks if the header matches baidu_std protocol
func (p *BaiduStdProtocol) Detect(header []byte) bool {
	if len(header) < 4 {
		return false
	}
	return string(header[:4]) == BaiduStdMagic
}

// ProcessRequest processes incoming requests
func (p *BaiduStdProtocol) ProcessRequest(conn net.Conn, header []byte, cntl *controller.Controller, handler RequestHandler) error {
	// Read remaining header bytes
	if len(header) < BaiduStdHeaderSize {
		remaining := make([]byte, BaiduStdHeaderSize-len(header))
		if _, err := io.ReadFull(conn, remaining); err != nil {
			return err
		}
		header = append(header, remaining...)
	}

	// Parse header
	bodySize := binary.BigEndian.Uint32(header[4:8])
	metaSize := binary.BigEndian.Uint32(header[8:12])

	// Validate sizes
	if bodySize > 64*1024*1024 { // 64MB max
		return fmt.Errorf("body size too large: %d", bodySize)
	}

	// Read body
	body := make([]byte, bodySize)
	if _, err := io.ReadFull(conn, body); err != nil {
		return err
	}

	// Parse meta
	meta, err := p.parseMeta(body[:metaSize])
	if err != nil {
		return err
	}

	// Set controller fields
	if meta.LogID != 0 {
		cntl.SetLogID(meta.LogID)
	}

	// Parse request data
	requestData := body[metaSize : uint32(len(body))-uint32(len(meta.Attachment))]

	// Call handler (service implementation will deserialize the request)
	var request, response interface{}
	request = requestData

	err = handler(cntl, meta.ServiceName, meta.MethodName, request, &response)

	// Build and send response
	return p.sendResponse(conn, meta.CorrelationID, cntl, response)
}

// SerializeRequest serializes the request
func (p *BaiduStdProtocol) SerializeRequest(cntl *controller.Controller, request interface{}) ([]byte, error) {
	// For protobuf messages, use proto.Marshal
	// For now, accept []byte or implement Marshaler interface
	switch r := request.(type) {
	case []byte:
		return r, nil
	case Marshaler:
		return r.Marshal()
	default:
		return nil, fmt.Errorf("unsupported request type: %T", request)
	}
}

// ParseResponse parses the response
func (p *BaiduStdProtocol) ParseResponse(data []byte, cntl *controller.Controller, response interface{}) error {
	if len(data) < BaiduStdHeaderSize {
		return fmt.Errorf("response too short")
	}

	// Check magic
	if string(data[:4]) != BaiduStdMagic {
		return fmt.Errorf("invalid magic")
	}

	bodySize := binary.BigEndian.Uint32(data[4:8])
	metaSize := binary.BigEndian.Uint32(data[8:12])

	body := data[BaiduStdHeaderSize:]
	if uint32(len(body)) < bodySize {
		return fmt.Errorf("incomplete body")
	}

	// Parse meta
	meta, err := p.parseMeta(body[:metaSize])
	if err != nil {
		return err
	}

	// Check for error
	if meta.ErrorCode != 0 {
		cntl.SetFailed(int(meta.ErrorCode), meta.ErrorText)
		return errno.New(int(meta.ErrorCode), meta.ErrorText)
	}

	// Parse response data
	responseData := body[metaSize : bodySize-uint32(len(meta.Attachment))]

	// Copy attachment
	if len(meta.Attachment) > 0 {
		cntl.ResponseAttachment().Write(meta.Attachment)
	}

	// Deserialize response
	switch r := response.(type) {
	case *[]byte:
		*r = responseData
	case Unmarshaler:
		return r.Unmarshal(responseData)
	default:
		return fmt.Errorf("unsupported response type: %T", response)
	}

	return nil
}

// PackRequest packs the request for sending
func (p *BaiduStdProtocol) PackRequest(cntl *controller.Controller, correlationID uint64, service, method string, request []byte) ([]byte, error) {
	// Build meta
	meta := &BaiduStdMeta{
		CorrelationID: correlationID,
		ServiceName:   service,
		MethodName:    method,
	}

	if cntl.HasLogID() {
		meta.LogID = cntl.LogID()
	}

	// Add attachment
	if cntl.RequestAttachment().Len() > 0 {
		meta.Attachment = cntl.RequestAttachment().Bytes()
	}

	// Serialize meta
	metaBytes, err := p.serializeMeta(meta)
	if err != nil {
		return nil, err
	}

	// Calculate sizes
	metaSize := uint32(len(metaBytes))
	bodySize := metaSize + uint32(len(request)) + uint32(len(meta.Attachment))

	// Build packet
	buf := bytes.NewBuffer(nil)

	// Header
	buf.WriteString(BaiduStdMagic)
	binary.Write(buf, binary.BigEndian, bodySize)
	binary.Write(buf, binary.BigEndian, metaSize)

	// Body
	buf.Write(metaBytes)
	buf.Write(request)
	if len(meta.Attachment) > 0 {
		buf.Write(meta.Attachment)
	}

	return buf.Bytes(), nil
}

// SupportClient returns true
func (p *BaiduStdProtocol) SupportClient() bool {
	return true
}

// SupportServer returns true
func (p *BaiduStdProtocol) SupportServer() bool {
	return true
}

// NextCorrelationID returns the next correlation ID
func (p *BaiduStdProtocol) NextCorrelationID() uint64 {
	return atomic.AddUint64(&p.correlationID, 1)
}

// parseMeta parses the meta from bytes
func (p *BaiduStdProtocol) parseMeta(data []byte) (*BaiduStdMeta, error) {
	// Simple format: use a custom binary format
	// In production, this should use protobuf (RpcMeta)
	meta := &BaiduStdMeta{}

	if len(data) < 8 {
		return nil, fmt.Errorf("meta too short")
	}

	offset := 0

	// Correlation ID (8 bytes)
	meta.CorrelationID = binary.BigEndian.Uint64(data[offset:])
	offset += 8

	// Service name length (2 bytes) + service name
	if offset+2 > len(data) {
		return meta, nil
	}
	serviceLen := int(binary.BigEndian.Uint16(data[offset:]))
	offset += 2
	if offset+serviceLen > len(data) {
		return nil, fmt.Errorf("invalid service name length")
	}
	meta.ServiceName = string(data[offset : offset+serviceLen])
	offset += serviceLen

	// Method name length (2 bytes) + method name
	if offset+2 > len(data) {
		return meta, nil
	}
	methodLen := int(binary.BigEndian.Uint16(data[offset:]))
	offset += 2
	if offset+methodLen > len(data) {
		return nil, fmt.Errorf("invalid method name length")
	}
	meta.MethodName = string(data[offset : offset+methodLen])
	offset += methodLen

	// Log ID (8 bytes)
	if offset+8 <= len(data) {
		meta.LogID = binary.BigEndian.Uint64(data[offset:])
		offset += 8
	}

	// Compress type (4 bytes)
	if offset+4 <= len(data) {
		meta.CompressType = int32(binary.BigEndian.Uint32(data[offset:]))
		offset += 4
	}

	// Error code (4 bytes)
	if offset+4 <= len(data) {
		meta.ErrorCode = int32(binary.BigEndian.Uint32(data[offset:]))
		offset += 4
	}

	// Error text length (2 bytes) + error text
	if offset+2 <= len(data) {
		errorTextLen := int(binary.BigEndian.Uint16(data[offset:]))
		offset += 2
		if offset+errorTextLen <= len(data) {
			meta.ErrorText = string(data[offset : offset+errorTextLen])
			offset += errorTextLen
		}
	}

	// Attachment length (4 bytes) + attachment
	if offset+4 <= len(data) {
		attachLen := int(binary.BigEndian.Uint32(data[offset:]))
		offset += 4
		if offset+attachLen <= len(data) {
			meta.Attachment = data[offset : offset+attachLen]
		}
	}

	return meta, nil
}

// serializeMeta serializes the meta to bytes
func (p *BaiduStdProtocol) serializeMeta(meta *BaiduStdMeta) ([]byte, error) {
	buf := bytes.NewBuffer(nil)

	// Correlation ID (8 bytes)
	binary.Write(buf, binary.BigEndian, meta.CorrelationID)

	// Service name
	binary.Write(buf, binary.BigEndian, uint16(len(meta.ServiceName)))
	buf.WriteString(meta.ServiceName)

	// Method name
	binary.Write(buf, binary.BigEndian, uint16(len(meta.MethodName)))
	buf.WriteString(meta.MethodName)

	// Log ID (8 bytes)
	binary.Write(buf, binary.BigEndian, meta.LogID)

	// Compress type (4 bytes)
	binary.Write(buf, binary.BigEndian, meta.CompressType)

	// Error code (4 bytes)
	binary.Write(buf, binary.BigEndian, meta.ErrorCode)

	// Error text
	binary.Write(buf, binary.BigEndian, uint16(len(meta.ErrorText)))
	buf.WriteString(meta.ErrorText)

	// Attachment length (4 bytes) - attachment is appended separately
	binary.Write(buf, binary.BigEndian, uint32(len(meta.Attachment)))

	return buf.Bytes(), nil
}

// sendResponse sends a response back to the client
func (p *BaiduStdProtocol) sendResponse(conn net.Conn, correlationID uint64, cntl *controller.Controller, response interface{}) error {
	meta := &BaiduStdMeta{
		CorrelationID: correlationID,
	}

	if cntl.Failed() {
		meta.ErrorCode = int32(cntl.ErrorCode())
		meta.ErrorText = cntl.ErrorText()
	}

	// Add attachment
	if cntl.ResponseAttachment().Len() > 0 {
		meta.Attachment = cntl.ResponseAttachment().Bytes()
	}

	// Serialize response
	var responseBytes []byte
	if response != nil && !cntl.Failed() {
		switch r := response.(type) {
		case *[]byte:
			responseBytes = *r
		case Marshaler:
			var err error
			responseBytes, err = r.Marshal()
			if err != nil {
				return err
			}
		}
	}

	// Serialize meta
	metaBytes, err := p.serializeMeta(meta)
	if err != nil {
		return err
	}

	// Calculate sizes
	metaSize := uint32(len(metaBytes))
	bodySize := metaSize + uint32(len(responseBytes)) + uint32(len(meta.Attachment))

	// Build and send packet
	buf := bytes.NewBuffer(nil)

	// Header
	buf.WriteString(BaiduStdMagic)
	binary.Write(buf, binary.BigEndian, bodySize)
	binary.Write(buf, binary.BigEndian, metaSize)

	// Body
	buf.Write(metaBytes)
	buf.Write(responseBytes)
	if len(meta.Attachment) > 0 {
		buf.Write(meta.Attachment)
	}

	_, err = conn.Write(buf.Bytes())
	return err
}

// Marshaler interface for serialization
type Marshaler interface {
	Marshal() ([]byte, error)
}

// Unmarshaler interface for deserialization
type Unmarshaler interface {
	Unmarshal([]byte) error
}
