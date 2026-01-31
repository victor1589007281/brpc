// Package protocol provides protocol implementations.
// This file implements the ESP protocol.
package protocol

import (
	"encoding/binary"
	"fmt"
	"io"
)

// ESPAddress represents an ESP address (8 bytes).
type ESPAddress struct {
	Stub uint16
	Port uint16
	IP   uint32
}

// ToUint64 converts the address to uint64.
func (a *ESPAddress) ToUint64() uint64 {
	return uint64(a.Stub) | uint64(a.Port)<<16 | uint64(a.IP)<<32
}

// FromUint64 sets the address from uint64.
func (a *ESPAddress) FromUint64(v uint64) {
	a.Stub = uint16(v)
	a.Port = uint16(v >> 16)
	a.IP = uint32(v >> 32)
}

// Encode encodes the address to bytes.
func (a *ESPAddress) Encode() []byte {
	buf := make([]byte, 8)
	binary.LittleEndian.PutUint16(buf[0:2], a.Stub)
	binary.LittleEndian.PutUint16(buf[2:4], a.Port)
	binary.LittleEndian.PutUint32(buf[4:8], a.IP)
	return buf
}

// Decode decodes the address from bytes.
func (a *ESPAddress) Decode(buf []byte) error {
	if len(buf) < 8 {
		return fmt.Errorf("buffer too small for ESPAddress: %d < 8", len(buf))
	}
	a.Stub = binary.LittleEndian.Uint16(buf[0:2])
	a.Port = binary.LittleEndian.Uint16(buf[2:4])
	a.IP = binary.LittleEndian.Uint32(buf[4:8])
	return nil
}

// IPString returns the IP as a dotted string.
func (a *ESPAddress) IPString() string {
	return fmt.Sprintf("%d.%d.%d.%d",
		a.IP&0xFF,
		(a.IP>>8)&0xFF,
		(a.IP>>16)&0xFF,
		(a.IP>>24)&0xFF)
}

// String returns a string representation.
func (a *ESPAddress) String() string {
	return fmt.Sprintf("%s:%d (stub=%d)", a.IPString(), a.Port, a.Stub)
}

// ESPHeader represents the ESP protocol header (36 bytes).
type ESPHeader struct {
	From    ESPAddress // 8 bytes
	To      ESPAddress // 8 bytes
	Msg     uint32     // 4 bytes - message type
	MsgID   uint64     // 8 bytes - message id
	BodyLen int32      // 4 bytes - body length (can be negative?)
}

// ESPHeaderSize is the size of ESPHeader in bytes.
const ESPHeaderSize = 32

// NewESPHeader creates a new ESP header.
func NewESPHeader() *ESPHeader {
	return &ESPHeader{}
}

// Encode encodes the header to bytes.
func (h *ESPHeader) Encode() []byte {
	buf := make([]byte, ESPHeaderSize)
	copy(buf[0:8], h.From.Encode())
	copy(buf[8:16], h.To.Encode())
	binary.LittleEndian.PutUint32(buf[16:20], h.Msg)
	binary.LittleEndian.PutUint64(buf[20:28], h.MsgID)
	binary.LittleEndian.PutUint32(buf[28:32], uint32(h.BodyLen))
	return buf
}

// Decode decodes the header from bytes.
func (h *ESPHeader) Decode(buf []byte) error {
	if len(buf) < ESPHeaderSize {
		return fmt.Errorf("buffer too small for ESPHeader: %d < %d", len(buf), ESPHeaderSize)
	}

	if err := h.From.Decode(buf[0:8]); err != nil {
		return err
	}
	if err := h.To.Decode(buf[8:16]); err != nil {
		return err
	}
	h.Msg = binary.LittleEndian.Uint32(buf[16:20])
	h.MsgID = binary.LittleEndian.Uint64(buf[20:28])
	h.BodyLen = int32(binary.LittleEndian.Uint32(buf[28:32]))

	return nil
}

// WriteTo writes the header to a writer.
func (h *ESPHeader) WriteTo(w io.Writer) (int64, error) {
	buf := h.Encode()
	n, err := w.Write(buf)
	return int64(n), err
}

// ReadFrom reads the header from a reader.
func (h *ESPHeader) ReadFrom(r io.Reader) (int64, error) {
	buf := make([]byte, ESPHeaderSize)
	n, err := io.ReadFull(r, buf)
	if err != nil {
		return int64(n), err
	}
	return int64(n), h.Decode(buf)
}

// ESPMessage represents a complete ESP message.
type ESPMessage struct {
	Header ESPHeader
	Body   []byte
}

// NewESPMessage creates a new ESP message.
func NewESPMessage() *ESPMessage {
	return &ESPMessage{}
}

// SetBody sets the message body.
func (m *ESPMessage) SetBody(body []byte) {
	m.Body = body
	m.Header.BodyLen = int32(len(body))
}

// Encode encodes the complete message.
func (m *ESPMessage) Encode() []byte {
	m.Header.BodyLen = int32(len(m.Body))
	header := m.Header.Encode()
	result := make([]byte, len(header)+len(m.Body))
	copy(result, header)
	copy(result[len(header):], m.Body)
	return result
}

// Decode decodes a complete message from bytes.
func (m *ESPMessage) Decode(buf []byte) error {
	if err := m.Header.Decode(buf); err != nil {
		return err
	}

	bodyStart := ESPHeaderSize
	if m.Header.BodyLen < 0 {
		return fmt.Errorf("invalid body length: %d", m.Header.BodyLen)
	}
	bodyEnd := bodyStart + int(m.Header.BodyLen)
	if len(buf) < bodyEnd {
		return fmt.Errorf("buffer too small for body: %d < %d", len(buf), bodyEnd)
	}

	m.Body = make([]byte, m.Header.BodyLen)
	copy(m.Body, buf[bodyStart:bodyEnd])
	return nil
}

// WriteTo writes the message to a writer.
func (m *ESPMessage) WriteTo(w io.Writer) (int64, error) {
	buf := m.Encode()
	n, err := w.Write(buf)
	return int64(n), err
}

// ReadFrom reads the message from a reader.
func (m *ESPMessage) ReadFrom(r io.Reader) (int64, error) {
	total := int64(0)

	n, err := m.Header.ReadFrom(r)
	total += n
	if err != nil {
		return total, err
	}

	if m.Header.BodyLen < 0 {
		return total, fmt.Errorf("invalid body length: %d", m.Header.BodyLen)
	}

	m.Body = make([]byte, m.Header.BodyLen)
	n2, err := io.ReadFull(r, m.Body)
	total += int64(n2)
	if err != nil {
		return total, err
	}

	return total, nil
}

// ESPProtocol implements the Protocol interface for ESP.
type ESPProtocol struct{}

// Name returns the protocol name.
func (p *ESPProtocol) Name() string {
	return "esp"
}

// Parse parses ESP protocol data.
func (p *ESPProtocol) Parse(data []byte) (*ParseResult, error) {
	if len(data) < ESPHeaderSize {
		return &ParseResult{NeedMore: ESPHeaderSize - len(data)}, nil
	}

	header := &ESPHeader{}
	if err := header.Decode(data); err != nil {
		return nil, err
	}

	if header.BodyLen < 0 {
		return nil, fmt.Errorf("invalid body length: %d", header.BodyLen)
	}

	totalLen := ESPHeaderSize + int(header.BodyLen)
	if len(data) < totalLen {
		return &ParseResult{NeedMore: totalLen - len(data)}, nil
	}

	msg := NewESPMessage()
	if err := msg.Decode(data[:totalLen]); err != nil {
		return nil, err
	}

	return &ParseResult{
		Message:  msg,
		Consumed: totalLen,
	}, nil
}

// Serialize serializes an ESP message.
func (p *ESPProtocol) Serialize(msg interface{}) ([]byte, error) {
	switch m := msg.(type) {
	case *ESPMessage:
		return m.Encode(), nil
	case []byte:
		espMsg := NewESPMessage()
		espMsg.SetBody(m)
		return espMsg.Encode(), nil
	default:
		return nil, fmt.Errorf("unsupported message type: %T", msg)
	}
}

func init() {
	// Register ESP protocol
	RegisterProtocol("esp", &ESPProtocol{})
}
