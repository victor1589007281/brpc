// Package protocol provides protocol implementations.
// This file implements the Nshead protocol (Baidu internal protocol).
package protocol

import (
	"encoding/binary"
	"fmt"
	"io"
)

// NsheadMagicNum is the magic number for Nshead protocol.
const NsheadMagicNum = 0xfb709394

// NsheadHeader represents the Nshead protocol header.
// This is a fixed 36-byte header used in Baidu internal protocols.
type NsheadHeader struct {
	ID        uint16   // request id
	Version   uint16   // protocol version
	LogID     uint32   // log id for tracing
	Provider  [16]byte // service provider name
	MagicNum  uint32   // magic number (0xfb709394)
	Reserved  uint32   // reserved field
	BodyLen   uint32   // body length
}

// NsheadHeaderSize is the size of NsheadHeader in bytes.
const NsheadHeaderSize = 36

// NewNsheadHeader creates a new Nshead header.
func NewNsheadHeader() *NsheadHeader {
	return &NsheadHeader{
		MagicNum: NsheadMagicNum,
	}
}

// SetProvider sets the provider name.
func (h *NsheadHeader) SetProvider(provider string) {
	copy(h.Provider[:], provider)
}

// GetProvider returns the provider name.
func (h *NsheadHeader) GetProvider() string {
	// Find null terminator
	for i, b := range h.Provider {
		if b == 0 {
			return string(h.Provider[:i])
		}
	}
	return string(h.Provider[:])
}

// IsValid checks if the header is valid.
func (h *NsheadHeader) IsValid() bool {
	return h.MagicNum == NsheadMagicNum
}

// Encode encodes the header to bytes.
func (h *NsheadHeader) Encode() []byte {
	buf := make([]byte, NsheadHeaderSize)
	binary.LittleEndian.PutUint16(buf[0:2], h.ID)
	binary.LittleEndian.PutUint16(buf[2:4], h.Version)
	binary.LittleEndian.PutUint32(buf[4:8], h.LogID)
	copy(buf[8:24], h.Provider[:])
	binary.LittleEndian.PutUint32(buf[24:28], h.MagicNum)
	binary.LittleEndian.PutUint32(buf[28:32], h.Reserved)
	binary.LittleEndian.PutUint32(buf[32:36], h.BodyLen)
	return buf
}

// Decode decodes the header from bytes.
func (h *NsheadHeader) Decode(buf []byte) error {
	if len(buf) < NsheadHeaderSize {
		return fmt.Errorf("buffer too small: %d < %d", len(buf), NsheadHeaderSize)
	}

	h.ID = binary.LittleEndian.Uint16(buf[0:2])
	h.Version = binary.LittleEndian.Uint16(buf[2:4])
	h.LogID = binary.LittleEndian.Uint32(buf[4:8])
	copy(h.Provider[:], buf[8:24])
	h.MagicNum = binary.LittleEndian.Uint32(buf[24:28])
	h.Reserved = binary.LittleEndian.Uint32(buf[28:32])
	h.BodyLen = binary.LittleEndian.Uint32(buf[32:36])

	if !h.IsValid() {
		return fmt.Errorf("invalid magic number: %x", h.MagicNum)
	}

	return nil
}

// WriteTo writes the header to a writer.
func (h *NsheadHeader) WriteTo(w io.Writer) (int64, error) {
	buf := h.Encode()
	n, err := w.Write(buf)
	return int64(n), err
}

// ReadFrom reads the header from a reader.
func (h *NsheadHeader) ReadFrom(r io.Reader) (int64, error) {
	buf := make([]byte, NsheadHeaderSize)
	n, err := io.ReadFull(r, buf)
	if err != nil {
		return int64(n), err
	}
	return int64(n), h.Decode(buf)
}

// NsheadMessage represents a complete Nshead message.
type NsheadMessage struct {
	Header NsheadHeader
	Body   []byte
}

// NewNsheadMessage creates a new Nshead message.
func NewNsheadMessage() *NsheadMessage {
	return &NsheadMessage{
		Header: NsheadHeader{
			MagicNum: NsheadMagicNum,
		},
	}
}

// SetBody sets the message body.
func (m *NsheadMessage) SetBody(body []byte) {
	m.Body = body
	m.Header.BodyLen = uint32(len(body))
}

// Encode encodes the complete message.
func (m *NsheadMessage) Encode() []byte {
	m.Header.BodyLen = uint32(len(m.Body))
	header := m.Header.Encode()
	result := make([]byte, len(header)+len(m.Body))
	copy(result, header)
	copy(result[len(header):], m.Body)
	return result
}

// Decode decodes a complete message from bytes.
func (m *NsheadMessage) Decode(buf []byte) error {
	if err := m.Header.Decode(buf); err != nil {
		return err
	}

	bodyStart := NsheadHeaderSize
	bodyEnd := bodyStart + int(m.Header.BodyLen)
	if len(buf) < bodyEnd {
		return fmt.Errorf("buffer too small for body: %d < %d", len(buf), bodyEnd)
	}

	m.Body = make([]byte, m.Header.BodyLen)
	copy(m.Body, buf[bodyStart:bodyEnd])
	return nil
}

// WriteTo writes the message to a writer.
func (m *NsheadMessage) WriteTo(w io.Writer) (int64, error) {
	buf := m.Encode()
	n, err := w.Write(buf)
	return int64(n), err
}

// ReadFrom reads the message from a reader.
func (m *NsheadMessage) ReadFrom(r io.Reader) (int64, error) {
	total := int64(0)

	n, err := m.Header.ReadFrom(r)
	total += n
	if err != nil {
		return total, err
	}

	m.Body = make([]byte, m.Header.BodyLen)
	n2, err := io.ReadFull(r, m.Body)
	total += int64(n2)
	if err != nil {
		return total, err
	}

	return total, nil
}

// NsheadProtocol implements the Protocol interface for Nshead.
type NsheadProtocol struct{}

// Name returns the protocol name.
func (p *NsheadProtocol) Name() string {
	return "nshead"
}

// Parse parses Nshead protocol data.
func (p *NsheadProtocol) Parse(data []byte) (*ParseResult, error) {
	if len(data) < NsheadHeaderSize {
		return &ParseResult{NeedMore: NsheadHeaderSize - len(data)}, nil
	}

	// Check magic number first
	magic := binary.LittleEndian.Uint32(data[24:28])
	if magic != NsheadMagicNum {
		return nil, ErrProtocolMismatch
	}

	bodyLen := binary.LittleEndian.Uint32(data[32:36])
	totalLen := NsheadHeaderSize + int(bodyLen)

	if len(data) < totalLen {
		return &ParseResult{NeedMore: totalLen - len(data)}, nil
	}

	msg := NewNsheadMessage()
	if err := msg.Decode(data[:totalLen]); err != nil {
		return nil, err
	}

	return &ParseResult{
		Message:  msg,
		Consumed: totalLen,
	}, nil
}

// Serialize serializes an Nshead message.
func (p *NsheadProtocol) Serialize(msg interface{}) ([]byte, error) {
	switch m := msg.(type) {
	case *NsheadMessage:
		return m.Encode(), nil
	case []byte:
		nsMsg := NewNsheadMessage()
		nsMsg.SetBody(m)
		return nsMsg.Encode(), nil
	default:
		return nil, fmt.Errorf("unsupported message type: %T", msg)
	}
}

// ParseResult contains the result of parsing.
type ParseResult struct {
	Message  interface{}
	Consumed int
	NeedMore int
}

// Error for protocol mismatch.
var ErrProtocolMismatch = fmt.Errorf("protocol mismatch")

func init() {
	// Register nshead protocol
	RegisterProtocol("nshead", &NsheadProtocol{})
}
