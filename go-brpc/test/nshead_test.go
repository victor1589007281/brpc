package test

import (
	"bytes"
	"go-brpc/brpc/protocol"
	"testing"
)

func TestNsheadHeader(t *testing.T) {
	header := protocol.NewNsheadHeader()

	header.ID = 123
	header.Version = 1
	header.LogID = 456789
	header.SetProvider("test_service")
	header.BodyLen = 100

	if !header.IsValid() {
		t.Error("Header should be valid")
	}

	provider := header.GetProvider()
	if provider != "test_service" {
		t.Errorf("Expected provider 'test_service', got '%s'", provider)
	}

	// Encode and decode
	encoded := header.Encode()
	if len(encoded) != protocol.NsheadHeaderSize {
		t.Errorf("Expected encoded length %d, got %d", protocol.NsheadHeaderSize, len(encoded))
	}

	decoded := &protocol.NsheadHeader{}
	if err := decoded.Decode(encoded); err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.ID != header.ID {
		t.Errorf("ID mismatch: %d vs %d", decoded.ID, header.ID)
	}
	if decoded.LogID != header.LogID {
		t.Errorf("LogID mismatch: %d vs %d", decoded.LogID, header.LogID)
	}
	if decoded.BodyLen != header.BodyLen {
		t.Errorf("BodyLen mismatch: %d vs %d", decoded.BodyLen, header.BodyLen)
	}
	if decoded.GetProvider() != "test_service" {
		t.Errorf("Provider mismatch: '%s' vs '%s'", decoded.GetProvider(), "test_service")
	}
}

func TestNsheadHeaderInvalidMagic(t *testing.T) {
	buf := make([]byte, protocol.NsheadHeaderSize)
	// Don't set magic number

	header := &protocol.NsheadHeader{}
	err := header.Decode(buf)
	if err == nil {
		t.Error("Should fail with invalid magic number")
	}
}

func TestNsheadMessage(t *testing.T) {
	msg := protocol.NewNsheadMessage()
	msg.Header.ID = 1
	msg.Header.LogID = 12345
	msg.Header.SetProvider("svc")

	body := []byte("hello world")
	msg.SetBody(body)

	if msg.Header.BodyLen != uint32(len(body)) {
		t.Errorf("BodyLen should be %d, got %d", len(body), msg.Header.BodyLen)
	}

	// Encode
	encoded := msg.Encode()
	expectedLen := protocol.NsheadHeaderSize + len(body)
	if len(encoded) != expectedLen {
		t.Errorf("Expected encoded length %d, got %d", expectedLen, len(encoded))
	}

	// Decode
	decoded := &protocol.NsheadMessage{}
	if err := decoded.Decode(encoded); err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if !bytes.Equal(decoded.Body, body) {
		t.Errorf("Body mismatch: %v vs %v", decoded.Body, body)
	}
}

func TestNsheadMessageIO(t *testing.T) {
	msg := protocol.NewNsheadMessage()
	msg.Header.ID = 42
	msg.SetBody([]byte("test message body"))

	// Write to buffer
	var buf bytes.Buffer
	n, err := msg.WriteTo(&buf)
	if err != nil {
		t.Fatalf("WriteTo failed: %v", err)
	}
	expectedLen := int64(protocol.NsheadHeaderSize + len(msg.Body))
	if n != expectedLen {
		t.Errorf("Expected to write %d bytes, wrote %d", expectedLen, n)
	}

	// Read from buffer
	decoded := &protocol.NsheadMessage{}
	n, err = decoded.ReadFrom(&buf)
	if err != nil {
		t.Fatalf("ReadFrom failed: %v", err)
	}
	if n != expectedLen {
		t.Errorf("Expected to read %d bytes, read %d", expectedLen, n)
	}

	if decoded.Header.ID != msg.Header.ID {
		t.Errorf("ID mismatch after IO: %d vs %d", decoded.Header.ID, msg.Header.ID)
	}
	if !bytes.Equal(decoded.Body, msg.Body) {
		t.Error("Body mismatch after IO")
	}
}

func TestNsheadProtocolParse(t *testing.T) {
	proto := &protocol.NsheadProtocol{}

	if proto.Name() != "nshead" {
		t.Errorf("Expected name 'nshead', got '%s'", proto.Name())
	}

	msg := protocol.NewNsheadMessage()
	msg.Header.ID = 1
	msg.SetBody([]byte("parse test"))
	encoded := msg.Encode()

	// Parse complete message
	result, err := proto.Parse(encoded)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if result.NeedMore != 0 {
		t.Error("Should not need more data")
	}
	if result.Consumed != len(encoded) {
		t.Errorf("Expected consumed %d, got %d", len(encoded), result.Consumed)
	}

	// Parse partial header
	result, err = proto.Parse(encoded[:10])
	if err != nil {
		t.Fatalf("Parse partial should not error: %v", err)
	}
	if result.NeedMore == 0 {
		t.Error("Should need more data for partial header")
	}

	// Parse partial body
	result, err = proto.Parse(encoded[:protocol.NsheadHeaderSize+2])
	if err != nil {
		t.Fatalf("Parse partial body should not error: %v", err)
	}
	if result.NeedMore == 0 {
		t.Error("Should need more data for partial body")
	}
}

func TestNsheadProtocolSerialize(t *testing.T) {
	proto := &protocol.NsheadProtocol{}

	msg := protocol.NewNsheadMessage()
	msg.Header.ID = 99
	msg.SetBody([]byte("serialize test"))

	serialized, err := proto.Serialize(msg)
	if err != nil {
		t.Fatalf("Serialize failed: %v", err)
	}

	// Parse back
	result, err := proto.Parse(serialized)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	parsed := result.Message.(*protocol.NsheadMessage)
	if parsed.Header.ID != 99 {
		t.Errorf("ID mismatch: %d vs 99", parsed.Header.ID)
	}

	// Serialize raw bytes
	rawBytes := []byte("raw data")
	serialized, err = proto.Serialize(rawBytes)
	if err != nil {
		t.Fatalf("Serialize bytes failed: %v", err)
	}
	if len(serialized) != protocol.NsheadHeaderSize+len(rawBytes) {
		t.Errorf("Unexpected serialized length: %d", len(serialized))
	}
}
