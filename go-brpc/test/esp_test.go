package test

import (
	"bytes"
	"go-brpc/brpc/protocol"
	"testing"
)

func TestESPAddress(t *testing.T) {
	addr := &protocol.ESPAddress{
		Stub: 1,
		Port: 8080,
		IP:   0x7F000001, // 127.0.0.1 in network byte order
	}

	// Test uint64 conversion
	u64 := addr.ToUint64()
	decoded := &protocol.ESPAddress{}
	decoded.FromUint64(u64)

	if decoded.Stub != addr.Stub {
		t.Errorf("Stub mismatch: %d vs %d", decoded.Stub, addr.Stub)
	}
	if decoded.Port != addr.Port {
		t.Errorf("Port mismatch: %d vs %d", decoded.Port, addr.Port)
	}
	if decoded.IP != addr.IP {
		t.Errorf("IP mismatch: %d vs %d", decoded.IP, addr.IP)
	}

	// Test encode/decode
	encoded := addr.Encode()
	if len(encoded) != 8 {
		t.Errorf("Expected 8 bytes, got %d", len(encoded))
	}

	decoded2 := &protocol.ESPAddress{}
	if err := decoded2.Decode(encoded); err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded2.Port != 8080 {
		t.Errorf("Port mismatch after decode: %d", decoded2.Port)
	}
}

func TestESPAddressString(t *testing.T) {
	addr := &protocol.ESPAddress{
		Stub: 0,
		Port: 80,
		IP:   0x0100007F, // 127.0.0.1 in little-endian
	}

	ipStr := addr.IPString()
	expected := "127.0.0.1"
	if ipStr != expected {
		t.Errorf("Expected IP string '%s', got '%s'", expected, ipStr)
	}
}

func TestESPHeader(t *testing.T) {
	header := protocol.NewESPHeader()

	header.From = protocol.ESPAddress{Stub: 1, Port: 8080, IP: 0x0100007F}
	header.To = protocol.ESPAddress{Stub: 2, Port: 9090, IP: 0x0200007F}
	header.Msg = 123
	header.MsgID = 456789
	header.BodyLen = 100

	// Encode
	encoded := header.Encode()
	if len(encoded) != protocol.ESPHeaderSize {
		t.Errorf("Expected %d bytes, got %d", protocol.ESPHeaderSize, len(encoded))
	}

	// Decode
	decoded := &protocol.ESPHeader{}
	if err := decoded.Decode(encoded); err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.From.Port != 8080 {
		t.Errorf("From.Port mismatch: %d", decoded.From.Port)
	}
	if decoded.To.Port != 9090 {
		t.Errorf("To.Port mismatch: %d", decoded.To.Port)
	}
	if decoded.Msg != 123 {
		t.Errorf("Msg mismatch: %d", decoded.Msg)
	}
	if decoded.MsgID != 456789 {
		t.Errorf("MsgID mismatch: %d", decoded.MsgID)
	}
	if decoded.BodyLen != 100 {
		t.Errorf("BodyLen mismatch: %d", decoded.BodyLen)
	}
}

func TestESPMessage(t *testing.T) {
	msg := protocol.NewESPMessage()
	msg.Header.Msg = 42
	msg.Header.MsgID = 12345

	body := []byte("ESP message body")
	msg.SetBody(body)

	if msg.Header.BodyLen != int32(len(body)) {
		t.Errorf("BodyLen should be %d, got %d", len(body), msg.Header.BodyLen)
	}

	// Encode
	encoded := msg.Encode()
	expectedLen := protocol.ESPHeaderSize + len(body)
	if len(encoded) != expectedLen {
		t.Errorf("Expected %d bytes, got %d", expectedLen, len(encoded))
	}

	// Decode
	decoded := &protocol.ESPMessage{}
	if err := decoded.Decode(encoded); err != nil {
		t.Fatalf("Decode failed: %v", err)
	}

	if decoded.Header.Msg != 42 {
		t.Errorf("Msg mismatch: %d", decoded.Header.Msg)
	}
	if !bytes.Equal(decoded.Body, body) {
		t.Error("Body mismatch")
	}
}

func TestESPMessageIO(t *testing.T) {
	msg := protocol.NewESPMessage()
	msg.Header.MsgID = 99999
	msg.SetBody([]byte("IO test body"))

	// Write
	var buf bytes.Buffer
	n, err := msg.WriteTo(&buf)
	if err != nil {
		t.Fatalf("WriteTo failed: %v", err)
	}

	expectedLen := int64(protocol.ESPHeaderSize + len(msg.Body))
	if n != expectedLen {
		t.Errorf("Expected to write %d bytes, wrote %d", expectedLen, n)
	}

	// Read
	decoded := &protocol.ESPMessage{}
	n, err = decoded.ReadFrom(&buf)
	if err != nil {
		t.Fatalf("ReadFrom failed: %v", err)
	}
	if n != expectedLen {
		t.Errorf("Expected to read %d bytes, read %d", expectedLen, n)
	}

	if decoded.Header.MsgID != 99999 {
		t.Errorf("MsgID mismatch: %d", decoded.Header.MsgID)
	}
}

func TestESPProtocolParse(t *testing.T) {
	proto := &protocol.ESPProtocol{}

	if proto.Name() != "esp" {
		t.Errorf("Expected name 'esp', got '%s'", proto.Name())
	}

	msg := protocol.NewESPMessage()
	msg.Header.Msg = 1
	msg.SetBody([]byte("parse test"))
	encoded := msg.Encode()

	// Parse complete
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

	// Parse partial
	result, err = proto.Parse(encoded[:10])
	if err != nil {
		t.Fatalf("Parse partial should not error: %v", err)
	}
	if result.NeedMore == 0 {
		t.Error("Should need more data")
	}
}

func TestESPProtocolSerialize(t *testing.T) {
	proto := &protocol.ESPProtocol{}

	msg := protocol.NewESPMessage()
	msg.Header.Msg = 77
	msg.SetBody([]byte("serialize"))

	serialized, err := proto.Serialize(msg)
	if err != nil {
		t.Fatalf("Serialize failed: %v", err)
	}

	// Parse back
	result, err := proto.Parse(serialized)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	parsed := result.Message.(*protocol.ESPMessage)
	if parsed.Header.Msg != 77 {
		t.Errorf("Msg mismatch: %d", parsed.Header.Msg)
	}
}
