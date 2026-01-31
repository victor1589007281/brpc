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
	"errors"
	"io"
	"net"
	"sync"
	"time"
)

// RTMP constants
const (
	RTMPVersion          = 3
	RTMPDefaultChunkSize = 128
	RTMPMaxChunkSize     = 65536
	RTMPHandshakeSize    = 1536
)

// RTMP Message Types
const (
	RTMPMsgSetChunkSize     = 1
	RTMPMsgAbort            = 2
	RTMPMsgAck              = 3
	RTMPMsgUserControl      = 4
	RTMPMsgWindowAckSize    = 5
	RTMPMsgSetPeerBandwidth = 6
	RTMPMsgAudio            = 8
	RTMPMsgVideo            = 9
	RTMPMsgDataAMF3         = 15
	RTMPMsgSharedObjectAMF3 = 16
	RTMPMsgCommandAMF3      = 17
	RTMPMsgDataAMF0         = 18
	RTMPMsgSharedObjectAMF0 = 19
	RTMPMsgCommandAMF0      = 20
	RTMPMsgAggregate        = 22
)

// RTMP Audio Codecs
type RTMPAudioCodec uint16

const (
	RTMPAudioNone    RTMPAudioCodec = 0x0001
	RTMPAudioADPCM   RTMPAudioCodec = 0x0002
	RTMPAudioMP3     RTMPAudioCodec = 0x0004
	RTMPAudioNELLY8  RTMPAudioCodec = 0x0020
	RTMPAudioNELLY   RTMPAudioCodec = 0x0040
	RTMPAudioG711A   RTMPAudioCodec = 0x0080
	RTMPAudioG711U   RTMPAudioCodec = 0x0100
	RTMPAudioNELLY16 RTMPAudioCodec = 0x0200
	RTMPAudioAAC     RTMPAudioCodec = 0x0400
	RTMPAudioSPEEX   RTMPAudioCodec = 0x0800
	RTMPAudioAll     RTMPAudioCodec = 0x0FFF
)

// RTMP Video Codecs
type RTMPVideoCodec uint16

const (
	RTMPVideoUnused   RTMPVideoCodec = 0x0001
	RTMPVideoJPEG     RTMPVideoCodec = 0x0002
	RTMPVideoSorenson RTMPVideoCodec = 0x0004
	RTMPVideoHomebrew RTMPVideoCodec = 0x0008
	RTMPVideoVP6      RTMPVideoCodec = 0x0010
	RTMPVideoVP6Alpha RTMPVideoCodec = 0x0020
	RTMPVideoScreen2  RTMPVideoCodec = 0x0040
	RTMPVideoH264     RTMPVideoCodec = 0x0080
	RTMPVideoAll      RTMPVideoCodec = 0x00FF
)

// RTMPChunkHeader represents an RTMP chunk header
type RTMPChunkHeader struct {
	Format        byte
	ChunkStreamID uint32
	Timestamp     uint32
	MessageLength uint32
	MessageTypeID byte
	MessageStreamID uint32
	ExtendedTimestamp uint32
}

// RTMPMessage represents an RTMP message
type RTMPMessage struct {
	Header  RTMPChunkHeader
	Payload []byte
}

// RTMPConnectRequest represents an RTMP connect request
type RTMPConnectRequest struct {
	App           string
	FlashVer      string
	SwfURL        string
	TcURL         string
	Fpad          bool
	AudioCodecs   RTMPAudioCodec
	VideoCodecs   RTMPVideoCodec
	VideoFunction uint16
	PageURL       string
	ObjectEncoding float64
}

// RTMPConnection represents an RTMP connection
type RTMPConnection struct {
	mu             sync.Mutex
	conn           net.Conn
	chunkSize      uint32
	windowAckSize  uint32
	bandwidth      uint32
	bandwidthLimit byte
	connected      bool
	
	// Stream states
	chunkStreams   map[uint32]*chunkStreamState
	messageStreams map[uint32]*messageStreamState
	
	// Handlers
	onConnect      func(*RTMPConnectRequest) error
	onPublish      func(string, string) error
	onPlay         func(string) error
	onMessage      func(*RTMPMessage) error
}

type chunkStreamState struct {
	lastHeader RTMPChunkHeader
}

type messageStreamState struct {
	timestamp uint32
}

// NewRTMPConnection creates a new RTMP connection
func NewRTMPConnection(conn net.Conn) *RTMPConnection {
	return &RTMPConnection{
		conn:           conn,
		chunkSize:      RTMPDefaultChunkSize,
		windowAckSize:  2500000,
		chunkStreams:   make(map[uint32]*chunkStreamState),
		messageStreams: make(map[uint32]*messageStreamState),
	}
}

// Handshake performs RTMP handshake
func (c *RTMPConnection) Handshake(isServer bool) error {
	if isServer {
		return c.serverHandshake()
	}
	return c.clientHandshake()
}

func (c *RTMPConnection) clientHandshake() error {
	// C0: Version
	c0 := []byte{RTMPVersion}
	if _, err := c.conn.Write(c0); err != nil {
		return err
	}
	
	// C1: Random bytes with timestamp
	c1 := make([]byte, RTMPHandshakeSize)
	now := uint32(time.Now().UnixMilli())
	binary.BigEndian.PutUint32(c1[:4], now)
	// C1[4:8] should be zeros (version)
	// Fill rest with random data (simplified: zeros)
	if _, err := c.conn.Write(c1); err != nil {
		return err
	}
	
	// Read S0
	s0 := make([]byte, 1)
	if _, err := io.ReadFull(c.conn, s0); err != nil {
		return err
	}
	if s0[0] != RTMPVersion {
		return errors.New("unsupported RTMP version")
	}
	
	// Read S1
	s1 := make([]byte, RTMPHandshakeSize)
	if _, err := io.ReadFull(c.conn, s1); err != nil {
		return err
	}
	
	// Read S2
	s2 := make([]byte, RTMPHandshakeSize)
	if _, err := io.ReadFull(c.conn, s2); err != nil {
		return err
	}
	
	// C2: Echo S1
	if _, err := c.conn.Write(s1); err != nil {
		return err
	}
	
	return nil
}

func (c *RTMPConnection) serverHandshake() error {
	// Read C0
	c0 := make([]byte, 1)
	if _, err := io.ReadFull(c.conn, c0); err != nil {
		return err
	}
	if c0[0] != RTMPVersion {
		return errors.New("unsupported RTMP version")
	}
	
	// Read C1
	c1 := make([]byte, RTMPHandshakeSize)
	if _, err := io.ReadFull(c.conn, c1); err != nil {
		return err
	}
	
	// S0
	s0 := []byte{RTMPVersion}
	if _, err := c.conn.Write(s0); err != nil {
		return err
	}
	
	// S1
	s1 := make([]byte, RTMPHandshakeSize)
	now := uint32(time.Now().UnixMilli())
	binary.BigEndian.PutUint32(s1[:4], now)
	if _, err := c.conn.Write(s1); err != nil {
		return err
	}
	
	// S2: Echo C1 with modified timestamp
	s2 := make([]byte, RTMPHandshakeSize)
	copy(s2, c1)
	binary.BigEndian.PutUint32(s2[4:8], now)
	if _, err := c.conn.Write(s2); err != nil {
		return err
	}
	
	// Read C2
	c2 := make([]byte, RTMPHandshakeSize)
	if _, err := io.ReadFull(c.conn, c2); err != nil {
		return err
	}
	
	return nil
}

// ReadMessage reads an RTMP message
func (c *RTMPConnection) ReadMessage() (*RTMPMessage, error) {
	header, err := c.readChunkHeader()
	if err != nil {
		return nil, err
	}
	
	// Get or create chunk stream state
	state, ok := c.chunkStreams[header.ChunkStreamID]
	if !ok {
		state = &chunkStreamState{}
		c.chunkStreams[header.ChunkStreamID] = state
	}
	
	// Fill in missing header fields based on format
	c.fillHeader(&header, state)
	state.lastHeader = header
	
	// Read message payload
	payload := make([]byte, header.MessageLength)
	bytesRead := uint32(0)
	
	for bytesRead < header.MessageLength {
		chunkSize := c.chunkSize
		remaining := header.MessageLength - bytesRead
		if remaining < chunkSize {
			chunkSize = remaining
		}
		
		n, err := io.ReadFull(c.conn, payload[bytesRead:bytesRead+chunkSize])
		if err != nil {
			return nil, err
		}
		bytesRead += uint32(n)
		
		// Read continuation header if needed
		if bytesRead < header.MessageLength {
			contHeader, err := c.readChunkHeader()
			if err != nil {
				return nil, err
			}
			if contHeader.ChunkStreamID != header.ChunkStreamID {
				return nil, errors.New("unexpected chunk stream ID")
			}
		}
	}
	
	return &RTMPMessage{
		Header:  header,
		Payload: payload,
	}, nil
}

func (c *RTMPConnection) readChunkHeader() (RTMPChunkHeader, error) {
	var header RTMPChunkHeader
	
	// Read basic header (1-3 bytes)
	b := make([]byte, 1)
	if _, err := io.ReadFull(c.conn, b); err != nil {
		return header, err
	}
	
	header.Format = (b[0] >> 6) & 0x03
	csid := uint32(b[0] & 0x3F)
	
	if csid == 0 {
		// 2-byte form
		b2 := make([]byte, 1)
		if _, err := io.ReadFull(c.conn, b2); err != nil {
			return header, err
		}
		csid = uint32(b2[0]) + 64
	} else if csid == 1 {
		// 3-byte form
		b2 := make([]byte, 2)
		if _, err := io.ReadFull(c.conn, b2); err != nil {
			return header, err
		}
		csid = uint32(b2[0]) + uint32(b2[1])*256 + 64
	}
	header.ChunkStreamID = csid
	
	// Read message header based on format
	switch header.Format {
	case 0: // 11 bytes
		mh := make([]byte, 11)
		if _, err := io.ReadFull(c.conn, mh); err != nil {
			return header, err
		}
		header.Timestamp = uint32(mh[0])<<16 | uint32(mh[1])<<8 | uint32(mh[2])
		header.MessageLength = uint32(mh[3])<<16 | uint32(mh[4])<<8 | uint32(mh[5])
		header.MessageTypeID = mh[6]
		header.MessageStreamID = binary.LittleEndian.Uint32(mh[7:11])
		
	case 1: // 7 bytes
		mh := make([]byte, 7)
		if _, err := io.ReadFull(c.conn, mh); err != nil {
			return header, err
		}
		header.Timestamp = uint32(mh[0])<<16 | uint32(mh[1])<<8 | uint32(mh[2])
		header.MessageLength = uint32(mh[3])<<16 | uint32(mh[4])<<8 | uint32(mh[5])
		header.MessageTypeID = mh[6]
		
	case 2: // 3 bytes
		mh := make([]byte, 3)
		if _, err := io.ReadFull(c.conn, mh); err != nil {
			return header, err
		}
		header.Timestamp = uint32(mh[0])<<16 | uint32(mh[1])<<8 | uint32(mh[2])
		
	case 3: // 0 bytes
		// All fields from previous chunk
	}
	
	// Read extended timestamp if needed
	if header.Timestamp == 0xFFFFFF {
		ext := make([]byte, 4)
		if _, err := io.ReadFull(c.conn, ext); err != nil {
			return header, err
		}
		header.ExtendedTimestamp = binary.BigEndian.Uint32(ext)
	}
	
	return header, nil
}

func (c *RTMPConnection) fillHeader(header *RTMPChunkHeader, state *chunkStreamState) {
	switch header.Format {
	case 1:
		header.MessageStreamID = state.lastHeader.MessageStreamID
	case 2:
		header.MessageStreamID = state.lastHeader.MessageStreamID
		header.MessageLength = state.lastHeader.MessageLength
		header.MessageTypeID = state.lastHeader.MessageTypeID
	case 3:
		header.Timestamp = state.lastHeader.Timestamp
		header.MessageStreamID = state.lastHeader.MessageStreamID
		header.MessageLength = state.lastHeader.MessageLength
		header.MessageTypeID = state.lastHeader.MessageTypeID
	}
}

// WriteMessage writes an RTMP message
func (c *RTMPConnection) WriteMessage(msg *RTMPMessage) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	
	// Write chunks
	offset := uint32(0)
	first := true
	
	for offset < uint32(len(msg.Payload)) {
		var headerBuf bytes.Buffer
		
		// Write basic header
		if msg.Header.ChunkStreamID < 64 {
			if first {
				headerBuf.WriteByte(byte(msg.Header.ChunkStreamID))
			} else {
				headerBuf.WriteByte(byte(0xC0 | msg.Header.ChunkStreamID)) // Format 3
			}
		} else if msg.Header.ChunkStreamID < 320 {
			if first {
				headerBuf.WriteByte(0)
			} else {
				headerBuf.WriteByte(0xC0)
			}
			headerBuf.WriteByte(byte(msg.Header.ChunkStreamID - 64))
		}
		
		// Write message header for first chunk
		if first {
			// Timestamp (3 bytes)
			ts := msg.Header.Timestamp
			if ts >= 0xFFFFFF {
				headerBuf.WriteByte(0xFF)
				headerBuf.WriteByte(0xFF)
				headerBuf.WriteByte(0xFF)
			} else {
				headerBuf.WriteByte(byte(ts >> 16))
				headerBuf.WriteByte(byte(ts >> 8))
				headerBuf.WriteByte(byte(ts))
			}
			
			// Message length (3 bytes)
			ml := uint32(len(msg.Payload))
			headerBuf.WriteByte(byte(ml >> 16))
			headerBuf.WriteByte(byte(ml >> 8))
			headerBuf.WriteByte(byte(ml))
			
			// Message type (1 byte)
			headerBuf.WriteByte(msg.Header.MessageTypeID)
			
			// Message stream ID (4 bytes, little endian)
			msid := make([]byte, 4)
			binary.LittleEndian.PutUint32(msid, msg.Header.MessageStreamID)
			headerBuf.Write(msid)
			
			// Extended timestamp if needed
			if ts >= 0xFFFFFF {
				ext := make([]byte, 4)
				binary.BigEndian.PutUint32(ext, ts)
				headerBuf.Write(ext)
			}
		}
		
		if _, err := c.conn.Write(headerBuf.Bytes()); err != nil {
			return err
		}
		
		// Write chunk data
		chunkSize := c.chunkSize
		remaining := uint32(len(msg.Payload)) - offset
		if remaining < chunkSize {
			chunkSize = remaining
		}
		
		if _, err := c.conn.Write(msg.Payload[offset : offset+chunkSize]); err != nil {
			return err
		}
		
		offset += chunkSize
		first = false
	}
	
	return nil
}

// SetChunkSize sets the chunk size
func (c *RTMPConnection) SetChunkSize(size uint32) error {
	if size > RTMPMaxChunkSize {
		return errors.New("chunk size too large")
	}
	
	// Send set chunk size message
	payload := make([]byte, 4)
	binary.BigEndian.PutUint32(payload, size)
	
	msg := &RTMPMessage{
		Header: RTMPChunkHeader{
			ChunkStreamID:   2,
			MessageTypeID:   RTMPMsgSetChunkSize,
			MessageStreamID: 0,
		},
		Payload: payload,
	}
	
	if err := c.WriteMessage(msg); err != nil {
		return err
	}
	
	c.chunkSize = size
	return nil
}

// SendCommand sends an RTMP command
func (c *RTMPConnection) SendCommand(streamID uint32, name string, transactionID float64, args ...AMFValue) error {
	// Encode AMF
	values := []AMFValue{AMFString(name), AMFNumber(transactionID)}
	values = append(values, args...)
	
	payload, err := EncodeAMFMessage(values...)
	if err != nil {
		return err
	}
	
	return c.WriteMessage(&RTMPMessage{
		Header: RTMPChunkHeader{
			ChunkStreamID:   3,
			Timestamp:       0,
			MessageTypeID:   RTMPMsgCommandAMF0,
			MessageStreamID: streamID,
		},
		Payload: payload,
	})
}

// Connect sends a connect command
func (c *RTMPConnection) Connect(app, tcURL string) error {
	cmdObj := NewAMFObject()
	cmdObj.Set("app", AMFString(app))
	cmdObj.Set("type", AMFString("nonprivate"))
	cmdObj.Set("flashVer", AMFString("FMLE/3.0"))
	cmdObj.Set("tcUrl", AMFString(tcURL))
	
	return c.SendCommand(0, "connect", 1, cmdObj)
}

// CreateStream sends a createStream command
func (c *RTMPConnection) CreateStream() error {
	return c.SendCommand(0, "createStream", 2, AMFNull{})
}

// Publish sends a publish command
func (c *RTMPConnection) Publish(streamID uint32, name, publishType string) error {
	return c.SendCommand(streamID, "publish", 0, AMFNull{}, AMFString(name), AMFString(publishType))
}

// Play sends a play command
func (c *RTMPConnection) Play(streamID uint32, streamName string) error {
	return c.SendCommand(streamID, "play", 0, AMFNull{}, AMFString(streamName))
}

// Close closes the RTMP connection
func (c *RTMPConnection) Close() error {
	return c.conn.Close()
}

// RTMPClient is a client for RTMP connections
type RTMPClient struct {
	address string
	conn    *RTMPConnection
}

// NewRTMPClient creates a new RTMP client
func NewRTMPClient(address string) *RTMPClient {
	return &RTMPClient{
		address: address,
	}
}

// Connect connects to the RTMP server
func (c *RTMPClient) Connect(app, tcURL string) error {
	conn, err := net.Dial("tcp", c.address)
	if err != nil {
		return err
	}
	
	c.conn = NewRTMPConnection(conn)
	
	if err := c.conn.Handshake(false); err != nil {
		conn.Close()
		return err
	}
	
	if err := c.conn.Connect(app, tcURL); err != nil {
		conn.Close()
		return err
	}
	
	return nil
}

// Close closes the client
func (c *RTMPClient) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}
