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
	"math"
)

// AMF (Action Message Format) type markers
const (
	AMF0TypeNumber      = 0x00
	AMF0TypeBoolean     = 0x01
	AMF0TypeString      = 0x02
	AMF0TypeObject      = 0x03
	AMF0TypeNull        = 0x05
	AMF0TypeUndefined   = 0x06
	AMF0TypeReference   = 0x07
	AMF0TypeECMAArray   = 0x08
	AMF0TypeObjectEnd   = 0x09
	AMF0TypeStrictArray = 0x0A
	AMF0TypeDate        = 0x0B
	AMF0TypeLongString  = 0x0C
	AMF0TypeXMLDocument = 0x0F
	AMF0TypeTypedObject = 0x10
	AMF0TypeAMF3        = 0x11
)

// AMF3 type markers
const (
	AMF3TypeUndefined   = 0x00
	AMF3TypeNull        = 0x01
	AMF3TypeFalse       = 0x02
	AMF3TypeTrue        = 0x03
	AMF3TypeInteger     = 0x04
	AMF3TypeDouble      = 0x05
	AMF3TypeString      = 0x06
	AMF3TypeXMLDoc      = 0x07
	AMF3TypeDate        = 0x08
	AMF3TypeArray       = 0x09
	AMF3TypeObject      = 0x0A
	AMF3TypeXML         = 0x0B
	AMF3TypeByteArray   = 0x0C
	AMF3TypeVector      = 0x0D
	AMF3TypeDictionary  = 0x11
)

// AMFValue represents an AMF value
type AMFValue interface {
	Type() byte
}

// AMFNumber represents an AMF number
type AMFNumber float64

func (n AMFNumber) Type() byte { return AMF0TypeNumber }

// AMFBoolean represents an AMF boolean
type AMFBoolean bool

func (b AMFBoolean) Type() byte { return AMF0TypeBoolean }

// AMFString represents an AMF string
type AMFString string

func (s AMFString) Type() byte { return AMF0TypeString }

// AMFNull represents an AMF null
type AMFNull struct{}

func (n AMFNull) Type() byte { return AMF0TypeNull }

// AMFUndefined represents an AMF undefined
type AMFUndefined struct{}

func (u AMFUndefined) Type() byte { return AMF0TypeUndefined }

// AMFObject represents an AMF object
type AMFObject struct {
	Properties map[string]AMFValue
	ClassName  string // For typed objects
}

func (o *AMFObject) Type() byte { return AMF0TypeObject }

// Get returns a property value
func (o *AMFObject) Get(key string) AMFValue {
	if o.Properties == nil {
		return nil
	}
	return o.Properties[key]
}

// Set sets a property value
func (o *AMFObject) Set(key string, value AMFValue) {
	if o.Properties == nil {
		o.Properties = make(map[string]AMFValue)
	}
	o.Properties[key] = value
}

// GetString returns a string property
func (o *AMFObject) GetString(key string) string {
	if v, ok := o.Properties[key].(AMFString); ok {
		return string(v)
	}
	return ""
}

// GetNumber returns a number property
func (o *AMFObject) GetNumber(key string) float64 {
	if v, ok := o.Properties[key].(AMFNumber); ok {
		return float64(v)
	}
	return 0
}

// GetBool returns a boolean property
func (o *AMFObject) GetBool(key string) bool {
	if v, ok := o.Properties[key].(AMFBoolean); ok {
		return bool(v)
	}
	return false
}

// AMFArray represents an AMF array
type AMFArray struct {
	Values []AMFValue
}

func (a *AMFArray) Type() byte { return AMF0TypeStrictArray }

// AMFDate represents an AMF date
type AMFDate struct {
	Timestamp float64 // Milliseconds since epoch
	Timezone  int16
}

func (d *AMFDate) Type() byte { return AMF0TypeDate }

// AMFEncoder encodes AMF values
type AMFEncoder struct {
	w   io.Writer
	buf bytes.Buffer
}

// NewAMFEncoder creates a new AMF encoder
func NewAMFEncoder(w io.Writer) *AMFEncoder {
	return &AMFEncoder{w: w}
}

// Encode encodes an AMF value
func (e *AMFEncoder) Encode(v AMFValue) error {
	e.buf.Reset()
	if err := e.encode(&e.buf, v); err != nil {
		return err
	}
	_, err := e.w.Write(e.buf.Bytes())
	return err
}

func (e *AMFEncoder) encode(buf *bytes.Buffer, v AMFValue) error {
	switch val := v.(type) {
	case AMFNumber:
		return e.encodeNumber(buf, float64(val))
	case AMFBoolean:
		return e.encodeBoolean(buf, bool(val))
	case AMFString:
		return e.encodeString(buf, string(val))
	case AMFNull:
		return e.encodeNull(buf)
	case AMFUndefined:
		return e.encodeUndefined(buf)
	case *AMFObject:
		return e.encodeObject(buf, val)
	case *AMFArray:
		return e.encodeArray(buf, val)
	case *AMFDate:
		return e.encodeDate(buf, val)
	default:
		return errors.New("unsupported AMF type")
	}
}

func (e *AMFEncoder) encodeNumber(buf *bytes.Buffer, n float64) error {
	buf.WriteByte(AMF0TypeNumber)
	bits := math.Float64bits(n)
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, bits)
	buf.Write(b)
	return nil
}

func (e *AMFEncoder) encodeBoolean(buf *bytes.Buffer, b bool) error {
	buf.WriteByte(AMF0TypeBoolean)
	if b {
		buf.WriteByte(1)
	} else {
		buf.WriteByte(0)
	}
	return nil
}

func (e *AMFEncoder) encodeString(buf *bytes.Buffer, s string) error {
	if len(s) > 65535 {
		// Long string
		buf.WriteByte(AMF0TypeLongString)
		b := make([]byte, 4)
		binary.BigEndian.PutUint32(b, uint32(len(s)))
		buf.Write(b)
	} else {
		buf.WriteByte(AMF0TypeString)
		b := make([]byte, 2)
		binary.BigEndian.PutUint16(b, uint16(len(s)))
		buf.Write(b)
	}
	buf.WriteString(s)
	return nil
}

func (e *AMFEncoder) encodeNull(buf *bytes.Buffer) error {
	buf.WriteByte(AMF0TypeNull)
	return nil
}

func (e *AMFEncoder) encodeUndefined(buf *bytes.Buffer) error {
	buf.WriteByte(AMF0TypeUndefined)
	return nil
}

func (e *AMFEncoder) encodeObject(buf *bytes.Buffer, o *AMFObject) error {
	if o.ClassName != "" {
		buf.WriteByte(AMF0TypeTypedObject)
		e.encodeUTF8(buf, o.ClassName)
	} else {
		buf.WriteByte(AMF0TypeObject)
	}
	
	for key, val := range o.Properties {
		e.encodeUTF8(buf, key)
		if err := e.encode(buf, val); err != nil {
			return err
		}
	}
	
	// Object end marker
	buf.Write([]byte{0x00, 0x00, AMF0TypeObjectEnd})
	return nil
}

func (e *AMFEncoder) encodeArray(buf *bytes.Buffer, a *AMFArray) error {
	buf.WriteByte(AMF0TypeStrictArray)
	b := make([]byte, 4)
	binary.BigEndian.PutUint32(b, uint32(len(a.Values)))
	buf.Write(b)
	
	for _, val := range a.Values {
		if err := e.encode(buf, val); err != nil {
			return err
		}
	}
	return nil
}

func (e *AMFEncoder) encodeDate(buf *bytes.Buffer, d *AMFDate) error {
	buf.WriteByte(AMF0TypeDate)
	bits := math.Float64bits(d.Timestamp)
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, bits)
	buf.Write(b)
	
	// Timezone (deprecated, always 0)
	tz := make([]byte, 2)
	binary.BigEndian.PutUint16(tz, uint16(d.Timezone))
	buf.Write(tz)
	return nil
}

func (e *AMFEncoder) encodeUTF8(buf *bytes.Buffer, s string) {
	b := make([]byte, 2)
	binary.BigEndian.PutUint16(b, uint16(len(s)))
	buf.Write(b)
	buf.WriteString(s)
}

// AMFDecoder decodes AMF values
type AMFDecoder struct {
	r io.Reader
}

// NewAMFDecoder creates a new AMF decoder
func NewAMFDecoder(r io.Reader) *AMFDecoder {
	return &AMFDecoder{r: r}
}

// Decode decodes an AMF value
func (d *AMFDecoder) Decode() (AMFValue, error) {
	marker := make([]byte, 1)
	if _, err := io.ReadFull(d.r, marker); err != nil {
		return nil, err
	}
	
	switch marker[0] {
	case AMF0TypeNumber:
		return d.decodeNumber()
	case AMF0TypeBoolean:
		return d.decodeBoolean()
	case AMF0TypeString:
		return d.decodeString()
	case AMF0TypeObject:
		return d.decodeObject("")
	case AMF0TypeNull:
		return AMFNull{}, nil
	case AMF0TypeUndefined:
		return AMFUndefined{}, nil
	case AMF0TypeECMAArray:
		return d.decodeECMAArray()
	case AMF0TypeStrictArray:
		return d.decodeStrictArray()
	case AMF0TypeDate:
		return d.decodeDate()
	case AMF0TypeLongString:
		return d.decodeLongString()
	case AMF0TypeTypedObject:
		className, err := d.readUTF8()
		if err != nil {
			return nil, err
		}
		return d.decodeObject(className)
	default:
		return nil, errors.New("unsupported AMF type marker")
	}
}

func (d *AMFDecoder) decodeNumber() (AMFNumber, error) {
	b := make([]byte, 8)
	if _, err := io.ReadFull(d.r, b); err != nil {
		return 0, err
	}
	bits := binary.BigEndian.Uint64(b)
	return AMFNumber(math.Float64frombits(bits)), nil
}

func (d *AMFDecoder) decodeBoolean() (AMFBoolean, error) {
	b := make([]byte, 1)
	if _, err := io.ReadFull(d.r, b); err != nil {
		return false, err
	}
	return AMFBoolean(b[0] != 0), nil
}

func (d *AMFDecoder) decodeString() (AMFString, error) {
	s, err := d.readUTF8()
	if err != nil {
		return "", err
	}
	return AMFString(s), nil
}

func (d *AMFDecoder) decodeLongString() (AMFString, error) {
	b := make([]byte, 4)
	if _, err := io.ReadFull(d.r, b); err != nil {
		return "", err
	}
	length := binary.BigEndian.Uint32(b)
	
	strBytes := make([]byte, length)
	if _, err := io.ReadFull(d.r, strBytes); err != nil {
		return "", err
	}
	return AMFString(strBytes), nil
}

func (d *AMFDecoder) decodeObject(className string) (*AMFObject, error) {
	obj := &AMFObject{
		Properties: make(map[string]AMFValue),
		ClassName:  className,
	}
	
	for {
		key, err := d.readUTF8()
		if err != nil {
			return nil, err
		}
		
		if key == "" {
			// Check for object end marker
			marker := make([]byte, 1)
			if _, err := io.ReadFull(d.r, marker); err != nil {
				return nil, err
			}
			if marker[0] == AMF0TypeObjectEnd {
				break
			}
			return nil, errors.New("expected object end marker")
		}
		
		val, err := d.Decode()
		if err != nil {
			return nil, err
		}
		obj.Properties[key] = val
	}
	
	return obj, nil
}

func (d *AMFDecoder) decodeECMAArray() (*AMFObject, error) {
	// Read count (but we still read until object end marker)
	b := make([]byte, 4)
	if _, err := io.ReadFull(d.r, b); err != nil {
		return nil, err
	}
	
	return d.decodeObject("")
}

func (d *AMFDecoder) decodeStrictArray() (*AMFArray, error) {
	b := make([]byte, 4)
	if _, err := io.ReadFull(d.r, b); err != nil {
		return nil, err
	}
	count := binary.BigEndian.Uint32(b)
	
	arr := &AMFArray{
		Values: make([]AMFValue, count),
	}
	
	for i := uint32(0); i < count; i++ {
		val, err := d.Decode()
		if err != nil {
			return nil, err
		}
		arr.Values[i] = val
	}
	
	return arr, nil
}

func (d *AMFDecoder) decodeDate() (*AMFDate, error) {
	b := make([]byte, 8)
	if _, err := io.ReadFull(d.r, b); err != nil {
		return nil, err
	}
	bits := binary.BigEndian.Uint64(b)
	timestamp := math.Float64frombits(bits)
	
	tz := make([]byte, 2)
	if _, err := io.ReadFull(d.r, tz); err != nil {
		return nil, err
	}
	timezone := int16(binary.BigEndian.Uint16(tz))
	
	return &AMFDate{Timestamp: timestamp, Timezone: timezone}, nil
}

func (d *AMFDecoder) readUTF8() (string, error) {
	b := make([]byte, 2)
	if _, err := io.ReadFull(d.r, b); err != nil {
		return "", err
	}
	length := binary.BigEndian.Uint16(b)
	
	if length == 0 {
		return "", nil
	}
	
	strBytes := make([]byte, length)
	if _, err := io.ReadFull(d.r, strBytes); err != nil {
		return "", err
	}
	return string(strBytes), nil
}

// Helper functions for building AMF messages

// NewAMFObject creates a new AMF object
func NewAMFObject() *AMFObject {
	return &AMFObject{
		Properties: make(map[string]AMFValue),
	}
}

// NewTypedAMFObject creates a new typed AMF object
func NewTypedAMFObject(className string) *AMFObject {
	return &AMFObject{
		Properties: make(map[string]AMFValue),
		ClassName:  className,
	}
}

// NewAMFArray creates a new AMF array
func NewAMFArray(values ...AMFValue) *AMFArray {
	return &AMFArray{
		Values: values,
	}
}

// EncodeAMFMessage encodes multiple AMF values into a byte slice
func EncodeAMFMessage(values ...AMFValue) ([]byte, error) {
	var buf bytes.Buffer
	encoder := NewAMFEncoder(&buf)
	for _, v := range values {
		if err := encoder.Encode(v); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

// DecodeAMFMessage decodes multiple AMF values from a byte slice
func DecodeAMFMessage(data []byte) ([]AMFValue, error) {
	reader := bytes.NewReader(data)
	decoder := NewAMFDecoder(reader)
	
	var values []AMFValue
	for reader.Len() > 0 {
		val, err := decoder.Decode()
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, err
		}
		values = append(values, val)
	}
	return values, nil
}
