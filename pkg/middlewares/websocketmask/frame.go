package websocketmask

import (
	"encoding/binary"
	"fmt"
)

// WebSocket frame header constants from RFC 6455 section 5.2.
const (
	finBit        byte = 0x80 // First header byte: FIN.
	opcodeMask    byte = 0x0F // First header byte: opcode.
	maskBit       byte = 0x80 // Second header byte: MASK.
	lengthMask    byte = 0x7F // Second header byte: payload length.
	extendedLen16 byte = 126  // Length marker: the next two bytes hold the length.
	extendedLen64 byte = 127  // Length marker: the next eight bytes hold the length.
	maskKeySize   int  = 4
	// maxHeaderSize is the largest possible header: 2 fixed bytes, 8 extended length bytes, 4 mask key bytes.
	maxHeaderSize = 2 + 8 + maskKeySize
)

// OpCode is the WebSocket frame opcode (RFC 6455 section 5.2).
type OpCode byte

const (
	OpContinuation OpCode = 0x0
	OpText         OpCode = 0x1
	OpBinary       OpCode = 0x2
	OpClose        OpCode = 0x8
	OpPing         OpCode = 0x9
	OpPong         OpCode = 0xA
)

// IsControl reports whether the opcode identifies a control frame.
// Control frames (opcodes 0x8-0xF) are never fragmented and may be interleaved with fragments.
func (o OpCode) IsControl() bool {
	return o >= OpClose
}

// String returns the protocol name of the opcode for logs and error messages.
func (o OpCode) String() string {
	switch o {
	case OpContinuation:
		return "continuation"
	case OpText:
		return "text"
	case OpBinary:
		return "binary"
	case OpClose:
		return "close"
	case OpPing:
		return "ping"
	case OpPong:
		return "pong"
	default:
		return fmt.Sprintf("unknown(0x%02x)", byte(o))
	}
}

// FrameHeader is the decoded header of one WebSocket frame: the frame record held by a
// ConnectionMaskState while the frame crossing a connection is inspected.
type FrameHeader struct {
	// Fin reports whether this is the final frame of a message.
	Fin bool
	// OpCode is the frame opcode.
	OpCode OpCode
	// Masked reports whether the MASK bit is set. Client frames must have it set.
	Masked bool
	// MaskKey is the four-byte masking key, valid when Masked is true.
	MaskKey [maskKeySize]byte
	// PayloadLength is the decoded payload length.
	PayloadLength uint64
	// HeaderLength is the total number of header bytes (fixed, extended length and mask key).
	HeaderLength int
}

// headerLength returns the total header size for a frame whose first two bytes are first and second.
// It only depends on the length markers and the mask bit, so it is known as soon as the fixed
// two header bytes have been read.
func headerLength(first, second byte) int {
	length := 2
	switch second & lengthMask {
	case extendedLen16:
		length += 2
	case extendedLen64:
		length += 8
	}
	if second&maskBit != 0 {
		length += maskKeySize
	}
	return length
}

// parseFrameHeader decodes a complete frame header from data. The caller must ensure
// len(data) >= headerLength(data[0], data[1]).
func parseFrameHeader(data []byte) FrameHeader {
	header := FrameHeader{
		Fin:          data[0]&finBit != 0,
		OpCode:       OpCode(data[0] & opcodeMask),
		Masked:       data[1]&maskBit != 0,
		HeaderLength: headerLength(data[0], data[1]),
	}

	length := uint64(data[1] & lengthMask)
	offset := 2
	switch data[1] & lengthMask {
	case extendedLen16:
		length = uint64(binary.BigEndian.Uint16(data[offset : offset+2]))
		offset += 2
	case extendedLen64:
		length = binary.BigEndian.Uint64(data[offset : offset+8])
		offset += 8
	}
	header.PayloadLength = length

	if header.Masked {
		copy(header.MaskKey[:], data[offset:offset+maskKeySize])
	}

	return header
}
