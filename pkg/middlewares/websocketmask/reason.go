package websocketmask

import (
	"encoding/binary"
	"fmt"
)

// RejectReason is the stable machine-readable reason for rejecting a client frame.
type RejectReason string

const (
	// ReasonMissingMask is reported when a client-to-server frame has the MASK bit clear.
	// RFC 6455 section 5.1 mandates masking for every frame sent by a client.
	ReasonMissingMask RejectReason = "missing_mask"
)

// closeCodeProtocolError is the WebSocket close code for a protocol violation (RFC 6455 section 7.4.1).
const closeCodeProtocolError = 1002

// MaskViolationError describes a rejected frame and carries the reason emitted in logs and
// in the WebSocket close frame.
type MaskViolationError struct {
	// Reason is the stable rejection reason.
	Reason RejectReason
	// FrameIndex is the 1-based index of the frame on the connection.
	FrameIndex uint64
	// OpCode is the opcode of the rejected frame.
	OpCode OpCode
	// Fragmented reports whether the rejected frame is a continuation fragment.
	Fragmented bool
}

// Error renders the rejection reason for logs and propagated read errors.
func (e *MaskViolationError) Error() string {
	return fmt.Sprintf("websocket: frame %d (%s) is not masked: %s (RFC 6455 section 5.1)",
		e.FrameIndex, e.OpCode, e.Reason)
}

// CloseCode returns the WebSocket close code sent to the client.
func (e *MaskViolationError) CloseCode() int {
	return closeCodeProtocolError
}

// CloseText returns the human-readable reason carried by the close frame payload.
func (e *MaskViolationError) CloseText() string {
	return "websocket client frame must be masked (RFC 6455 5.1)"
}

// buildCloseFrame builds a server-to-client close frame carrying code and text.
// Server frames are never masked, so the header has no masking key; close payloads are
// control-frame payloads and stay within the 125-byte short length form.
func buildCloseFrame(code uint16, text string) []byte {
	payload := make([]byte, 2+len(text))
	binary.BigEndian.PutUint16(payload[:2], code)
	copy(payload[2:], text)

	frame := make([]byte, 0, 2+len(payload))
	frame = append(frame, 0x88, byte(len(payload)))
	return append(frame, payload...)
}
