package websocketauth

import (
	"encoding/binary"
	"net"
	"sync"
	"sync/atomic"
)

// maxHeaderSize is the largest possible WebSocket frame header:
// 2 control bytes, 8 length bytes, 4 masking bytes (RFC 6455 section 5.2).
const maxHeaderSize = 14

// frameOpCode is the WebSocket frame op code.
type frameOpCode byte

const (
	opContinuation frameOpCode = 0x0
	opText         frameOpCode = 0x1
	opBinary       frameOpCode = 0x2
	opClose        frameOpCode = 0x8
	opPing         frameOpCode = 0x9
	opPong         frameOpCode = 0xA
)

// isControl reports whether the op code is a control frame.
func (o frameOpCode) isControl() bool {
	return o >= opClose
}

// parsePhase is the frame parser state machine phase.
type parsePhase int

const (
	phaseHeader parsePhase = iota
	phasePayload
)

// guardConn wraps the hijacked client connection.
// Every byte is passed through unchanged, but the boundaries of inbound WebSocket frames are
// parsed so that data frames trigger the message-phase session validation. It only advances
// its read pointer over the bytes the proxy already received, so no payload is buffered or copied.
type guardConn struct {
	net.Conn

	registry *registry
	state    *sessionState
	onClose  func(reason CloseReason)

	// ready is closed once Hijack has attached the underlying connection. closeWith waits on
	// it so the periodic sweep never touches the connection before the tunnel is established.
	ready chan struct{}

	closed atomic.Bool
	once   sync.Once

	// The fields below are only touched by the goroutine reading from the connection.
	phase       parsePhase
	header      [maxHeaderSize]byte
	headerLen   int
	headerHave  int
	payloadLeft int64
	currentOp   frameOpCode
	haveOp      bool
}

// attach sets the underlying connection and marks the guard as ready.
func (g *guardConn) attach(conn net.Conn) {
	g.Conn = conn
	close(g.ready)
}

// Read returns raw client bytes and enforces the session at data-frame boundaries.
func (g *guardConn) Read(p []byte) (int, error) {
	n, err := g.Conn.Read(p)
	if n > 0 {
		g.consume(p[:n])
	}

	if g.closed.Load() {
		// The tunnel is being torn down by the middleware; net.ErrClosed makes the proxy's
		// io.Copy stop without treating it as an unexpected transport error.
		return n, net.ErrClosed
	}

	return n, err
}

// consume advances the frame parser over bytes already handed to the proxy.
func (g *guardConn) consume(data []byte) {
	for len(data) > 0 {
		if g.phase == phasePayload {
			consumed := min(int64(len(data)), g.payloadLeft)
			data = data[consumed:]
			g.payloadLeft -= consumed

			if g.payloadLeft == 0 {
				g.phase = phaseHeader
				g.onFrameEnd()
				if g.closed.Load() {
					return
				}
				g.haveOp = false
			}
			continue
		}

		if !g.haveOp {
			// Every frame starts with its two control bytes.
			consumed := min(len(data), 2-g.headerHave)
			copy(g.header[g.headerHave:], data[:consumed])
			g.headerHave += consumed
			data = data[consumed:]

			if g.headerHave < 2 {
				return
			}

			g.currentOp = frameOpCode(g.header[0] & 0x0F)
			g.headerLen = g.computeHeaderLen()
			g.haveOp = true
		}

		if g.headerHave < g.headerLen {
			consumed := min(len(data), g.headerLen-g.headerHave)
			copy(g.header[g.headerHave:], data[:consumed])
			g.headerHave += consumed
			data = data[consumed:]

			if g.headerHave < g.headerLen {
				return
			}
		}

		g.payloadLeft = g.decodePayloadLength()
		g.headerLen = 0
		g.headerHave = 0

		if g.payloadLeft == 0 {
			g.onFrameEnd()
			if g.closed.Load() {
				return
			}
			g.haveOp = false
			continue
		}

		g.phase = phasePayload
	}
}

// onFrameEnd validates a complete data frame; control frames only prove the connection is alive.
func (g *guardConn) onFrameEnd() {
	if g.currentOp.isControl() {
		g.registry.markActivity(g.state)
		return
	}

	reason := g.registry.check(g.state)
	if reason == "" {
		return
	}

	g.registry.remove(g.state)
	g.onClose(reason)
	g.closeWith(reason)
}

// computeHeaderLen derives the total header length from the first two header bytes.
func (g *guardConn) computeHeaderLen() int {
	length := 2

	switch g.header[1] & 0x7F {
	case 126:
		length += 2
	case 127:
		length += 8
	}

	if g.header[1]&0x80 != 0 {
		length += 4
	}

	return length
}

// decodePayloadLength reads the payload length out of the complete header.
func (g *guardConn) decodePayloadLength() int64 {
	switch g.header[1] & 0x7F {
	case 126:
		return int64(binary.BigEndian.Uint16(g.header[2:4]))
	case 127:
		return int64(binary.BigEndian.Uint64(g.header[2:10]))
	default:
		return int64(g.header[1] & 0x7F)
	}
}

// closeWith sends a close frame carrying the reason and then closes the connection.
// Only the first call has an effect, so the sweep and the read goroutine cannot double-close.
func (g *guardConn) closeWith(reason CloseReason) {
	g.once.Do(func() {
		<-g.ready
		g.closed.Store(true)
		_, _ = g.Conn.Write(closeFrame(reason))
		_ = g.Conn.Close()
	})
}

// closeFrame builds a masked-server-to-client close frame with the RFC 6455 code and reason text.
func closeFrame(reason CloseReason) []byte {
	payload := make([]byte, 2, 2+len(reason.closeText()))
	binary.BigEndian.PutUint16(payload, uint16(reason.closeCode()))
	payload = append(payload, reason.closeText()...)

	frame := []byte{0x88, byte(len(payload))}
	return append(frame, payload...)
}

var (
	_ net.Conn = (*guardConn)(nil)
	_ closer   = (*guardConn)(nil)
)
