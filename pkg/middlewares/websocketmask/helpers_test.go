package websocketmask

import (
	"bytes"
	"encoding/binary"
	"net"
	"testing"
	"time"
)

// memoryConn is a net.Conn backed by an in-memory read buffer and a write sink.
type memoryConn struct {
	read  *bytes.Buffer
	write bytes.Buffer
}

func (m *memoryConn) Read(p []byte) (int, error) { return m.read.Read(p) }

func (m *memoryConn) Write(p []byte) (int, error) { return m.write.Write(p) }

func (m *memoryConn) Close() error { return nil }

func (m *memoryConn) LocalAddr() net.Addr  { return nil }
func (m *memoryConn) RemoteAddr() net.Addr { return nil }

func (m *memoryConn) SetDeadline(time.Time) error      { return nil }
func (m *memoryConn) SetReadDeadline(time.Time) error  { return nil }
func (m *memoryConn) SetWriteDeadline(time.Time) error { return nil }

var _ net.Conn = (*memoryConn)(nil)

// frameBytes builds one WebSocket frame. A nil mask produces an unmasked frame with the MASK bit
// clear and no key; a non-nil key sets the MASK bit and XORs the payload with the key.
func frameBytes(op OpCode, payload []byte, mask *[maskKeySize]byte, fin bool) []byte {
	first := byte(op)
	if fin {
		first |= finBit
	}

	second := byte(0)
	if mask != nil {
		second |= maskBit
	}

	frame := []byte{first}

	switch length := len(payload); {
	case length < int(extendedLen16):
		second |= byte(length)
		frame = append(frame, second)
	case length <= 0xFFFF:
		second |= extendedLen16
		frame = append(frame, second)
		lengthBytes := make([]byte, 2)
		binary.BigEndian.PutUint16(lengthBytes, uint16(length))
		frame = append(frame, lengthBytes...)
	default:
		second |= extendedLen64
		frame = append(frame, second)
		lengthBytes := make([]byte, 8)
		binary.BigEndian.PutUint64(lengthBytes, uint64(length))
		frame = append(frame, lengthBytes...)
	}

	if mask == nil {
		return append(frame, payload...)
	}

	frame = append(frame, mask[:]...)
	maskedPayload := make([]byte, len(payload))
	for i := range payload {
		maskedPayload[i] = payload[i] ^ mask[i%maskKeySize]
	}
	return append(frame, maskedPayload...)
}

func maskedFrame(op OpCode, payload []byte) []byte {
	key := [maskKeySize]byte{0x12, 0x34, 0x56, 0x78}
	return frameBytes(op, payload, &key, true)
}

func unmaskedFrame(op OpCode, payload []byte) []byte {
	return frameBytes(op, payload, nil, true)
}

// writeFramesToConn feeds frames through a guard one byte at a time and reassembles what the
// guard returns, exercising the header-splitting cursor.
func readAllThroughGuard(t *testing.T, guard *maskConn, total int) []byte {
	t.Helper()

	var received bytes.Buffer
	one := make([]byte, 1)
	for received.Len() < total {
		n, err := guard.Read(one)
		if err != nil {
			break
		}
		received.Write(one[:n])
	}
	return received.Bytes()
}
