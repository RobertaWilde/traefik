package websocketauth

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// memoryConn is a net.Conn backed by an in-memory buffer for reads and a sink for writes.
type memoryConn struct {
	read  *bytes.Buffer
	write bytes.Buffer
}

func (m *memoryConn) Read(p []byte) (int, error)       { return m.read.Read(p) }
func (m *memoryConn) Write(p []byte) (int, error)      { return m.write.Write(p) }
func (m *memoryConn) Close() error                     { return nil }
func (m *memoryConn) LocalAddr() net.Addr              { return nil }
func (m *memoryConn) RemoteAddr() net.Addr             { return nil }
func (m *memoryConn) SetDeadline(time.Time) error      { return nil }
func (m *memoryConn) SetReadDeadline(time.Time) error  { return nil }
func (m *memoryConn) SetWriteDeadline(time.Time) error { return nil }

// maskedFrame builds a masked client-to-server WebSocket frame for the given op code and payload.
func maskedFrame(op byte, payload []byte) []byte {
	maskKey := []byte{0x12, 0x34, 0x56, 0x78}

	var header []byte
	header = append(header, 0x80|op)

	switch {
	case len(payload) < 126:
		header = append(header, 0x80|byte(len(payload)))
	case len(payload) <= 0xFFFF:
		header = append(header, 0x80|126)
		lenBuf := make([]byte, 2)
		binary.BigEndian.PutUint16(lenBuf, uint16(len(payload)))
		header = append(header, lenBuf...)
	default:
		header = append(header, 0x80|127)
		lenBuf := make([]byte, 8)
		binary.BigEndian.PutUint64(lenBuf, uint64(len(payload)))
		header = append(header, lenBuf...)
	}

	header = append(header, maskKey...)

	masked := make([]byte, len(payload))
	for i := range payload {
		masked[i] = payload[i] ^ maskKey[i%4]
	}

	return append(header, masked...)
}

func newGuard(t *testing.T, validator SessionValidator) (*guardConn, *memoryConn) {
	t.Helper()

	registry := newTestRegistry(t, validator, 10*testTick, testTick, 0)
	conn := &memoryConn{read: &bytes.Buffer{}}
	guard := &guardConn{registry: registry, onClose: func(CloseReason) {}, ready: make(chan struct{})}
	guard.attach(conn)
	guard.state = registry.add("s1", guard)

	return guard, conn
}

func TestGuardPassesBytesThroughUnchanged(t *testing.T) {
	validator := newFakeValidator("s1")
	guard, conn := newGuard(t, validator)

	frame := maskedFrame(byte(opText), []byte("hello"))
	conn.read.Write(frame)

	out := make([]byte, len(frame))
	n, err := guard.Read(out)
	require.NoError(t, err)
	assert.Equal(t, len(frame), n)
	assert.Equal(t, frame, out)
}

func TestGuardDataFrameRevalidatesAndClosesOnRevoke(t *testing.T) {
	validator := newFakeValidator("s1")
	guard, conn := newGuard(t, validator)

	// First frame is accepted.
	conn.read.Write(maskedFrame(byte(opText), []byte("first")))
	buf := make([]byte, 64)
	_, err := guard.Read(buf)
	require.NoError(t, err)
	require.False(t, guard.closed.Load())

	// Move past the revalidation interval and revoke the session: the next data frame closes it.
	guard.registry.clock.advance(1)
	delete(validator.valid, "s1")
	conn.read.Write(maskedFrame(byte(opText), []byte("second")))

	_, _ = guard.Read(buf)
	assert.True(t, guard.closed.Load())

	written := conn.write.Bytes()
	require.NotEmpty(t, written)
	assert.Equal(t, byte(0x88), written[0])
}

func TestGuardControlFrameDoesNotRevalidate(t *testing.T) {
	validator := newFakeValidator("s1")
	guard, conn := newGuard(t, validator)

	guard.registry.clock.advance(1)
	delete(validator.valid, "s1")

	// A ping keeps the connection alive and must not trigger a revalidation.
	conn.read.Write(maskedFrame(byte(opPing), []byte("ping")))
	buf := make([]byte, 64)
	_, err := guard.Read(buf)
	require.NoError(t, err)
	assert.False(t, guard.closed.Load())

	// The following data frame does revalidate and closes the connection.
	conn.read.Write(maskedFrame(byte(opText), []byte("data")))
	_, _ = guard.Read(buf)
	assert.True(t, guard.closed.Load())
}

func TestGuardHandlesFragmentedLargeFrame(t *testing.T) {
	validator := newFakeValidator("s1")
	guard, conn := newGuard(t, validator)

	payload := bytes.Repeat([]byte("x"), 100000)
	frame := maskedFrame(byte(opBinary), payload)
	conn.read.Write(frame)

	var received bytes.Buffer
	buf := make([]byte, 4096)
	for received.Len() < len(frame) {
		n, err := guard.Read(buf)
		if err != nil {
			break
		}
		received.Write(buf[:n])
	}

	assert.Equal(t, frame, received.Bytes())
	assert.False(t, guard.closed.Load())
}

func TestGuardParsesMultipleFramesInOneRead(t *testing.T) {
	validator := newFakeValidator("s1")
	guard, conn := newGuard(t, validator)

	first := maskedFrame(byte(opText), []byte("one"))
	second := maskedFrame(byte(opText), []byte("two"))
	conn.read.Write(append(first, second...))

	out := make([]byte, len(first)+len(second))
	_, err := io.ReadFull(guard, out)
	require.NoError(t, err)
	assert.Equal(t, append(first, second...), out)
	assert.False(t, guard.closed.Load())
}

func TestGuardParsesHeaderSplitAcrossReads(t *testing.T) {
	validator := newFakeValidator("s1")
	guard, conn := newGuard(t, validator)

	frame := maskedFrame(byte(opText), []byte("split"))

	var received bytes.Buffer
	buf := make([]byte, 1)
	conn.read.Write(frame)

	for received.Len() < len(frame) {
		n, err := guard.Read(buf)
		if err != nil {
			break
		}
		received.Write(buf[:n])
	}

	assert.Equal(t, frame, received.Bytes())
	assert.False(t, guard.closed.Load())
}

func TestGuardHandlesContinuationFrames(t *testing.T) {
	validator := newFakeValidator("s1")
	guard, conn := newGuard(t, validator)

	stream := append(
		maskedFrame(byte(opText), []byte("start")),
		maskedFrame(byte(opContinuation), []byte("end"))...,
	)
	conn.read.Write(stream)

	out := make([]byte, len(stream))
	_, err := io.ReadFull(guard, out)
	require.NoError(t, err)
	assert.Equal(t, stream, out)
	assert.False(t, guard.closed.Load())
}

func TestCloseFrameCarriesReasonCode(t *testing.T) {
	frame := closeFrame(ReasonSessionExpired)

	require.GreaterOrEqual(t, len(frame), 4)
	assert.Equal(t, byte(0x88), frame[0])

	code := binary.BigEndian.Uint16(frame[2:4])
	assert.Equal(t, uint16(1008), code)
}

func TestBufferedConnDrainsPrefixFirst(t *testing.T) {
	underlying := &memoryConn{read: bytes.NewBuffer([]byte("WORLD"))}
	conn := &bufferedConn{Conn: underlying, prefix: []byte("HELLO")}

	out := make([]byte, 10)
	n, err := conn.Read(out)
	require.NoError(t, err)
	assert.Equal(t, 5, n)
	assert.Equal(t, "HELLO", string(out[:n]))

	n, err = conn.Read(out)
	require.NoError(t, err)
	assert.Equal(t, "WORLD", string(out[:n]))
}
