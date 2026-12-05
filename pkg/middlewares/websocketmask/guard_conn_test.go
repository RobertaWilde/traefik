package websocketmask

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestGuard(t *testing.T, logger *zerolog.Logger) (*maskConn, *memoryConn) {
	t.Helper()

	underlying := &memoryConn{read: &bytes.Buffer{}}
	guard := &maskConn{
		state:  NewConnectionMaskState("127.0.0.1:4242"),
		logger: logger,
		ready:  make(chan struct{}),
	}
	guard.attach(underlying)

	return guard, underlying
}

func TestMaskConnPassesMaskedBytesThroughUnchanged(t *testing.T) {
	t.Parallel()

	guard, conn := newTestGuard(t, nil)
	frame := maskedFrame(OpText, []byte("hello"))
	conn.read.Write(frame)

	out := make([]byte, len(frame))
	n, err := guard.Read(out)
	require.NoError(t, err)
	assert.Equal(t, len(frame), n)
	assert.Equal(t, frame, out)
	assert.False(t, guard.closed.Load())
}

func TestMaskConnRejectsUnmaskedFrameWithReasonAndCloseFrame(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer
	logger := zerolog.New(&logs).Level(zerolog.DebugLevel)
	guard, conn := newTestGuard(t, &logger)

	offending := unmaskedFrame(OpText, []byte("forged"))
	conn.read.Write(offending)

	buf := make([]byte, 64)
	n, err := guard.Read(buf)
	require.Error(t, err)
	assert.Equal(t, len(offending), n)

	var violation *MaskViolationError
	require.ErrorAs(t, err, &violation)
	assert.Equal(t, ReasonMissingMask, violation.Reason)
	assert.Equal(t, uint64(1), violation.FrameIndex)

	assert.True(t, guard.closed.Load())

	written := conn.write.Bytes()
	require.NotEmpty(t, written)
	assert.Equal(t, byte(0x88), written[0], "close frame with FIN and close opcode")
	assert.Equal(t, byte(0x00), written[1]&maskBit, "server close frames are not masked")
	closeCode := binary.BigEndian.Uint16(written[2:4])
	assert.Equal(t, uint16(1002), closeCode)
	assert.Contains(t, string(written[4:]), "mask")

	logOutput := logs.String()
	assert.Contains(t, logOutput, `"reason":"missing_mask"`)
	assert.Contains(t, logOutput, `"close_code":1002`)
	assert.Contains(t, logOutput, `"opcode":"text"`)
}

func TestMaskConnRejectsUnmaskedControlFrame(t *testing.T) {
	t.Parallel()

	guard, conn := newTestGuard(t, nil)
	conn.read.Write(unmaskedFrame(OpPing, []byte("ping")))

	_, err := guard.Read(make([]byte, 64))
	require.Error(t, err)

	var violation *MaskViolationError
	require.ErrorAs(t, err, &violation)
	assert.Equal(t, OpPing, violation.OpCode)

	written := conn.write.Bytes()
	require.Len(t, written, 2+2+len(violation.CloseText()))
	assert.Equal(t, uint16(1002), binary.BigEndian.Uint16(written[2:4]))
}

func TestMaskConnParsesMultipleFramesInOneRead(t *testing.T) {
	t.Parallel()

	guard, conn := newTestGuard(t, nil)
	first := maskedFrame(OpText, []byte("one"))
	second := maskedFrame(OpText, []byte("two"))
	conn.read.Write(append(first, second...))

	out := make([]byte, len(first)+len(second))
	_, err := io.ReadFull(guard, out)
	require.NoError(t, err)
	assert.Equal(t, append(first, second...), out)
	assert.False(t, guard.closed.Load())
	assert.Equal(t, uint64(2), guard.state.AcceptedFrames)
}

func TestMaskConnParsesHeaderSplitAcrossReads(t *testing.T) {
	t.Parallel()

	guard, conn := newTestGuard(t, nil)
	frame := maskedFrame(OpText, []byte("split"))
	conn.read.Write(frame)

	received := readAllThroughGuard(t, guard, len(frame))
	assert.Equal(t, frame, received)
	assert.False(t, guard.closed.Load())
}

func TestMaskConnRejectsAfterMaskedFramesAcrossSplitReads(t *testing.T) {
	t.Parallel()

	guard, conn := newTestGuard(t, nil)
	stream := append(maskedFrame(OpText, []byte("ok")), unmaskedFrame(OpText, []byte("bad"))...)
	conn.read.Write(stream)

	// Read one byte at a time until the guard surfaces the violation.
	one := make([]byte, 1)
	var violation error
	for {
		_, err := guard.Read(one)
		if err != nil {
			violation = err
			break
		}
	}
	require.Error(t, violation)
	var maskErr *MaskViolationError
	require.ErrorAs(t, violation, &maskErr)
	assert.Equal(t, ReasonMissingMask, maskErr.Reason)
	assert.True(t, guard.closed.Load())
}

func TestBuildCloseFrameEncodesCodeAndText(t *testing.T) {
	t.Parallel()

	frame := buildCloseFrame(closeCodeProtocolError, "bad mask")
	assert.Equal(t, byte(0x88), frame[0])
	assert.Equal(t, byte(len("bad mask")+2), frame[1])
	assert.Equal(t, uint16(1002), binary.BigEndian.Uint16(frame[2:4]))
	assert.Equal(t, "bad mask", string(frame[4:]))
}

func TestBufferedConnDrainsPrefixFirst(t *testing.T) {
	t.Parallel()

	underlying := &memoryConn{read: bytes.NewBufferString("WORLD")}
	conn := &bufferedConn{Conn: underlying, prefix: []byte("HELLO")}

	out := make([]byte, 10)
	n, err := conn.Read(out)
	require.NoError(t, err)
	assert.Equal(t, 5, n)
	assert.Equal(t, "HELLO", string(out[:n]))

	n, err = conn.Read(out)
	require.NoError(t, err)
	assert.Equal(t, 5, n)
	assert.Equal(t, "WORLD", string(out[:n]))
}
