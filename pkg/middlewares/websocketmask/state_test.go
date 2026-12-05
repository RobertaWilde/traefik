package websocketmask

import (
	"bytes"
	"encoding/binary"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConnectionMaskStateAcceptsFullyMaskedStream(t *testing.T) {
	t.Parallel()

	state := NewConnectionMaskState("127.0.0.1:4242")
	stream := append(maskedFrame(OpText, []byte("hello")), maskedFrame(OpBinary, []byte{1, 2, 3})...)

	require.Nil(t, state.Scan(stream))
	assert.Equal(t, uint64(2), state.FrameCount)
	assert.Equal(t, uint64(2), state.AcceptedFrames)
	assert.Equal(t, uint64(0), state.RejectedFrames)
	assert.Nil(t, state.LastViolation)
}

// TestBoundaryFirstFrameMaskedThenUnmasked covers the case where the connection starts with
// correctly masked frames and a later frame drops the mask: every frame is judged independently,
// so the later frame is rejected even though the connection was previously well behaved.
func TestBoundaryFirstFrameMaskedThenUnmasked(t *testing.T) {
	t.Parallel()

	state := NewConnectionMaskState("127.0.0.1:4242")
	stream := append(maskedFrame(OpText, []byte("first")), unmaskedFrame(OpText, []byte("second"))...)

	violation := state.Scan(stream)
	require.NotNil(t, violation)
	assert.Equal(t, ReasonMissingMask, violation.Reason)
	assert.Equal(t, uint64(2), violation.FrameIndex)
	assert.Equal(t, OpText, violation.OpCode)

	assert.Equal(t, uint64(2), state.FrameCount)
	assert.Equal(t, uint64(1), state.AcceptedFrames)
	assert.Equal(t, uint64(1), state.RejectedFrames)
	assert.Same(t, violation, state.LastViolation)
}

// TestBoundaryAllZeroMaskKeyAccepted covers a frame whose mask key is 0x00000000. A zero key is
// a valid 32-bit mask per RFC 6455 section 5.2: the MASK bit is set and the key is present, so
// the frame must be accepted rather than confused with an unmasked frame.
func TestBoundaryAllZeroMaskKeyAccepted(t *testing.T) {
	t.Parallel()

	zeroKey := [maskKeySize]byte{}
	payload := []byte("zero-mask-key")
	frame := frameBytes(OpText, payload, &zeroKey, true)

	require.Equal(t, byte(maskBit), frame[1]&maskBit, "the MASK bit must be set")
	assert.Equal(t, []byte{0, 0, 0, 0}, frame[2:6], "the four mask key bytes are zero")
	assert.Equal(t, payload, frame[6:], "XOR with a zero key leaves the payload unchanged")

	state := NewConnectionMaskState("127.0.0.1:4242")
	require.Nil(t, state.Scan(frame))
	assert.Equal(t, uint64(1), state.FrameCount)
	assert.Equal(t, uint64(1), state.AcceptedFrames)
	assert.Equal(t, uint64(0), state.RejectedFrames)
}

// TestBoundaryControlFrameWithoutMask covers ping/pong/close control frames: they are client
// frames too and must carry the mask, even though they are small and never fragmented.
func TestBoundaryControlFrameWithoutMask(t *testing.T) {
	t.Parallel()

	for _, op := range []OpCode{OpPing, OpPong, OpClose} {
		t.Run(op.String(), func(t *testing.T) {
			t.Parallel()

			state := NewConnectionMaskState("127.0.0.1:4242")

			require.Nil(t, state.Scan(maskedFrame(op, []byte("ctrl"))))
			assert.Equal(t, uint64(1), state.AcceptedFrames)

			violation := state.Scan(unmaskedFrame(op, []byte("ctrl")))
			require.NotNil(t, violation)
			assert.Equal(t, ReasonMissingMask, violation.Reason)
			assert.Equal(t, op, violation.OpCode)
			assert.True(t, violation.OpCode.IsControl())
			assert.Equal(t, uint64(2), state.FrameCount)
			assert.Equal(t, uint64(1), state.RejectedFrames)
		})
	}
}

// TestBoundaryFragmentedFrames covers a fragmented message whose start and continuation frames
// are all masked, plus the same stream with an unmasked continuation: the violation is attributed
// to the continuation frame and the fragmentation state records the in-progress message.
func TestBoundaryFragmentedFrames(t *testing.T) {
	t.Parallel()

	key := [maskKeySize]byte{0xAA, 0xBB, 0xCC, 0xDD}
	firstFragment := frameBytes(OpText, []byte("hello "), &key, false)
	middleFragment := frameBytes(OpContinuation, []byte("world"), &key, false)
	lastFragment := frameBytes(OpContinuation, []byte("!"), &key, true)

	t.Run("all fragments masked", func(t *testing.T) {
		t.Parallel()

		state := NewConnectionMaskState("127.0.0.1:4242")
		stream := append(append(append([]byte{}, firstFragment...), middleFragment...), lastFragment...)

		require.Nil(t, state.Scan(stream))
		assert.Equal(t, uint64(3), state.FrameCount)
		assert.Equal(t, uint64(3), state.AcceptedFrames)
		assert.False(t, state.FragmentActive, "the final fragment closes the fragmented message")
	})

	t.Run("unmasked continuation rejected", func(t *testing.T) {
		t.Parallel()

		state := NewConnectionMaskState("127.0.0.1:4242")
		stream := append(append(append([]byte{}, firstFragment...), unmaskedFrame(OpContinuation, []byte("middle"))...), lastFragment...)

		violation := state.Scan(stream)
		require.NotNil(t, violation)
		assert.Equal(t, ReasonMissingMask, violation.Reason)
		assert.Equal(t, uint64(2), violation.FrameIndex)
		assert.Equal(t, OpContinuation, violation.OpCode)
		assert.True(t, violation.Fragmented)
		assert.True(t, state.FragmentActive, "the fragmented message was still open when the bad continuation arrived")
	})

	t.Run("unmasked first fragment rejected", func(t *testing.T) {
		t.Parallel()

		state := NewConnectionMaskState("127.0.0.1:4242")
		badStart := frameBytes(OpText, []byte("start"), nil, false)

		violation := state.Scan(badStart)
		require.NotNil(t, violation)
		assert.Equal(t, uint64(1), violation.FrameIndex)
		assert.Equal(t, OpText, violation.OpCode)
		assert.False(t, violation.Fragmented)
	})
}

// TestConnectionMaskStateChunkBoundaries feeds the same streams through the scanner in
// arbitrarily small chunks, including one byte at a time, and checks the verdicts are unchanged.
func TestConnectionMaskStateChunkBoundaries(t *testing.T) {
	t.Parallel()

	key := [maskKeySize]byte{0x01, 0x02, 0x03, 0x04}
	validStream := append(
		frameBytes(OpText, bytes.Repeat([]byte("x"), 126), &key, true),
		frameBytes(OpPing, []byte("p"), &key, true)...,
	)

	for _, chunkSize := range []int{1, 2, 3, 7, 64, len(validStream)} {
		t.Run("valid/chunk-"+strconv.Itoa(chunkSize), func(t *testing.T) {
			t.Parallel()

			state := NewConnectionMaskState("127.0.0.1:4242")
			for offset := 0; offset < len(validStream); offset += chunkSize {
				end := min(offset+chunkSize, len(validStream))
				require.Nil(t, state.Scan(validStream[offset:end]))
			}
			assert.Equal(t, uint64(2), state.AcceptedFrames)
		})
	}

	badStream := append(maskedFrame(OpText, []byte("ok")), unmaskedFrame(OpText, []byte("bad"))...)
	for _, chunkSize := range []int{1, 2, 3} {
		t.Run("violation/chunk-"+strconv.Itoa(chunkSize), func(t *testing.T) {
			t.Parallel()

			state := NewConnectionMaskState("127.0.0.1:4242")
			var violation *MaskViolationError
			for offset := 0; offset < len(badStream); offset += chunkSize {
				end := min(offset+chunkSize, len(badStream))
				if v := state.Scan(badStream[offset:end]); v != nil {
					violation = v
					break
				}
			}
			require.NotNil(t, violation)
			assert.Equal(t, ReasonMissingMask, violation.Reason)
			assert.Equal(t, uint64(2), violation.FrameIndex)
		})
	}
}

// TestConnectionMaskStateExtendedLength covers the 16-bit and 64-bit payload length forms, which
// change the header length and must still be skipped to reach the next frame.
func TestConnectionMaskStateExtendedLength(t *testing.T) {
	t.Parallel()

	key := [maskKeySize]byte{0xDE, 0xAD, 0xBE, 0xEF}
	stream := append(
		frameBytes(OpBinary, make([]byte, 126), &key, true),
		frameBytes(OpBinary, make([]byte, 65536), &key, true)...,
	)

	state := NewConnectionMaskState("127.0.0.1:4242")
	require.Nil(t, state.Scan(stream))
	assert.Equal(t, uint64(2), state.FrameCount)
	assert.Equal(t, uint64(2), state.AcceptedFrames)
}

// TestConnectionMaskStateHugeLengthDoesNotPanic feeds a masked frame whose 64-bit length has
// the high bit set and whose payload is truncated. The length cursor is unsigned, so the scanner
// keeps skipping available bytes instead of slicing with a negative offset.
func TestConnectionMaskStateHugeLengthDoesNotPanic(t *testing.T) {
	t.Parallel()

	frame := []byte{0x81, 0xFF} // FIN + text, MASK bit set, 64-bit length marker.
	var lengthBytes [8]byte
	binary.BigEndian.PutUint64(lengthBytes[:], ^uint64(0))
	frame = append(frame, lengthBytes[:]...)
	frame = append(frame, 0x01, 0x02, 0x03, 0x04) // Mask key.
	frame = append(frame, 0xAA, 0xBB)             // Only two of the declared payload bytes.

	state := NewConnectionMaskState("127.0.0.1:4242")
	assert.NotPanics(t, func() {
		require.Nil(t, state.Scan(frame))
	})
	assert.Equal(t, uint64(1), state.AcceptedFrames)
}

// perfFrameCount is the single-connection frame count of the performance requirement.
const perfFrameCount = 100000

func buildPerfStream() []byte {
	key := [maskKeySize]byte{0x01, 0x02, 0x03, 0x04}
	payload := []byte("abcd")

	var stream bytes.Buffer
	stream.Grow(perfFrameCount * (2 + maskKeySize + len(payload)))
	for range perfFrameCount {
		stream.Write(frameBytes(OpText, payload, &key, true))
	}
	return stream.Bytes()
}

// TestConnectionMaskState100000FramesWithin100ms enforces the performance gate: validating
// 100,000 frames on one connection must take at most 100 milliseconds.
func TestConnectionMaskState100000FramesWithin100ms(t *testing.T) {
	stream := buildPerfStream()
	state := NewConnectionMaskState("perf-connection")

	start := time.Now()
	require.Nil(t, state.Scan(stream))
	elapsed := time.Since(start)

	t.Logf("validated %d frames (%d bytes) in %s", perfFrameCount, len(stream), elapsed)
	assert.Equal(t, uint64(perfFrameCount), state.FrameCount)
	assert.Equal(t, uint64(perfFrameCount), state.AcceptedFrames)
	assert.Less(t, elapsed, 100*time.Millisecond)
}

// BenchmarkConnectionMaskStateScan100kFrames measures the hot validation path without the
// timing assertion of the test above.
func BenchmarkConnectionMaskStateScan100kFrames(b *testing.B) {
	stream := buildPerfStream()
	b.ReportAllocs()
	b.ResetTimer()

	for range b.N {
		state := NewConnectionMaskState("perf-connection")
		if violation := state.Scan(stream); violation != nil {
			b.Fatal(violation)
		}
	}
}
