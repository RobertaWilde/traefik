package websocketmask

// parsePhase is the position of the stream scanner inside the current frame.
type parsePhase int

const (
	// phaseHeader accumulates the frame header bytes.
	phaseHeader parsePhase = iota
	// phasePayload skips the frame payload bytes to reach the next header.
	phasePayload
)

// ConnectionMaskState is the per-connection record that ties together the connection,
// the frames crossing it and the mask verdict of the current frame.
//
// One record is created for every upgraded WebSocket connection. The inbound client-to-server
// byte stream is fed through Scan in arbitrary chunks: the scanner walks frame boundaries,
// and the masking rule is judged on the first two header bytes — the MASK bit location —
// before the extended length, mask key or payload are decoded. The record is only touched by
// the single goroutine reading the connection, so it needs no synchronization.
type ConnectionMaskState struct {
	// RemoteAddr identifies the client connection in logs and rejection events.
	RemoteAddr string

	// FrameCount is the number of frame headers started on the connection (1-based index source).
	FrameCount uint64
	// AcceptedFrames is the number of frames that carried the mandatory mask.
	AcceptedFrames uint64
	// RejectedFrames is the number of frames rejected for missing the mask.
	RejectedFrames uint64

	// FragmentActive reports that a fragmented message is in progress: a data frame with FIN clear
	// was seen and its continuation frames have not reached the final fragment yet.
	FragmentActive bool
	// FragmentOp is the opcode of the first fragment of the fragmented message.
	FragmentOp OpCode

	// LastViolation is the most recent mask violation, nil while the stream is valid.
	LastViolation *MaskViolationError

	// Scanner cursor for the frame currently being parsed.
	phase       parsePhase
	header      [maxHeaderSize]byte
	headerHave  int
	headerLen   int
	verdictDone bool
	payloadLeft uint64
	current     FrameHeader
}

// NewConnectionMaskState creates the mask state record for one connection.
func NewConnectionMaskState(remoteAddr string) *ConnectionMaskState {
	return &ConnectionMaskState{RemoteAddr: remoteAddr}
}

// Scan advances the frame scanner over raw client-to-server stream bytes and returns the first
// mask violation. It keeps the parsing cursor across calls, so splitting a frame — or its header —
// across arbitrary chunks yields the same verdicts as feeding the whole stream at once.
//
// On a violation the offending frame is not parsed further: the caller terminates the connection,
// so its remaining bytes are irrelevant.
func (s *ConnectionMaskState) Scan(data []byte) *MaskViolationError {
	for len(data) > 0 {
		if s.phase == phasePayload {
			skipped := min(uint64(len(data)), s.payloadLeft)
			data = data[int(skipped):]
			s.payloadLeft -= skipped
			if s.payloadLeft == 0 {
				s.phase = phaseHeader
				s.finishFrame()
			}
			continue
		}

		if s.headerHave < 2 {
			take := min(len(data), 2-s.headerHave)
			copy(s.header[s.headerHave:], data[:take])
			s.headerHave += take
			data = data[take:]
			if s.headerHave < 2 {
				return nil
			}
		}

		// The fixed two header bytes are complete. This is the verdict point: the MASK bit is read
		// here, before any extended length, masking key or payload byte is decoded.
		if !s.verdictDone {
			violation := s.judgeFixedHeader(s.header[0], s.header[1])
			if violation != nil {
				return violation
			}
			s.verdictDone = true
			s.headerLen = headerLength(s.header[0], s.header[1])
		}

		if s.headerHave < s.headerLen {
			take := min(len(data), s.headerLen-s.headerHave)
			copy(s.header[s.headerHave:], data[:take])
			s.headerHave += take
			data = data[take:]
			if s.headerHave < s.headerLen {
				return nil
			}
		}

		s.current = parseFrameHeader(s.header[:s.headerLen])
		s.resetHeaderCursor()

		if s.current.PayloadLength == 0 {
			s.finishFrame()
			continue
		}
		s.payloadLeft = s.current.PayloadLength
		s.phase = phasePayload
	}

	return nil
}

// judgeFixedHeader applies the mandatory client-mask rule to the two fixed header bytes and
// updates the connection frame/mask accounting and fragmentation state.
func (s *ConnectionMaskState) judgeFixedHeader(first, second byte) *MaskViolationError {
	opcode := OpCode(first & opcodeMask)
	fin := first&finBit != 0
	masked := second&maskBit != 0

	s.FrameCount++

	if !masked {
		s.RejectedFrames++
		s.LastViolation = &MaskViolationError{
			Reason:     ReasonMissingMask,
			FrameIndex: s.FrameCount,
			OpCode:     opcode,
			Fragmented: opcode == OpContinuation || s.FragmentActive,
		}
		return s.LastViolation
	}

	s.AcceptedFrames++

	switch opcode {
	case OpText, OpBinary:
		s.FragmentOp = opcode
		s.FragmentActive = !fin
	case OpContinuation:
		if fin {
			s.FragmentActive = false
		}
	}

	return nil
}

// finishFrame closes the fragmentation bookkeeping when a frame payload has been fully skipped.
func (s *ConnectionMaskState) finishFrame() {
	if s.current.Fin && (s.current.OpCode == OpContinuation || s.current.OpCode == OpText || s.current.OpCode == OpBinary) {
		s.FragmentActive = false
		s.FragmentOp = 0
	}
}

// resetHeaderCursor prepares the scanner for the next frame header.
func (s *ConnectionMaskState) resetHeaderCursor() {
	s.headerHave = 0
	s.headerLen = 0
	s.verdictDone = false
}
