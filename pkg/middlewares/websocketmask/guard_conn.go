package websocketmask

import (
	"net"
	"sync"
	"sync/atomic"

	"github.com/rs/zerolog"
)

// maskConn wraps the hijacked client connection of a WebSocket upgrade.
//
// Every byte is passed through unchanged so the proxied tunnel stays transparent, but the inbound
// stream is fed to a ConnectionMaskState that judges each frame header before its payload is
// handled. When an unmasked frame is detected, the connection emits a protocol-error close frame
// carrying the reason, logs the rejection and tears the tunnel down.
//
// The parser only advances over bytes the proxy already read into its own buffer, so no payload
// is buffered or copied by the guard.
type maskConn struct {
	net.Conn

	state  *ConnectionMaskState
	logger *zerolog.Logger

	// ready is closed once Hijack has attached the underlying connection. reject waits on it so
	// the close frame is never written before the tunnel is established.
	ready chan struct{}

	closed     atomic.Bool
	rejectOnce sync.Once
}

// attach sets the underlying connection and marks the guard as ready.
func (c *maskConn) attach(conn net.Conn) {
	c.Conn = conn
	close(c.ready)
}

// Read returns raw client bytes and runs the mask state machine over them.
func (c *maskConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		if violation := c.state.Scan(p[:n]); violation != nil {
			c.reject(violation)
			return n, violation
		}
	}

	if c.closed.Load() {
		// The guard tore the tunnel down after a rejection; net.ErrClosed makes the proxy's copy
		// loop stop without treating the teardown as an unexpected transport error.
		return n, net.ErrClosed
	}

	return n, err
}

// Close marks the guard closed and closes the underlying connection.
func (c *maskConn) Close() error {
	c.closed.Store(true)
	if c.Conn == nil {
		return nil
	}
	return c.Conn.Close()
}

// reject emits the rejection reason in the logs and in a WebSocket close frame, then closes
// the connection. Only the first violation has an effect, so a read failure and the proxy
// teardown cannot produce duplicate close frames.
func (c *maskConn) reject(violation *MaskViolationError) {
	c.rejectOnce.Do(func() {
		c.closed.Store(true)

		if c.logger != nil {
			c.logger.Warn().
				Str("reason", string(violation.Reason)).
				Str("remote_addr", c.state.RemoteAddr).
				Uint64("frame_index", violation.FrameIndex).
				Str("opcode", violation.OpCode.String()).
				Bool("fragmented", violation.Fragmented).
				Int("close_code", violation.CloseCode()).
				Msg("Rejecting WebSocket frame missing the client mask")
		}

		<-c.ready

		_, _ = c.Conn.Write(buildCloseFrame(uint16(violation.CloseCode()), violation.CloseText()))
		_ = c.Conn.Close()
	})
}

var _ net.Conn = (*maskConn)(nil)
