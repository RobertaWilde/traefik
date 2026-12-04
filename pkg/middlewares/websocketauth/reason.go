package websocketauth

import "fmt"

// CloseReason states why a WebSocket connection was closed by the middleware.
type CloseReason string

const (
	// ReasonHandshakeRejected is used when the handshake fails the initial session validation.
	ReasonHandshakeRejected CloseReason = "handshake_rejected"
	// ReasonSessionExpired is used when the session reaches the end of its validity window.
	ReasonSessionExpired CloseReason = "session_expired"
	// ReasonSessionRevoked is used when the session validator reports the session as no longer valid.
	ReasonSessionRevoked CloseReason = "session_revoked"
	// ReasonIdleTimeout is used when no frame was received before the idle timeout.
	ReasonIdleTimeout CloseReason = "idle_timeout"
)

// closeCode maps a reason to the WebSocket close code sent to the client (RFC 6455 section 7.4).
func (r CloseReason) closeCode() int {
	switch r {
	case ReasonIdleTimeout:
		return 1001
	case ReasonSessionExpired, ReasonSessionRevoked, ReasonHandshakeRejected:
		return 1008
	default:
		return 1008
	}
}

// closeText is the human-readable payload of the close frame.
func (r CloseReason) closeText() string {
	switch r {
	case ReasonHandshakeRejected:
		return "websocket session rejected at handshake"
	case ReasonSessionExpired:
		return "websocket session expired"
	case ReasonSessionRevoked:
		return "websocket session revoked"
	case ReasonIdleTimeout:
		return "websocket connection idle timeout"
	default:
		return fmt.Sprintf("websocket connection closed: %s", r)
	}
}
