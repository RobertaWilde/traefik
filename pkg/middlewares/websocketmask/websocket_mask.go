// Package websocketmask enforces the RFC 6455 masking rule on client-to-server WebSocket
// frames. A client MUST mask every frame it sends; this middleware records the per-connection
// frame/mask state, judges the mask bit of each frame header before the payload is decoded,
// and rejects unmasked frames by sending a protocol-error close frame and logging the reason.
package websocketmask

import (
	"context"
	"net/http"

	"github.com/rs/zerolog"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	"github.com/traefik/traefik/v3/pkg/middlewares"
	"golang.org/x/net/http/httpguts"
)

const typeName = "WebSocketMask"

// WebSocketMask is the HTTP middleware that enforces client frame masking on upgraded
// WebSocket connections. Requests that are not WebSocket upgrades are forwarded untouched.
type WebSocketMask struct {
	next   http.Handler
	name   string
	logger *zerolog.Logger
}

// New creates a WebSocketMask middleware. The configuration carries no policy toggle because
// mandatory client masking is fixed by RFC 6455 section 5.1.
func New(ctx context.Context, next http.Handler, _ dynamic.WebSocketMask, name string) (http.Handler, error) {
	logger := middlewares.GetLogger(ctx, name, typeName)
	logger.Debug().Msg("Creating middleware")

	return &WebSocketMask{
		next:   next,
		name:   name,
		logger: logger,
	}, nil
}

// GetTracingInformation returns the middleware name and type.
func (m *WebSocketMask) GetTracingInformation() (string, string) {
	return m.name, typeName
}

// ServeHTTP guards the client-to-server frame stream of a WebSocket upgrade and passes every
// other request through to the next handler unchanged.
func (m *WebSocketMask) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	if !isWebSocketUpgrade(req) {
		m.next.ServeHTTP(rw, req)
		return
	}

	state := NewConnectionMaskState(req.RemoteAddr)
	guard := &maskConn{
		state:  state,
		logger: m.logger,
		ready:  make(chan struct{}),
	}

	writer := &hijackResponseWriter{ResponseWriter: rw, guard: guard}
	m.next.ServeHTTP(writer, req)
}

// isWebSocketUpgrade reports whether the request is a WebSocket upgrade, using the same
// header detection as the reverse proxies.
func isWebSocketUpgrade(req *http.Request) bool {
	return httpguts.HeaderValuesContainsToken(req.Header["Connection"], "Upgrade") &&
		httpguts.HeaderValuesContainsToken([]string{req.Header.Get("Upgrade")}, "websocket")
}
