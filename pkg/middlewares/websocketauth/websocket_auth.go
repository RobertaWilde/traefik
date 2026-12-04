// Package websocketauth keeps the authentication of a WebSocket connection consistent between
// the handshake and the message phase: it records every established connection with its session,
// remaining validity and last validation tick, and actively closes connections whose session
// expires or is revoked.
package websocketauth

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/rs/zerolog"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
	"github.com/traefik/traefik/v3/pkg/middlewares"
	"golang.org/x/net/http/httpguts"
)

const typeName = "WebSocketAuth"

// WebSocketAuth is the middleware handler.
type WebSocketAuth struct {
	next   http.Handler
	name   string
	config dynamic.WebSocketAuth
	logger *zerolog.Logger

	registry  *registry
	validator *memoryValidator
}

// New creates a WebSocket authentication middleware.
func New(ctx context.Context, next http.Handler, config dynamic.WebSocketAuth, name string) (http.Handler, error) {
	return newMiddleware(ctx, next, config, name, defaultSweepInterval)
}

// newMiddleware builds the middleware with an explicit logical-clock period.
func newMiddleware(ctx context.Context, next http.Handler, config dynamic.WebSocketAuth, name string, tickInterval time.Duration) (http.Handler, error) {
	logger := middlewares.GetLogger(ctx, name, typeName)
	logger.Debug().Msg("Creating middleware")

	if config.SessionHeader == "" {
		return nil, fmt.Errorf("sessionHeader must be set")
	}

	if config.SessionTTL <= 0 {
		return nil, fmt.Errorf("sessionTTL must be greater than zero")
	}

	if config.RevalidationInterval <= 0 {
		return nil, fmt.Errorf("revalidationInterval must be greater than zero")
	}

	var idle time.Duration
	if config.IdleTimeout != nil {
		idle = time.Duration(*config.IdleTimeout)
		if idle < 0 {
			return nil, fmt.Errorf("idleTimeout must be greater than or equal to zero")
		}
	}

	validator := newMemoryValidator()
	registry := newRegistry(
		validator,
		time.Duration(config.SessionTTL),
		time.Duration(config.RevalidationInterval),
		idle,
		tickInterval,
	)

	middleware := &WebSocketAuth{
		next:      next,
		name:      name,
		config:    config,
		logger:    logger,
		registry:  registry,
		validator: validator,
	}

	// The builder context is canceled when a configuration reload replaces the middleware,
	// which stops the clock and the sweep goroutine without leaking them.
	go registry.runWithInterval(ctx.Done(), tickInterval, middleware.logClose)

	return middleware, nil
}

// GetTracingInformation returns the middleware name and type.
func (w *WebSocketAuth) GetTracingInformation() (string, string) {
	return w.name, typeName
}

// AdmitSession registers a session identifier as valid so that WebSocket handshakes carrying it
// are accepted. It is meant to be called by the component that performs the actual authentication
// (for example an auth middleware in front of this one).
func (w *WebSocketAuth) AdmitSession(sessionID string) {
	w.validator.admit(sessionID)
}

// RevokeSession invalidates a session and immediately closes every WebSocket connection bound to it.
// It models a concurrent server-side revocation, independent of the periodic sweep.
func (w *WebSocketAuth) RevokeSession(sessionID string) {
	w.validator.revoke(sessionID)
	w.registry.revoke(sessionID, w.logClose)
}

// ServeHTTP enforces the handshake authentication for WebSocket upgrades and lets every
// other request pass through untouched, so the middleware stays composable with the chain.
func (w *WebSocketAuth) ServeHTTP(rw http.ResponseWriter, req *http.Request) {
	if !isWebSocketUpgrade(req) {
		w.next.ServeHTTP(rw, req)
		return
	}

	sessionID := req.Header.Get(w.config.SessionHeader)
	if sessionID == "" || !w.validator.Valid(sessionID) {
		w.logger.Debug().
			Str("reason", string(ReasonHandshakeRejected)).
			Msg("Rejecting WebSocket handshake: missing or invalid session")
		rw.Header().Set("Connection", "close")
		http.Error(rw, ReasonHandshakeRejected.closeText(), http.StatusUnauthorized)
		return
	}

	conn := &guardConn{
		registry: w.registry,
		onClose:  w.logClose,
		ready:    make(chan struct{}),
	}
	conn.state = w.registry.add(sessionID, conn)

	// A zero/rounded-down TTL makes the session expire on the first logical tick. Reject the
	// handshake right away instead of accepting a connection that the next sweep would close.
	if conn.state.expiryTick <= w.registry.clock.now() {
		w.registry.remove(conn.state)
		w.logClose(ReasonHandshakeRejected)
		rw.Header().Set("Connection", "close")
		http.Error(rw, ReasonHandshakeRejected.closeText(), http.StatusUnauthorized)
		return
	}

	w.logger.Debug().
		Str("session", sessionID).
		Msg("WebSocket handshake authenticated, guarding the connection")

	writer := &hijackResponseWriter{ResponseWriter: rw, guard: conn}
	w.next.ServeHTTP(writer, req)

	// The tunnel has ended, either on a normal close or a middleware enforcement: drop the record.
	w.registry.remove(conn.state)
}

// logClose emits the reason why a connection was closed so operators can distinguish an
// expiration, a revocation and an idle timeout in the logs.
func (w *WebSocketAuth) logClose(reason CloseReason) {
	w.logger.Info().
		Str("close_reason", string(reason)).
		Int("close_code", reason.closeCode()).
		Msg("Closing WebSocket connection")
}

// isWebSocketUpgrade reports whether the request is a WebSocket upgrade, using the same
// detection as the reverse proxies.
func isWebSocketUpgrade(req *http.Request) bool {
	return httpguts.HeaderValuesContainsToken(req.Header["Connection"], "Upgrade") &&
		req.Header.Get("Upgrade") != "" &&
		httpguts.HeaderValuesContainsToken([]string{req.Header.Get("Upgrade")}, "websocket")
}
