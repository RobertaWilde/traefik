package websocketauth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	gorillawebsocket "github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	ptypes "github.com/traefik/paerser/types"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
)

func testConfig() dynamic.WebSocketAuth {
	idle := ptypes.Duration(0)
	return dynamic.WebSocketAuth{
		SessionHeader:        "Authorization",
		SessionTTL:           ptypes.Duration(time.Minute),
		RevalidationInterval: ptypes.Duration(time.Second),
		IdleTimeout:          &idle,
	}
}

func TestNewRejectsInvalidConfig(t *testing.T) {
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})

	config := testConfig()
	config.SessionHeader = ""
	_, err := New(context.Background(), next, config, "test")
	require.Error(t, err)

	config = testConfig()
	config.SessionTTL = 0
	_, err = New(context.Background(), next, config, "test")
	require.Error(t, err)
}

func TestNonWebSocketRequestPassesThrough(t *testing.T) {
	called := false
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(http.StatusTeapot)
	})

	middleware, err := New(context.Background(), next, testConfig(), "test")
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	rec := httptest.NewRecorder()
	middleware.ServeHTTP(rec, req)

	assert.True(t, called)
	assert.Equal(t, http.StatusTeapot, rec.Code)
}

func TestHandshakeRejectedWithoutSession(t *testing.T) {
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("the next handler must not be called on a rejected handshake")
	})

	middleware, err := New(context.Background(), next, testConfig(), "test")
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodGet, "http://example.com/ws", nil)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "websocket")
	rec := httptest.NewRecorder()

	middleware.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	assert.Equal(t, "close", rec.Header().Get("Connection"))
	assert.True(t, strings.Contains(rec.Body.String(), "rejected at handshake"))
}

// endToEnd builds a real WebSocket server behind the middleware and returns the client
// connection, the server connection, the middleware and a cancel function.
func endToEnd(t *testing.T, config dynamic.WebSocketAuth) (
	client *gorillawebsocket.Conn,
	middleware *WebSocketAuth,
	cancel context.CancelFunc,
) {
	t.Helper()

	upgrader := gorillawebsocket.Upgrader{}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		require.NoError(t, err)

		for {
			mt, msg, err := c.ReadMessage()
			if err != nil {
				return
			}
			if err := c.WriteMessage(mt, msg); err != nil {
				return
			}
		}
	}))
	t.Cleanup(backend.Close)

	ctx, cancel := context.WithCancel(context.Background())

	handler, err := newMiddleware(ctx, backend.Config.Handler, config, "test", 10*time.Millisecond)
	require.NoError(t, err)
	middleware = handler.(*WebSocketAuth)
	middleware.AdmitSession("session-123")

	front := httptest.NewServer(middleware)
	t.Cleanup(front.Close)

	url := "ws" + strings.TrimPrefix(front.URL, "http") + "/ws"
	headers := http.Header{}
	headers.Set("Authorization", "session-123")

	var resp *http.Response
	client, resp, err = gorillawebsocket.DefaultDialer.Dial(url, headers)
	require.NoError(t, err)
	require.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)
	t.Cleanup(func() { _ = client.Close() })

	return client, middleware, cancel
}

func TestEndToEndMessageRoundTrip(t *testing.T) {
	client, _, cancel := endToEnd(t, testConfig())
	defer cancel()

	require.NoError(t, client.WriteMessage(gorillawebsocket.TextMessage, []byte("ping")))

	_, msg, err := client.ReadMessage()
	require.NoError(t, err)
	assert.Equal(t, "ping", string(msg))
}

func shortTTLConfig() dynamic.WebSocketAuth {
	idle := ptypes.Duration(0)
	return dynamic.WebSocketAuth{
		SessionHeader:        "Authorization",
		SessionTTL:           ptypes.Duration(150 * time.Millisecond),
		RevalidationInterval: ptypes.Duration(time.Second),
		IdleTimeout:          &idle,
	}
}

func TestEndToEndExpiresRightAfterHandshake(t *testing.T) {
	client, _, cancel := endToEnd(t, shortTTLConfig())
	defer cancel()

	// The session expires almost immediately after the handshake, before any message is sent:
	// the periodic sweep must actively close the connection with the policy-violation code.
	_, _, err := client.ReadMessage()
	require.Error(t, err)

	closeErr, ok := err.(*gorillawebsocket.CloseError)
	require.True(t, ok)
	assert.Equal(t, gorillawebsocket.ClosePolicyViolation, closeErr.Code)
}

func TestEndToEndRenewalKeepsConnectionAlive(t *testing.T) {
	config := shortTTLConfig()
	config.SessionTTL = ptypes.Duration(400 * time.Millisecond)
	config.RevalidationInterval = ptypes.Duration(50 * time.Millisecond)

	client, _, cancel := endToEnd(t, config)
	defer cancel()

	// Each revalidation renews the TTL for a full window, so continuously active frames
	// keep the connection alive well beyond a single, fixed TTL after the handshake.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		require.NoError(t, client.WriteMessage(gorillawebsocket.TextMessage, []byte("keepalive")))
		_, msg, err := client.ReadMessage()
		require.NoError(t, err)
		assert.Equal(t, "keepalive", string(msg))
		time.Sleep(40 * time.Millisecond)
	}
}

func TestEndToEndIdleTimeout(t *testing.T) {
	config := testConfig()
	idle := ptypes.Duration(150 * time.Millisecond)
	config.IdleTimeout = &idle

	client, _, cancel := endToEnd(t, config)
	defer cancel()

	// No frame is sent: the idle timeout must close the connection with the going-away code.
	_, _, err := client.ReadMessage()
	require.Error(t, err)

	closeErr, ok := err.(*gorillawebsocket.CloseError)
	require.True(t, ok)
	assert.Equal(t, gorillawebsocket.CloseGoingAway, closeErr.Code)
}

func TestEndToEndConcurrentRevocation(t *testing.T) {
	client, middleware, cancel := endToEnd(t, testConfig())
	defer cancel()

	// The connection works before the revocation.
	require.NoError(t, client.WriteMessage(gorillawebsocket.TextMessage, []byte("before")))
	_, _, err := client.ReadMessage()
	require.NoError(t, err)

	// A concurrent, out-of-band revocation closes the connection immediately.
	middleware.RevokeSession("session-123")

	_, _, err = client.ReadMessage()
	require.Error(t, err)

	closeErr, ok := err.(*gorillawebsocket.CloseError)
	require.True(t, ok)
	assert.Equal(t, gorillawebsocket.ClosePolicyViolation, closeErr.Code)
}
