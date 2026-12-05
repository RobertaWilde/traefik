package websocketmask

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"testing"

	gorillawebsocket "github.com/gorilla/websocket"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/traefik/traefik/v3/pkg/config/dynamic"
)

// echoBackend is a WebSocket server that upgrades every request and echoes messages.
func echoBackend(t *testing.T) http.Handler {
	t.Helper()

	upgrader := gorillawebsocket.Upgrader{}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		for {
			messageType, message, err := conn.ReadMessage()
			if err != nil {
				return
			}
			if err := conn.WriteMessage(messageType, message); err != nil {
				return
			}
		}
	})
}

// newTestMiddlewareServer builds a front httptest server running the WebSocketMask middleware
// in front of the given next handler, with a zerolog buffer capturing rejection logs.
func newTestMiddlewareServer(t *testing.T, next http.Handler) (*httptest.Server, *bytes.Buffer) {
	t.Helper()

	var logs bytes.Buffer
	logger := zerolog.New(&logs).With().Timestamp().Logger()
	ctx := logger.WithContext(context.Background())

	handler, err := New(ctx, next, dynamic.WebSocketMask{}, "test-websocket-mask")
	require.NoError(t, err)

	front := httptest.NewServer(handler)
	t.Cleanup(front.Close)

	return front, &logs
}

func TestNewMiddlewareDoesNotRejectNonWebSocketRequests(t *testing.T) {
	t.Parallel()

	called := false
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(http.StatusTeapot)
	})

	handler, err := New(context.Background(), next, dynamic.WebSocketMask{}, "test")
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodGet, "http://example.com/", nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)

	assert.True(t, called)
	assert.Equal(t, http.StatusTeapot, recorder.Code)
}

func TestEndToEndMaskedRoundTrip(t *testing.T) {
	front, _ := newTestMiddlewareServer(t, echoBackend(t))

	wsURL := "ws" + strings.TrimPrefix(front.URL, "http") + "/ws"
	client, response, err := gorillawebsocket.DefaultDialer.Dial(wsURL, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusSwitchingProtocols, response.StatusCode)
	t.Cleanup(func() { _ = client.Close() })

	require.NoError(t, client.WriteMessage(gorillawebsocket.TextMessage, []byte("hello-mask")))
	_, message, err := client.ReadMessage()
	require.NoError(t, err)
	assert.Equal(t, "hello-mask", string(message))
}

// rawWSClient is a minimal WebSocket client that can send frames with or without the mask bit,
// unlike standard clients which always mask.
type rawWSClient struct {
	conn net.Conn
	read *bufio.Reader
}

func dialRawWS(t *testing.T, httpURL string) *rawWSClient {
	t.Helper()

	parsed, err := url.Parse(httpURL)
	require.NoError(t, err)

	host := parsed.Host
	if !strings.Contains(host, ":") {
		host = net.JoinHostPort(host, "80")
	}

	conn, err := net.Dial("tcp", host)
	require.NoError(t, err)

	keyBytes := make([]byte, 16)
	_, err = rand.Read(keyBytes)
	require.NoError(t, err)
	key := base64.StdEncoding.EncodeToString(keyBytes)

	handshake := fmt.Appendf(nil,
		"GET /ws HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n\r\n",
		host, key)
	_, err = conn.Write(handshake)
	require.NoError(t, err)

	reader := bufio.NewReader(conn)
	response, err := http.ReadResponse(reader, &http.Request{Method: http.MethodGet, URL: parsed})
	require.NoError(t, err)
	require.Equal(t, http.StatusSwitchingProtocols, response.StatusCode)

	return &rawWSClient{conn: conn, read: reader}
}

// readServerFrame reads one server-to-client frame and returns its opcode and payload.
// Server frames are never masked.
func (c *rawWSClient) readServerFrame(t *testing.T) (OpCode, []byte) {
	t.Helper()

	header := make([]byte, 2)
	_, err := io.ReadFull(c.read, header)
	require.NoError(t, err)

	first, second := header[0], header[1]
	assert.Equal(t, byte(0), second&maskBit, "server frames must not be masked")

	length := uint64(second & lengthMask)
	switch second & lengthMask {
	case extendedLen16:
		extended := make([]byte, 2)
		_, err = io.ReadFull(c.read, extended)
		require.NoError(t, err)
		length = uint64(binary.BigEndian.Uint16(extended))
	case extendedLen64:
		extended := make([]byte, 8)
		_, err = io.ReadFull(c.read, extended)
		require.NoError(t, err)
		length = binary.BigEndian.Uint64(extended)
	}

	payload := make([]byte, length)
	_, err = io.ReadFull(c.read, payload)
	require.NoError(t, err)

	return OpCode(first & opcodeMask), payload
}

func assertCloseFrame(t *testing.T, payload []byte) {
	t.Helper()

	require.GreaterOrEqual(t, len(payload), 2)
	code := binary.BigEndian.Uint16(payload[:2])
	assert.Equal(t, uint16(closeCodeProtocolError), code)
	assert.Contains(t, string(payload[2:]), "mask")
}

// TestEndToEndFirstMaskedThenUnmasked drives a real connection: a valid masked frame is echoed,
// then an unmasked frame is rejected with a 1002 close frame carrying the reason and a log line.
func TestEndToEndFirstMaskedThenUnmasked(t *testing.T) {
	front, logs := newTestMiddlewareServer(t, echoBackend(t))
	client := dialRawWS(t, front.URL)
	t.Cleanup(func() { _ = client.conn.Close() })

	key := [maskKeySize]byte{0x01, 0x02, 0x03, 0x04}
	client.conn.Write(frameBytes(OpText, []byte("before"), &key, true))

	opcode, payload := client.readServerFrame(t)
	assert.Equal(t, OpText, opcode)
	assert.Equal(t, "before", string(payload))

	_, err := client.conn.Write(unmaskedFrame(OpText, []byte("after")))
	require.NoError(t, err)

	opcode, closePayload := client.readServerFrame(t)
	assert.Equal(t, OpClose, opcode)
	assertCloseFrame(t, closePayload)

	assert.Contains(t, logs.String(), `"reason":"missing_mask"`)
	assert.Contains(t, logs.String(), `"frame_index":2`)
}

// TestEndToEndUnmaskedControlFrame verifies that a control frame (ping) without a mask is
// rejected on a real connection.
func TestEndToEndUnmaskedControlFrame(t *testing.T) {
	front, _ := newTestMiddlewareServer(t, echoBackend(t))
	client := dialRawWS(t, front.URL)
	t.Cleanup(func() { _ = client.conn.Close() })

	_, err := client.conn.Write(unmaskedFrame(OpPing, []byte("ping")))
	require.NoError(t, err)

	opcode, payload := client.readServerFrame(t)
	assert.Equal(t, OpClose, opcode)
	assertCloseFrame(t, payload)
}

// TestEndToEndFragmentedUnmaskedContinuation verifies the fragmented boundary over a real socket:
// masked fragments pass, then an unmasked continuation triggers the close reason.
func TestEndToEndFragmentedUnmaskedContinuation(t *testing.T) {
	front, _ := newTestMiddlewareServer(t, echoBackend(t))
	client := dialRawWS(t, front.URL)
	t.Cleanup(func() { _ = client.conn.Close() })

	key := [maskKeySize]byte{0xDE, 0xAD, 0xBE, 0xEF}
	_, err := client.conn.Write(frameBytes(OpText, []byte("hello "), &key, false))
	require.NoError(t, err)
	_, err = client.conn.Write(unmaskedFrame(OpContinuation, []byte("world")))
	require.NoError(t, err)

	opcode, payload := client.readServerFrame(t)
	assert.Equal(t, OpClose, opcode)
	assertCloseFrame(t, payload)
}

// TestEndToEndReverseProxyWiring runs the middleware in front of a real httputil.ReverseProxy,
// matching the production chain where the proxy hijacks the upgraded connection through the
// ResponseWriter wrapper.
func TestEndToEndReverseProxyWiring(t *testing.T) {
	backend := httptest.NewServer(echoBackend(t))
	t.Cleanup(backend.Close)

	target, err := url.Parse(backend.URL)
	require.NoError(t, err)
	reverseProxy := httputil.NewSingleHostReverseProxy(target)

	front, _ := newTestMiddlewareServer(t, reverseProxy)

	wsURL := "ws" + strings.TrimPrefix(front.URL, "http") + "/ws"
	client, response, err := gorillawebsocket.DefaultDialer.Dial(wsURL, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusSwitchingProtocols, response.StatusCode)
	t.Cleanup(func() { _ = client.Close() })

	require.NoError(t, client.WriteMessage(gorillawebsocket.TextMessage, []byte("via-proxy")))
	_, message, err := client.ReadMessage()
	require.NoError(t, err)
	assert.Equal(t, "via-proxy", string(message))

	raw := dialRawWS(t, front.URL)
	t.Cleanup(func() { _ = raw.conn.Close() })

	_, err = raw.conn.Write(unmaskedFrame(OpBinary, []byte("forged-via-proxy")))
	require.NoError(t, err)

	opcode, payload := raw.readServerFrame(t)
	assert.Equal(t, OpClose, opcode)
	assertCloseFrame(t, payload)
}
