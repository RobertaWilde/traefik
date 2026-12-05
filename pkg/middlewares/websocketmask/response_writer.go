package websocketmask

import (
	"bufio"
	"net"
	"net/http"
)

// hijackResponseWriter wraps the upstream ResponseWriter so that the proxy receives a
// mask-guarded connection when it hijacks the upgraded WebSocket tunnel.
//
// It implements Unwrap, per the project rule for ResponseWriter wrappers, so that
// http.ResponseController keeps reaching the real writer for deadlines and flushing.
type hijackResponseWriter struct {
	http.ResponseWriter

	guard *maskConn
}

// Hijack replaces the hijacked connection with the mask-guarded one. The buffered reader may
// already hold the first WebSocket frame, so its bytes are drained and replayed in front of
// the guarded connection. A fresh bufio.ReadWriter bound to the guard is returned, otherwise the
// proxy would keep reading and writing through the old connection.
func (h *hijackResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, brw, err := http.NewResponseController(h.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}

	prefix := make([]byte, brw.Reader.Buffered())
	_, _ = brw.Reader.Read(prefix)
	h.guard.attach(&bufferedConn{Conn: conn, prefix: prefix})

	guardedBRW := bufio.NewReadWriter(bufio.NewReader(h.guard), bufio.NewWriter(h.guard))
	return h.guard, guardedBRW, nil
}

// Unwrap exposes the wrapped writer to http.ResponseController.
func (h *hijackResponseWriter) Unwrap() http.ResponseWriter {
	return h.ResponseWriter
}

var _ http.ResponseWriter = (*hijackResponseWriter)(nil)
