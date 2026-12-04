package websocketauth

import (
	"net"
	"sync"
)

// bufferedConn is a net.Conn whose first reads serve bytes buffered before the connection was
// hijacked. The reverse proxy keeps reading through its bufio.Reader, which may already hold the
// first WebSocket frame: draining that prefix here makes the guard parse every inbound frame,
// including the one received between the upgrade response and the hijack.
type bufferedConn struct {
	net.Conn

	mu     sync.Mutex
	prefix []byte
}

// Read serves the buffered prefix first and then the underlying connection.
func (c *bufferedConn) Read(p []byte) (int, error) {
	c.mu.Lock()
	if len(c.prefix) > 0 {
		n := copy(p, c.prefix)
		c.prefix = c.prefix[n:]
		c.mu.Unlock()
		return n, nil
	}
	c.mu.Unlock()

	return c.Conn.Read(p)
}

var _ net.Conn = (*bufferedConn)(nil)
