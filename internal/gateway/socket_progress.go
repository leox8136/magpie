package gateway

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"sync"
	"time"
)

// socketReadProgress observes reads below the WebSocket message reader. That
// reader uses io.ReadFull: watching only its returns mistakes a slowly filling
// buffer for an idle connection. No timer runs between messages.
type socketReadProgress struct {
	mu   sync.Mutex
	last time.Time
}

func (p *socketReadProgress) touch() {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.last = time.Now()
	p.mu.Unlock()
}

func (p *socketReadProgress) since(last time.Time) time.Duration {
	if p != nil {
		p.mu.Lock()
		if p.last.After(last) {
			last = p.last
		}
		p.mu.Unlock()
	}
	return time.Since(last)
}

type socketProgressConn struct {
	net.Conn
	progress *socketReadProgress
}

func (c *socketProgressConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		c.progress.touch()
	}
	return n, err
}

// Hijack keeps bytes already buffered by HTTP; websocket.Accept reuses them
// and installs this connection as the reader for subsequent bytes.
type socketProgressWriter struct {
	http.ResponseWriter
	progress *socketReadProgress
}

func (w socketProgressWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	c, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return nil, nil, err
	}
	return &socketProgressConn{c, w.progress}, rw, nil
}

func (w socketProgressWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

type socketProgressBody struct {
	io.ReadWriteCloser
	progress *socketReadProgress
}

func (b socketProgressBody) Read(p []byte) (int, error) {
	n, err := b.ReadWriteCloser.Read(p)
	if n > 0 {
		b.progress.touch()
	}
	return n, err
}

type socketProgressTransport struct {
	base     http.RoundTripper
	progress *socketReadProgress
}

func (t socketProgressTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	res, err := base.RoundTrip(r)
	if err == nil && res.StatusCode == http.StatusSwitchingProtocols {
		if body, ok := res.Body.(io.ReadWriteCloser); ok {
			res.Body = socketProgressBody{body, t.progress}
		}
	}
	return res, err
}
