package gateway

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// Pace actual wire writes, including the final piece of each Write. Pacing
// calls to websocket.Writer alone can leave a whole frame buffered locally.
type pacedSocketConn struct{ net.Conn }

func (c pacedSocketConn) Write(p []byte) (int, error) {
	total := 0
	for len(p) > 0 {
		n, err := c.Conn.Write(p[:min(len(p), 4096)])
		total += n
		p = p[n:]
		if err != nil {
			return total, err
		}
		time.Sleep(20 * time.Millisecond)
	}
	return total, nil
}

func pacedSocketTransport(t *testing.T) *http.Transport {
	t.Helper()
	tr := &http.Transport{DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return pacedSocketConn{c}, nil
	}}
	t.Cleanup(tr.CloseIdleConnections)
	return tr
}

// Both upgraded server sockets and dialed provider sockets must observe wire
// progress even while a message reader is filling one large caller buffer.
func TestSocketWireProgress(t *testing.T) {
	for _, side := range []string{"accepted", "dialed"} {
		t.Run(side, func(t *testing.T) {
			payload := bytes.Repeat([]byte("x"), 256<<10)
			progress := &socketReadProgress{}
			done := make(chan error, 1)
			read := func(c *websocket.Conn) {
				defer c.CloseNow()
				c.SetReadLimit(1 << 20)
				ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				defer cancel()
				_, rd, err := c.Reader(ctx)
				if err == nil {
					idle := newSocketIdleReader(rd, 150*time.Millisecond, cancel, progress)
					var b []byte
					b, err = readSizedRoom(idle, int64(len(payload)), 1<<20, nil)
					idle.stop()
					if err == nil && !bytes.Equal(b, payload) {
						err = io.ErrUnexpectedEOF
					}
				}
				done <- err
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				c, err := websocket.Accept(socketProgressWriter{w, progress}, r, nil)
				if err != nil {
					return
				}
				if side == "accepted" {
					read(c)
					return
				}
				defer c.CloseNow()
				// Small frames would not reproduce io.ReadFull hiding progress:
				// one full frame is written through the paced hijacked socket.
				c.Write(r.Context(), websocket.MessageBinary, payload)
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			transport := pacedSocketTransport(t)
			if side == "dialed" {
				// Pace decrypted reads from the upgraded response; it exercises
				// the same progress boundary as a slow provider's wire writes.
				transport = &http.Transport{}
				t.Cleanup(transport.CloseIdleConnections)
			}
			var tr http.RoundTripper = transport
			if side == "dialed" {
				tr = socketProgressTransport{slowSocketTransport{transport}, progress}
			}
			c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), &websocket.DialOptions{HTTPClient: &http.Client{Transport: tr}})
			if err != nil {
				t.Fatal(err)
			}
			defer c.CloseNow()
			if side == "accepted" {
				if err := c.Write(ctx, websocket.MessageBinary, payload); err != nil {
					t.Fatal(err)
				}
			} else {
				go read(c)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

type slowSocketBody struct{ io.ReadWriteCloser }

func (b slowSocketBody) Read(p []byte) (int, error) {
	n, err := b.ReadWriteCloser.Read(p[:min(len(p), 4096)])
	if n > 0 {
		time.Sleep(20 * time.Millisecond)
	}
	return n, err
}

type slowSocketTransport struct{ http.RoundTripper }

func (s slowSocketTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := s.RoundTripper.RoundTrip(r)
	if err == nil && res.StatusCode == 101 {
		res.Body = slowSocketBody{res.Body.(io.ReadWriteCloser)}
	}
	return res, err
}

func TestResponsesSocketWireProgress(t *testing.T) {
	fresh(t)
	s, ts := sockServer(t)
	s.requestLimits.readTimeout = 150 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(ts.URL, "http")+"/v1/responses", &websocket.DialOptions{HTTPClient: &http.Client{Transport: pacedSocketTransport(t)}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	b := []byte(`{"type":"response.create","generate":false,"input":"` + strings.Repeat("x", 256<<10) + `"}`)
	if err := c.Write(ctx, websocket.MessageText, b); err != nil {
		t.Fatal(err)
	}
	for {
		_, b, err = c.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if topGet(b, "type").String() == "response.completed" {
			return
		}
		if topGet(b, "type").String() == "error" {
			t.Fatal(string(b))
		}
	}
}

func TestRealtimeBlockedWriteReleasesRoom(t *testing.T) {
	old := bodyRoom
	room := roomOf(32 << 20)
	bodyRoom = room
	t.Cleanup(func() { bodyRoom = old })
	s, c, send := realtimeEcho(t)
	s.requestLimits.readTimeout = 150 * time.Millisecond
	defer c.CloseNow()
	// The caller never reads this reply, so the forwarding write stalls after
	// filling the socket. The frame must be released without client cleanup.
	send <- make([]byte, 16<<20)
	within(t, "reply acquired room", func() bool { return roomHeld(room) >= 16<<20 })
	within(t, "blocked reply releases room", func() bool { return roomHeld(room) == 0 })
}
