package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/yetone/magpie/internal/access"
	"github.com/yetone/magpie/internal/budget"
	"github.com/yetone/magpie/internal/provider"
)

func TestRealtimeChangedBudget(t *testing.T) {
	for _, mode := range []string{"new", "lowered", "issuer"} {
		t.Run(mode, func(t *testing.T) {
			u, _, ts := rtServe(t)
			t.Setenv("MAGPIE_ADDR", "")
			t.Setenv("MAGPIE_PUBLIC_URL", "")
			budget.Forget()
			pinLimitClock(t)
			was := realtimeKeyCheck
			realtimeKeyCheck = 20 * time.Millisecond
			t.Cleanup(func() { realtimeKeyCheck = was })
			keys, secrets := newCaller(t, "Changed")
			secret := secrets[0]
			if mode == "lowered" {
				setLimit(t, keys[0].ID, &access.Limit{Period: "day", Tokens: 10000})
			}
			if mode == "issuer" {
				if _, err := access.Update("issuer-key", access.Change{Key: keys[0].ID, Issues: true}); err != nil {
					t.Fatal(err)
				}
				child, err := access.IssueKey(access.Issue{Name: "child", TTL: time.Hour, Issuer: keys[0].ID})
				if err != nil {
					t.Fatal(err)
				}
				secret = child.Key
			}
			c, _, err := rtDial(t, ts, "/v1/realtime?model=plan/qwen-audio-3.0-realtime-plus", http.Header{"Authorization": {"Bearer " + secret}, "X-Test-Remote": {"192.168.1.9:5000"}})
			if err != nil {
				t.Fatal(err)
			}
			defer c.CloseNow()
			setLimit(t, keys[0].ID, &access.Limit{Period: "day", Tokens: 1})
			rtSend(t, c, websocket.MessageText, `{"type":"response.create"}`)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			for {
				_, _, err = c.Read(ctx)
				if err != nil {
					break
				}
			}
			if websocket.CloseStatus(err) != websocket.StatusPolicyViolation {
				t.Errorf("updated budget did not close the session: %v", err)
			}
			rtClosed(t, u)
		})
	}
}

// A transparent echo upstream lets both directions exercise the same frame
// lifecycle. The send channel also lets the vendor initiate a large reply.
func realtimeEcho(t *testing.T) (*Server, *websocket.Conn, chan []byte) {
	t.Helper()
	_, s, ts := rtServe(t)
	send := make(chan []byte, 1)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		c.SetReadLimit(realtimeReadLimit)
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		done := make(chan struct{})
		go func() {
			defer close(done)
			for {
				select {
				case b := <-send:
					if c.Write(ctx, websocket.MessageBinary, b) != nil {
						return
					}
				case <-ctx.Done():
					return
				}
			}
		}()
		defer func() { cancel(); <-done }()
		for {
			typ, b, err := c.Read(ctx)
			if err != nil {
				return
			}
			if err = c.Write(ctx, typ, b); err != nil {
				return
			}
		}
	}))
	t.Cleanup(up.Close)
	if err := provider.Save(provider.Provider{ID: "oa", Name: "OA", Key: "k", Chat: up.URL + "/v1", Models: []string{"gpt-realtime"}}); err != nil {
		t.Fatal(err)
	}
	c, _, err := rtDial(t, ts, "/v1/realtime?model=oa/gpt-realtime", nil)
	if err != nil {
		t.Fatal(err)
	}
	c.SetReadLimit(realtimeReadLimit)
	return s, c, send
}

func TestRealtimeSharedFrameMemory(t *testing.T) {
	for _, direction := range []string{"client", "vendor"} {
		t.Run(direction, func(t *testing.T) {
			old := bodyRoom
			room := roomOf(1 << 20)
			bodyRoom = room
			t.Cleanup(func() { bodyRoom = old })
			_, c, send := realtimeEcho(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			busy, release := context.WithCancel(ctx)
			defer release()
			if err := room.take(busy, 1<<20); err != nil {
				t.Fatal(err)
			}
			b := make([]byte, 2<<20)
			if direction == "client" {
				c.Write(ctx, websocket.MessageBinary, b)
			} else {
				send <- b
			}
			_, _, err := c.Read(ctx)
			if websocket.CloseStatus(err) != websocket.StatusTryAgainLater {
				t.Fatalf("full shared memory did not refuse %s frame: %v", direction, err)
			}
		})
	}
}

func TestRealtimeFrameRelease(t *testing.T) {
	old := bodyRoom
	room := roomOf(8 << 20)
	bodyRoom = room
	t.Cleanup(func() { bodyRoom = old })
	s, c, _ := realtimeEcho(t)
	s.requestLimits.readTimeout = 500 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Quiet between frames is allowed even beyond the partial-frame timeout.
	time.Sleep(2 * s.requestLimits.readTimeout)
	b := make([]byte, 2<<20)
	if err := c.Write(ctx, websocket.MessageBinary, b); err != nil {
		t.Fatal(err)
	}
	_, got, err := c.Read(ctx)
	if err != nil || len(got) != len(b) {
		t.Fatalf("echo: %d bytes, %v", len(got), err)
	}
	within(t, "completed frame releases room", func() bool { return roomHeld(room) == 0 })
	// Keep a fragmented message open. It must first acquire room, then lose it
	// on an idle timeout, without relying on closing the client in cleanup.
	w, err := c.Writer(ctx, websocket.MessageBinary)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = w.Write(b); err != nil {
		t.Fatal(err)
	}
	within(t, "partial frame acquires room", func() bool { return roomHeld(room) >= 1<<20 })
	within(t, "stalled frame releases room", func() bool { return roomHeld(room) == 0 })
	if _, _, err = c.Read(ctx); err == nil {
		t.Fatal("stalled frame left connection open")
	}
}
