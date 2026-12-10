package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/coder/websocket"
	"github.com/yetone/magpie/internal/access"
	"github.com/yetone/magpie/internal/provider"
)

// A realtime upgrade must participate in the same bounded admission as HTTP.
func TestRealtimeBoundedCaller(t *testing.T) {
	u, _, ts := rtServe(t)
	t.Setenv("MAGPIE_ADDR", "")
	t.Setenv("MAGPIE_PUBLIC_URL", "")
	keys, secrets := newCaller(t, "Bounded")
	if _, err := access.Update("concurrency-key", access.Change{Key: keys[0].ID, Concurrency: &access.Concurrency{MaxConcurrency: 1}}); err != nil {
		t.Fatal(err)
	}
	const route = "/v1/realtime?model=plan/qwen-audio-3.0-realtime-plus"
	h := http.Header{"X-Test-Remote": {"192.168.1.9:5000"}, "Authorization": {"Bearer " + secrets[0]}}
	first, resp, err := rtDial(t, ts, route, h)
	if err != nil {
		t.Fatalf("first session: %v %v", err, resp)
	}
	defer first.CloseNow()
	second, resp, err := rtDial(t, ts, route, h)
	if second != nil {
		second.CloseNow()
	}
	if err == nil || resp == nil || resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("second session: %v %v", err, resp)
	}
	if u.sessions() != 1 {
		t.Fatal("bounded refusal reached upstream")
	}
	first.Close(websocket.StatusNormalClosure, "")
	rtClosed(t, u)
	third, resp, err := rtDial(t, ts, route, h)
	if err != nil {
		t.Fatalf("released session: %v %v", err, resp)
	}
	third.Close(websocket.StatusNormalClosure, "")
	rtClosed(t, u)
}

// Dictionary decoding must leave its admitted bytes reusable, not turn the
// next budget/alias read into a second allocation of the same large body.
func TestDictionaryBodyKeepsAdmittedBuffer(t *testing.T) {
	freshDicts(t)
	c := newAgentChat(t, 3)
	previous, body := c.turn(0), c.turn(1)
	request := keptRequest(body, "key", "10.0.0.2:1", nil)
	sum := heldDicts.put(dictScope(request), previous)
	wire, err := dczEncode(body, previous, anchorsOf(previous))
	if err != nil {
		t.Fatal(err)
	}
	request = keptRequest(wire, "key", "10.0.0.2:1", map[string]string{"Content-Encoding": "dcz", availableDictHeader: sfBinary(sum), BodyDigestHeader: sfBinary(sha256.Sum256(body))})
	ctx, cancel := context.WithCancel(request.Context())
	defer cancel()
	reached := false
	handler := keptBodyRequests(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached = true
		kept, ok := r.Body.(*decodedRequestBody)
		if !ok {
			t.Error("dictionary body lost its reusable admitted buffer")
			return
		}
		got, status, err := readBoundedRequestBody(w, r, requestLimits{})
		if err != nil || status != 0 || !bytes.Equal(got, body) {
			t.Fatalf("decoded body: %d %v", status, err)
		}
		if &got[0] != &kept.data[0] {
			t.Error("downstream read allocated the body again")
		}
	}))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, request.WithContext(ctx))
	if !reached || rec.Code != 200 {
		t.Fatalf("dictionary request: %d", rec.Code)
	}
}

// A refusal by the new session cap must unwind the earlier bounded caller
// permit, leaving the already admitted conversation usable.
func TestBoundedCallerSessionRefusal(t *testing.T) {
	fresh(t)
	sessionClockHeld(t)
	up := httptest.NewServer(&atOnceVendor{})
	t.Cleanup(up.Close)
	if err := provider.Save(provider.Provider{ID: "ses", Name: "Ses", Key: "k", Models: []string{"m"}, Chat: up.URL + "/v1"}); err != nil {
		t.Fatal(err)
	}
	keys, secrets := newCaller(t, "Team")
	callerPolicy(t, keys[0].ID, 1, 0, 1)
	if _, err := access.Update("sessions-key", access.Change{Key: keys[0].ID, MaxSessions: 1}); err != nil {
		t.Fatal(err)
	}
	h := lanGuard(New().Handler())
	for _, step := range []struct {
		session string
		status  int
	}{{"one", 200}, {"two", 429}, {"one", 200}} {
		w := sessionReq(h, secrets[0], step.session, "hi")
		if w.Code != step.status {
			t.Fatalf("session %s: %d %s", step.session, w.Code, w.Body.String())
		}
	}
}
