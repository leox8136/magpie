package gateway

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/yetone/magpie/internal/access"
)

func TestChatPageMounted(t *testing.T) {
	s := New()
	h := MountBasePath("/magpie", http.HandlerFunc(s.chatPage), false)
	for _, path := range []string{ChatPagePath, ChatPagePath + "/" + chatDemoMain, ChatPagePath + "/magpie.js"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/magpie"+path, nil))
		if path == ChatPagePath && w.Header().Get("Location") != "/magpie"+ChatPagePath+"/" {
			t.Errorf("redirect escapes mount: %s", w.Header().Get("Location"))
		}
		if path != ChatPagePath && w.Code != http.StatusOK {
			t.Fatalf("asset %s: %d", path, w.Code)
		}
		if bytes.Contains(w.Body.Bytes(), []byte(`location.origin+"/deepseek-chat"`)) {
			t.Error("bundle API base escapes mount")
		}
		if bytes.Contains(w.Body.Bytes(), []byte(`Path=/deepseek-chat`)) {
			t.Error("model cookie escapes mount")
		}
	}
}

type aliasReadBody struct {
	io.Reader
	read int
}

func (b *aliasReadBody) Read(p []byte) (int, error) {
	n, e := b.Reader.Read(p)
	b.read += n
	return n, e
}
func (b *aliasReadBody) Close() error { return nil }
func TestAliasRejectedBeforeBodyRead(t *testing.T) {
	fresh(t)
	secret := access.Prefix + "review-alias"
	if err := access.Restore([]access.Key{{ID: "review", Name: "Review", Secret: secret, Aliases: map[string]string{"alias": "p/m"}, Concurrency: &access.Concurrency{MaxConcurrency: 1}}}); err != nil {
		t.Fatal(err)
	}
	s := New()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	release, _, err := s.keyLanes.takeQueue(ctx, keyLane("review"), 1, 0, 0, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	b := &aliasReadBody{Reader: strings.NewReader(`{"model":"p/m","input":"` + strings.Repeat("x", 4<<20) + `"}`)}
	r := httptest.NewRequest("POST", "http://localhost/v1/responses", b).WithContext(ctx)
	r.RemoteAddr = "127.0.0.1:1234"
	r.Header.Set("Authorization", "Bearer "+secret)
	w := httptest.NewRecorder()
	s.Front().ServeHTTP(w, r)
	if w.Code != 429 {
		t.Fatalf("expected occupied lane rejection: %d %s", w.Code, w.Body)
	}
	if b.read != 0 {
		t.Errorf("rejected caller read %d body bytes before admission", b.read)
	}
}

func TestSocketModelAlias(t *testing.T) {
	fresh(t)
	secret := access.Prefix + "review-socket"
	if err := access.Restore([]access.Key{{ID: "alias", Name: "Alias", Secret: secret, Aliases: map[string]string{"friendly": "fake/m1"}}}); err != nil {
		t.Fatal(err)
	}
	u := &respUp{}
	sockUp(t, u)
	s, ts := sockServer(t)
	body := `{"model":"friendly","input":"hi","stream":true,"store":false}`
	req := httptest.NewRequest("POST", "http://localhost/v1/responses", strings.NewReader(body))
	req.RemoteAddr = "127.0.0.1:1234"
	req.Header.Set("Authorization", "Bearer "+secret)
	w := httptest.NewRecorder()
	s.Front().ServeHTTP(w, req)
	if w.Code != 200 {
		t.Fatalf("HTTP alias control: %d %s", w.Code, w.Body)
	}
	c, _, err := dialSock(t, ts, "/v1/responses", http.Header{"Authorization": []string{"Bearer " + secret}})
	if err != nil {
		t.Fatal(err)
	}
	got := c.turn(`{"type":"response.create","model":"friendly","input":"hi","store":false}`)
	if last(got).Get("type").String() != "response.completed" {
		t.Errorf("HTTP alias works but socket fails: %s", last(got).Raw)
	}
}

// An authenticated request keeps its policy snapshot while an administrator
// changes the parent and child from bounded/native to native/bounded.
func TestMixedCallerPolicyTransition(t *testing.T) {
	s := New()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	parentOld := access.Identity{KeyID: "p", Concurrency: &access.Concurrency{MaxConcurrency: 1}}
	old := access.Identity{KeyID: "c", MaxConcurrency: 1, Issuer: &parentOld}
	parentNew := access.Identity{KeyID: "p", MaxConcurrency: 1}
	// The old native child now counts toward occupancy too. One queue slot
	// allows this new request to wait while we test the acquisition order.
	current := access.Identity{KeyID: "c", Concurrency: &access.Concurrency{MaxConcurrency: 1, QueueLimit: 1}, Issuer: &parentNew}
	entered, proceed := make(chan struct{}), make(chan struct{})
	mux := &routeMux{ServeMux: http.NewServeMux()}
	mux.HandleFunc("POST /v1/responses", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("old") == "1" {
			close(entered)
			select {
			case <-proceed:
			case <-r.Context().Done():
				return
			}
		}
		if _, err := keySlot(r.Context()); err != nil {
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	h := s.callerLimited(mux, s.keySlots(mux, mux))
	done := make(chan int, 2)
	send := func(who access.Identity, query string) {
		go func() {
			r := httptest.NewRequestWithContext(access.WithIdentity(ctx, who), "POST", "/v1/responses"+query, nil)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			done <- w.Code
		}()
	}
	send(old, "?old=1")
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("first request did not enter")
	}
	send(current, "")
	within(t, "new policy waits for parent", func() bool { return s.KeyLanes()["p"].Waiting == 1 })
	close(proceed)
	for range 2 {
		select {
		case code := <-done:
			if code != 204 {
				t.Errorf("status %d", code)
			}
		case <-ctx.Done():
			t.Fatal("mixed policies deadlocked")
		}
	}
	for id, lane := range s.KeyLanes() {
		if lane.Busy != 0 || lane.Waiting != 0 {
			t.Errorf("%s leaked: %+v", id, lane)
		}
	}
}

func TestAliasBodyLimitsAndReuse(t *testing.T) {
	body := `{"model":"friendly","input":"hello"}`
	real := `p/m`
	who := access.Identity{KeyID: "alias", Aliases: map[string]string{"friendly": real}}
	want := rewriteModel([]byte(body), real)
	for _, compressed := range []bool{false, true} {
		for _, limit := range []int64{int64(len(body)), int64(len(body) - 1)} {
			var wire bytes.Buffer
			if compressed {
				z := gzip.NewWriter(&wire)
				z.Write([]byte(body))
				z.Close()
			} else {
				wire.WriteString(body)
			}
			s := New()
			s.requestLimits.body = limit
			r := httptest.NewRequest("POST", "/v1/responses", &wire)
			// Compressed wire length can exceed the decoded limit even for tiny bodies.
			r.ContentLength = -1
			r = r.WithContext(access.WithIdentity(r.Context(), who))
			if compressed {
				r.Header.Set("Content-Encoding", "gzip")
			}
			w := httptest.NewRecorder()
			called := false
			s.aliasBodies(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called = true
				got, _, err := readBoundedRequestBody(w, r, s.requestLimits)
				if err != nil || !bytes.Equal(got, want) {
					t.Errorf("body %q: %v", got, err)
				}
				if r.Header.Get("Content-Encoding") != "" || r.ContentLength != int64(len(want)) {
					t.Error("rewritten metadata")
				}
			})).ServeHTTP(w, r)
			if limit < int64(len(body)) {
				if called || w.Code != 413 {
					t.Errorf("oversize reached handler: %d", w.Code)
				}
			} else if !called {
				t.Errorf("valid body refused: %d %s", w.Code, w.Body)
			}
		}
	}
	// A growing alias is checked against the decoded limit before replacement.
	who.Aliases["friendly"] = strings.Repeat("x", 100)
	s := New()
	s.requestLimits.body = 64
	r := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(body))
	r = r.WithContext(access.WithIdentity(r.Context(), who))
	w := httptest.NewRecorder()
	s.aliasBodies(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("oversize alias reached handler") })).ServeHTTP(w, r)
	if w.Code != 413 {
		t.Fatalf("growing alias: %d", w.Code)
	}
}

func TestAliasBodyWaitsForMemoryAdmission(t *testing.T) {
	was, wasWait := bodyRoom, bodyRoomWait
	room := roomOf(2 << 20)
	bodyRoom, bodyRoomWait = room, 20*time.Millisecond
	defer func() { bodyRoom, bodyRoomWait = was, wasWait }()
	occupied, end := context.WithCancel(context.Background())
	defer end()
	if err := room.take(occupied, 2<<20); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	body := `{"model":"friendly","input":"` + strings.Repeat("x", 2<<20) + `"}`
	b := &aliasReadBody{Reader: strings.NewReader(body)}
	r := httptest.NewRequestWithContext(access.WithIdentity(ctx, access.Identity{KeyID: "alias", Aliases: map[string]string{"friendly": "p/m"}}), "POST", "/v1/responses", b)
	r.ContentLength = int64(len(body))
	w := httptest.NewRecorder()
	New().aliasBodies(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("occupied memory admitted body") })).ServeHTTP(w, r)
	if w.Code != 503 || b.read != 0 {
		t.Fatalf("status %d, read %d bytes", w.Code, b.read)
	}
}

func TestMixedCallerCancellationReleasesParent(t *testing.T) {
	s := New()
	occupied, end := context.WithCancel(context.Background())
	defer end()
	release, _, err := s.keyLanes.take(occupied, keyLane("c"), 1, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	parent := access.Identity{KeyID: "p", Concurrency: &access.Concurrency{MaxConcurrency: 1}}
	child := access.Identity{KeyID: "c", MaxConcurrency: 1, Issuer: &parent}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	mux := &routeMux{ServeMux: http.NewServeMux()}
	mux.HandleFunc("POST /v1/responses", func(http.ResponseWriter, *http.Request) { t.Error("cancelled caller reached handler") })
	go func() {
		defer close(done)
		r := httptest.NewRequestWithContext(access.WithIdentity(ctx, child), "POST", "/v1/responses", nil)
		s.callerLimited(mux, s.keySlots(mux, mux)).ServeHTTP(httptest.NewRecorder(), r)
	}()
	within(t, "mixed caller waits at child", func() bool { return s.KeyLanes()["c"].Waiting == 1 })
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("cancelled mixed caller did not return")
	}
	if lane := s.KeyLanes()["p"]; lane.Busy != 0 || lane.Waiting != 0 {
		t.Fatalf("parent leaked: %+v", lane)
	}
	if lane := s.KeyLanes()["c"]; lane.Busy != 1 || lane.Waiting != 0 {
		t.Fatalf("child waiter leaked: %+v", lane)
	}
}

// Replacing a decoded body still closes the network body, and both readers see
// the current replacement rather than the superseded buffer.
func TestAliasBodyReplacementClosesOriginal(t *testing.T) {
	original := &aliasCloseBody{Reader: strings.NewReader(`{"model":"friendly"}`)}
	r := httptest.NewRequest("POST", "/v1/responses", original)
	keepRequestBody(r, []byte(`{"model":"p/m"}`))
	keepRequestBody(r, []byte(`{"model":"p/n"}`))
	got, err := io.ReadAll(r.Body)
	if err != nil || string(got) != `{"model":"p/n"}` {
		t.Fatalf("body %q: %v", got, err)
	}
	replay, err := r.GetBody()
	if err != nil {
		t.Fatal(err)
	}
	got, err = io.ReadAll(replay)
	replay.Close()
	if err != nil || string(got) != `{"model":"p/n"}` {
		t.Fatalf("replay %q: %v", got, err)
	}
	if original.closed != 0 {
		t.Fatal("replay closed network body")
	}
	if err := r.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if original.closed != 1 {
		t.Fatalf("network body closed %d times", original.closed)
	}
}

type aliasCloseBody struct {
	io.Reader
	closed int
}

func (b *aliasCloseBody) Close() error { b.closed++; return nil }

func TestAliasNoncanonicalModelGrowth(t *testing.T) {
	// The JSON decoder accepts case-insensitive field names. Canonicalizing one
	// adds a field; its key and comma must count toward the body limit too.
	body := `{"Model":"friendly","input":"<>&"} `
	want := `{"Model":"friendly","input":"<>&","model":"p/m"} `
	who := access.Identity{KeyID: "alias", Aliases: map[string]string{"friendly": "p/m"}}
	for _, limit := range []int64{int64(len(want)), int64(len(want) - 1)} {
		s := New()
		s.requestLimits.body = limit
		r := httptest.NewRequestWithContext(access.WithIdentity(context.Background(), who), "POST", "/v1/responses", strings.NewReader(body))
		w := httptest.NewRecorder()
		s.aliasBodies(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			got, _, err := readBoundedRequestBody(w, r, s.requestLimits)
			if err != nil || string(got) != want {
				t.Errorf("body %q: %v", got, err)
			}
			w.WriteHeader(204)
		})).ServeHTTP(w, r)
		status := 204
		if limit < int64(len(want)) {
			status = 413
		}
		if w.Code != status {
			t.Errorf("limit %d: status %d, want %d", limit, w.Code, status)
		}
	}
}
