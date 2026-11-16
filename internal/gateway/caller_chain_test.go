package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/yetone/magpie/internal/access"
)

// A bounded child counts requests waiting at its native parent too. No body
// is read before rejection; cancellation frees admission for the next call.
func TestBoundedChildCountsParentWait(t *testing.T) {
	fresh(t)
	s := New()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	release, _, err := s.keyLanes.take(ctx, keyLane("parent"), 1, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	parent := access.Identity{KeyID: "parent", MaxConcurrency: 1}
	child := access.Identity{KeyID: "child", Concurrency: &access.Concurrency{MaxConcurrency: 1}, Issuer: &parent}
	mux := &routeMux{ServeMux: http.NewServeMux()}
	mux.HandleFunc("POST /v1/responses", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) })
	h := s.callerLimited(mux, s.keySlots(mux, mux))
	send := func(ctx context.Context, who access.Identity) *httptest.ResponseRecorder {
		body := &aliasReadBody{Reader: strings.NewReader(`{"input":"unread"}`)}
		r := httptest.NewRequestWithContext(access.WithIdentity(ctx, who), "POST", "/v1/responses", body)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if body.read != 0 {
			t.Errorf("read %d bytes while waiting/rejecting", body.read)
		}
		return w
	}
	waiting, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); send(waiting, child) }()
	defer func() { stop(); <-done }()
	within(t, "first child waits at parent", func() bool { return s.KeyLanes()["parent"].Waiting == 1 })
	for range 2 {
		w := send(ctx, child)
		if w.Code != 429 || w.Header().Get("Retry-After") != "1" {
			t.Fatalf("excess child: %d %s", w.Code, w.Body)
		}
	}
	// An unrelated key remains usable while this parent is occupied.
	other := child
	other.KeyID = "other"
	other.Issuer = nil
	if w := send(ctx, other); w.Code != 204 {
		t.Fatalf("other caller: %d", w.Code)
	}
	stop()
	<-done
	release()
	if w := send(ctx, child); w.Code != 204 {
		t.Fatalf("permit not released: %d %s", w.Code, w.Body)
	}
}

// QueueWait covers the whole chain, not only a wait reached after the parent.
func TestBoundedChildTimeoutAtNativeParent(t *testing.T) {
	fresh(t)
	s := New()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	wantDeadline, _ := ctx.Deadline()
	release, _, err := s.keyLanes.take(ctx, keyLane("parent"), 1, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	parent := access.Identity{KeyID: "parent", MaxConcurrency: 1}
	child := access.Identity{KeyID: "child", Concurrency: &access.Concurrency{MaxConcurrency: 1, QueueLimit: 1, QueueWait: 1}, Issuer: &parent}
	mux := &routeMux{ServeMux: http.NewServeMux()}
	mux.HandleFunc("POST /v1/responses", func(w http.ResponseWriter, r *http.Request) {
		if r.Context().Err() != nil {
			t.Error("forwarded a canceled admission context")
		}
		if deadline, ok := r.Context().Deadline(); !ok || !deadline.Equal(wantDeadline) {
			t.Error("queue deadline leaked into forwarding")
		}
		w.WriteHeader(204)
	})
	h := s.callerLimited(mux, s.keySlots(mux, mux))
	send := func() *httptest.ResponseRecorder {
		r := httptest.NewRequestWithContext(access.WithIdentity(ctx, child), "POST", "/v1/responses", nil)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	done := make(chan *httptest.ResponseRecorder, 2)
	for range 2 {
		go func() { done <- send() }()
	}
	within(t, "two child requests wait at parent", func() bool { return s.KeyLanes()["parent"].Waiting == 2 })
	if w := send(); w.Code != 429 {
		t.Fatalf("full child queue: %d", w.Code)
	}
	for range 2 {
		select {
		case w := <-done:
			if w.Code != 429 || !strings.Contains(w.Body.String(), errQueueWait.Error()) {
				t.Errorf("parent wait: %d %s", w.Code, w.Body)
			}
		case <-ctx.Done():
			t.Fatal("child wait never timed out")
		}
	}
	if lane := s.KeyLanes()["parent"]; lane.Waiting != 0 || lane.Busy != 1 {
		t.Fatalf("parent waiter leaked: %+v", lane)
	}
	release()
	if w := send(); w.Code != 204 {
		t.Fatalf("timed-out admission leaked: %d %s", w.Code, w.Body)
	}
}

// A rejected child must roll back the parent's occupancy reservation too.
func TestBoundedChainRefusalReleasesParentAdmission(t *testing.T) {
	fresh(t)
	s := New()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	parent := access.Identity{KeyID: "parent", Concurrency: &access.Concurrency{MaxConcurrency: 2}}
	child := access.Identity{KeyID: "child", Concurrency: &access.Concurrency{MaxConcurrency: 1}, Issuer: &parent}
	entered, leave, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	mux := &routeMux{ServeMux: http.NewServeMux()}
	mux.HandleFunc("POST /v1/responses", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("hold") == "1" {
			close(entered)
			select {
			case <-leave:
			case <-ctx.Done():
			}
		}
		w.WriteHeader(204)
	})
	h := s.callerLimited(mux, s.keySlots(mux, mux))
	send := func(who access.Identity, query string) int {
		r := httptest.NewRequestWithContext(access.WithIdentity(ctx, who), "POST", "/v1/responses"+query, nil)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}
	go func() { defer close(done); send(child, "?hold=1") }()
	defer func() { close(leave); <-done }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("first child did not start")
	}
	if code := send(child, ""); code != 429 {
		t.Fatalf("busy child: %d", code)
	}
	sibling := child
	sibling.KeyID = "sibling"
	if code := send(sibling, ""); code != 204 {
		t.Fatalf("rejected child kept parent admission: %d", code)
	}
}
