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

// The child keeps its occupancy when a new authentication snapshot changes
// its policy. Cover both native-only middleware and a mixed chain's early path.
func TestNativeOccupancySurvivesBoundedSwitch(t *testing.T) {
	for _, kind := range []string{"native", "uncapped-child", "uncapped-chain", "mixed"} {
		t.Run(kind, func(t *testing.T) {
			fresh(t)
			s := New()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			parent := access.Identity{KeyID: "p", MaxConcurrency: 1}
			if kind == "mixed" {
				parent.MaxConcurrency = 0
				parent.Concurrency = &access.Concurrency{MaxConcurrency: 1}
			}
			old := access.Identity{KeyID: "c", MaxConcurrency: 1, Issuer: &parent}
			if kind == "uncapped-child" || kind == "uncapped-chain" {
				old.MaxConcurrency = 0
			}
			if kind == "uncapped-chain" {
				parent.MaxConcurrency = 0
			}
			newParent := access.Identity{KeyID: "p", MaxConcurrency: 1}
			current := access.Identity{KeyID: "c", Concurrency: &access.Concurrency{MaxConcurrency: 1}, Issuer: &newParent}
			entered, leave, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			mux := &routeMux{ServeMux: http.NewServeMux()}
			mux.HandleFunc("POST /v1/responses", func(w http.ResponseWriter, r *http.Request) {
				if _, err := keySlot(r.Context()); err != nil {
					return
				}
				if r.URL.Query().Get("old") == "1" {
					close(entered)
					select {
					case <-leave:
					case <-ctx.Done():
						return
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
			go func() { defer close(done); send(old, "?old=1") }()
			defer func() { cancel(); <-done }()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("old request did not start")
			}
			if code := send(current, ""); code != 429 {
				t.Fatalf("old native request omitted from zero-queue cap: %d", code)
			}
			if lane := s.KeyLanes()["p"]; lane.Waiting != 0 {
				t.Fatalf("new request entered parent queue: %+v", lane)
			}
			close(leave)
			<-done
			if code := send(current, ""); code != 204 {
				t.Fatalf("old native occupancy not released: %d", code)
			}
		})
	}
}

// Native requests waiting at a parent count before they own a child slot.
// New bounded waiters share the remaining allowance, timeout, and release it.
func TestNativeParentWaitCountsAcrossPolicySwitch(t *testing.T) {
	fresh(t)
	s := New()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	release, _, err := s.keyLanes.take(ctx, keyLane("p"), 1, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	parent := access.Identity{KeyID: "p", MaxConcurrency: 1}
	old := access.Identity{KeyID: "c", MaxConcurrency: 1, Issuer: &parent}
	current := access.Identity{KeyID: "c", Concurrency: &access.Concurrency{MaxConcurrency: 1, QueueLimit: 1, QueueWait: 1}, Issuer: &parent}
	mux := &routeMux{ServeMux: http.NewServeMux()}
	mux.HandleFunc("POST /v1/responses", func(w http.ResponseWriter, r *http.Request) {
		if _, err := keySlot(r.Context()); err != nil {
			return
		}
		w.WriteHeader(204)
	})
	h := s.callerLimited(mux, s.keySlots(mux, mux))
	send := func(ctx context.Context, who access.Identity) *httptest.ResponseRecorder {
		r := httptest.NewRequestWithContext(access.WithIdentity(ctx, who), "POST", "/v1/responses", nil)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	oldCtx, stop := context.WithCancel(ctx)
	oldDone := make(chan struct{})
	go func() { defer close(oldDone); send(oldCtx, old) }()
	defer func() { stop(); <-oldDone }()
	within(t, "native child waiting at parent", func() bool { return s.KeyLanes()["p"].Waiting == 1 })
	// No child execution slot yet; the pending native call must still count.
	if s.KeyLanes()["c"].Busy != 0 {
		t.Fatal("native child already took a slot")
	}
	newCtx, stopNew := context.WithCancel(ctx)
	newDone := make(chan struct{})
	var result *httptest.ResponseRecorder
	go func() { defer close(newDone); result = send(newCtx, current) }()
	defer func() { stopNew(); <-newDone }()
	within(t, "one bounded request shares remaining allowance", func() bool { return s.KeyLanes()["p"].Waiting == 2 })
	if w := send(ctx, current); w.Code != 429 {
		t.Fatalf("old native wait omitted from occupancy: %d", w.Code)
	}
	select {
	case <-newDone:
	case <-ctx.Done():
		t.Fatal("bounded parent wait did not expire")
	}
	if result.Code != 429 || !strings.Contains(result.Body.String(), errQueueWait.Error()) {
		t.Fatalf("bounded wait: %d %s", result.Code, result.Body)
	}
	if lane := s.KeyLanes()["p"]; lane.Waiting != 1 {
		t.Fatalf("timed-out waiter leaked: %+v", lane)
	}
	stop()
	<-oldDone
	release()
	if w := send(ctx, current); w.Code != 204 {
		t.Fatalf("native cancellation leaked occupancy: %d", w.Code)
	}
}
