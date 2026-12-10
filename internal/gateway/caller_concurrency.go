package gateway

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/yetone/magpie/internal/access"
	"github.com/yetone/magpie/internal/usage"
)

// callerSlotsHeld marks requests whose complete parent/child chain was taken
// by early bounded admission; native keySlots must not take it a second time.
type callerSlotsHeld struct{}

// Caller admission precedes budget reservation and body reads. If either key
// has a bounded policy, take the whole applicable chain here, parent first.
// Pure native policies use the same order in keyHold, with their lazy keepalive.
func (s *Server) callerLimited(mux *routeMux, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		who := access.Caller(r.Context())
		bounded := who.Concurrency != nil || who.Issuer != nil && who.Issuer.Concurrency != nil
		if who.KeyID == "" || !bounded || r.Method != http.MethodPost && !realtimeUpgrade(r) || r.URL.Path == accountingPath+"/retry" || strings.HasPrefix(r.URL.Path, "/_magpie/") {
			next.ServeHTTP(w, r)
			return
		}
		native := keySlotFor(mux, r) != 0
		var releases []func()
		defer func() {
			for i := len(releases) - 1; i >= 0; i-- {
				releases[i]()
			}
		}()
		type admission struct {
			key          *access.Identity
			policy       *access.Concurrency
			limit, queue int
		}
		var chain []admission
		var timeout time.Duration
		var timeoutOwner admission
		for _, key := range []*access.Identity{who.Issuer, &who} {
			if key == nil {
				continue
			}
			policy, err := key.Concurrency.Valid()
			if err != nil {
				writeError(w, protoOfPath(r.URL.Path), 503, "this key's concurrency policy is invalid")
				return
			}
			if policy == nil && !native {
				continue
			}
			a := admission{key: key, policy: policy, limit: key.MaxConcurrency}
			if policy != nil {
				a.limit, a.queue = policy.MaxConcurrency, policy.QueueLimit
				wait := time.Duration(policy.QueueWait) * time.Second
				if wait > 0 && (timeout == 0 || wait < timeout) {
					timeout, timeoutOwner = wait, a
				}
			}
			chain = append(chain, a)
		}
		reject := func(a admission, err error) {
			if r.Context().Err() != nil {
				return
			}
			msg := fmt.Sprintf("gateway key %q is at its concurrency limit (%d active, at most %d waiting): %v", a.key.KeyName, a.limit, a.queue, err)
			w.Header().Set("Connection", "close")
			controller := http.NewResponseController(w)
			controller.SetReadDeadline(time.Now())
			if r.Body != nil {
				r.Body.Close()
			}
			controller.SetReadDeadline(time.Time{})
			w.Header().Set("Retry-After", "1")
			w.Header().Set("X-Should-Retry", "false")
			writeError(w, protoOfPath(r.URL.Path), 429, msg)
			c := callerOf(r)
			appendUsage(r, usage.Record{Time: time.Now(), Agent: c.agent, Via: c.via, Status: 429, Rejected: true, Error: msg, ErrType: "gateway_key_concurrency", Endpoint: r.URL.Path})
		}
		// Count both native and bounded occupancy before any execution queue. These
		// nonblocking permits count complete requests, including parent waits;
		// they never wait while holding another permit, so cannot form a cycle.
		for _, a := range chain {
			if r.Context().Err() != nil {
				return
			}
			capacity := 0 // native requests count without imposing a bounded cap
			if a.policy != nil {
				capacity = a.limit + a.queue
			}
			release, ok := s.callerAdmissions.tryTake(keyLane(a.key.KeyID), capacity)
			if !ok {
				reject(a, errQueueFull)
				return
			}
			releases = append(releases, release)
		}
		// The strictest bounded wait covers the entire chain, including a
		// native parent's otherwise unbounded queue. It ends before forwarding.
		waitCtx := r.Context()
		cancelWait := func() {}
		if timeout > 0 {
			waitCtx, cancelWait = context.WithTimeout(waitCtx, timeout)
		}
		defer cancelWait()
		for _, a := range chain {
			if a.policy == nil && a.limit <= 0 {
				continue
			}
			if waitCtx.Err() != nil {
				if r.Context().Err() == nil {
					reject(timeoutOwner, errQueueWait)
				}
				return
			}
			endPhase := notePhase(r.Context(), "caller")
			release, _, err := s.keyLanes.takeQueue(waitCtx, keyLane(a.key.KeyID), a.limit, a.queue, 0, a.policy != nil, nil)
			endPhase()
			if err != nil {
				if errors.Is(err, context.DeadlineExceeded) && r.Context().Err() == nil {
					a, err = timeoutOwner, errQueueWait
				}
				reject(a, err)
				return
			}
			releases = append(releases, release)
		}
		cancelWait()

		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), callerSlotsHeld{}, true)))
	})
}
