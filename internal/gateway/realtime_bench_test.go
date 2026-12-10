package gateway

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// Local WebSocket round trips through the real frame forwarder. The peer
// discards replies, so allocations mainly describe gateway frame buffering.
func BenchmarkRealtimeFrame(b *testing.B) {
	for _, size := range []int{1 << 10, 64 << 10, 16 << 20} {
		b.Run(fmt.Sprintf("%dKiB", size>>10), func(b *testing.B) {
			done := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				defer close(done)
				progress := &socketReadProgress{}
				c, err := websocket.Accept(socketProgressWriter{w, progress}, r, nil)
				if err != nil {
					return
				}
				defer c.CloseNow()
				c.SetReadLimit(realtimeReadLimit)
				rs := &realtimeSession{s: &Server{}, clientProgress: progress}
				rs.copy(r.Context(), c, c, true)
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
			if err != nil {
				b.Fatal(err)
			}
			defer func() { c.CloseNow(); <-done }()
			c.SetReadLimit(realtimeReadLimit)
			payload := make([]byte, size)
			call := func() {
				if err := c.Write(ctx, websocket.MessageBinary, payload); err != nil {
					b.Fatal(err)
				}
				_, rd, err := c.Reader(ctx)
				if err != nil {
					b.Fatal(err)
				}
				n, err := io.Copy(io.Discard, rd)
				if err != nil || n != int64(size) {
					b.Fatalf("reply %d: %v", n, err)
				}
			}
			call()
			runtime.GC()
			var mem runtime.MemStats
			runtime.ReadMemStats(&mem)
			base, peak := mem.HeapInuse, mem.HeapInuse
			stop, sampled := make(chan struct{}), make(chan struct{})
			go func() {
				defer close(sampled)
				tick := time.NewTicker(2 * time.Millisecond)
				defer tick.Stop()
				for {
					select {
					case <-tick.C:
						runtime.ReadMemStats(&mem)
						peak = max(peak, mem.HeapInuse)
					case <-stop:
						return
					}
				}
			}()
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				call()
			}
			b.StopTimer()
			close(stop)
			<-sampled
			b.ReportMetric(float64(peak-base)/(1<<20), "heap-peak-delta-MiB")
		})
	}
}
