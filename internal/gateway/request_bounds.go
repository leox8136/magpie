package gateway

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/yetone/magpie/internal/proc"
	"github.com/yetone/magpie/internal/provider"
)

// Bound a single body and its read time without limiting how long a client
// may wait for a provider slot or how many streams a team gateway may serve.
//
// The limit is on the decoded body. Codex sends the whole conversation on
// every turn, its screenshots inline as base64, and zstd-compressed to a
// ChatGPT account, which magpie compresses again on the way out: a long
// session that read many images went past 128 MB decoded and got magpie's
// 413 on every retry, while the same turn is a fraction of that on the
// wire (NeoPengZhile, #1422). 512 MB leaves such a session room and still
// bounds what one request may hold in memory.
const (
	defaultBodyLimit   = 512 << 20
	defaultBodyTimeout = 60 * time.Second
)

// codexBodyMost bounds codexBodyLimit on any machine.
const codexBodyMost = 2 << 30

// codexBodyLimit is the decoded limit of a turn on Codex's own backend
// path (CodexPath, the relay, its WebSocket): a sixteenth of what
// magpie's processes may use (bodyRoomSize's memory), defaultBodyLimit at
// least and codexBodyMost at most. Codex keeps every image it generated
// in the conversation, a ~3 MB PNG as ~4 MB of base64 each, and over
// HTTP sends the conversation whole every turn: a session that generated
// and revised images for a while went past 512 MB and got magpie's 413,
// while Codex signed in to OpenAI directly kept going (dallascao on
// Discord). One of Codex's own models is sent on to its sign-in as it
// came, at about four times the body's size in Go heap at its peak; a
// turn for a magpie model is translated, at several times that, and keeps
// defaultBodyLimit (codexBackend). The bound still holds a zstd bomb: no
// body decodes past it.
func codexBodyLimit() int64 {
	codexLimit.Lock()
	defer codexLimit.Unlock()
	if codexLimit.goos != memGOOS || codexLimit.root != memRoot || codexLimit.n == 0 {
		limit, _ := memLimit(memGOOS, memRoot)
		if limit <= 0 && memOwn() {
			limit = proc.MemTotal()
		}
		codexLimit.goos, codexLimit.root = memGOOS, memRoot
		codexLimit.n = min(max(limit/16, defaultBodyLimit), codexBodyMost)
	}
	return codexLimit.n
}

// codexLimit is codexBodyLimit as last read, for the memory it was read
// from (memGOOS and memRoot change only in tests).
var codexLimit struct {
	sync.Mutex
	goos, root string
	n          int64
}

// codexLimitOf is the decoded limit of a request on Codex's own path to
// s: its requestLimits' when set (a test's), else codexBodyLimit.
func (s *Server) codexLimitOf() int64 {
	if s.requestLimits.body > 0 {
		return s.requestLimits.body
	}
	return codexBodyLimit()
}

// bodyLimitOf is s's decoded limit for every other request.
func (s *Server) bodyLimitOf() int64 {
	if s.requestLimits.body > 0 {
		return s.requestLimits.body
	}
	return defaultBodyLimit
}

type requestLimits struct {
	body        int64
	readTimeout time.Duration
}

func (s *Server) requestBody(w http.ResponseWriter, r *http.Request, from provider.Protocol) ([]byte, bool) {
	return s.readRequestBody(w, r, from, 0)
}

func (s *Server) readRequestBody(w http.ResponseWriter, r *http.Request, from provider.Protocol, limit int64) ([]byte, bool) {
	limits := s.requestLimits
	if limit > 0 {
		limits.body = limit
	}
	body, status, err := readBoundedRequestBody(w, r, limits)
	if err != nil {
		writeError(w, from, status, err.Error())
		return nil, false
	}
	holdBody(r.Context(), body)
	return body, true
}

// idleBody renews the socket deadline on wire bytes, including reads made by
// decoder initialization. Decompressed output must not keep a stalled socket alive.
type idleBody struct {
	io.ReadCloser
	controller *http.ResponseController
	idle       time.Duration
}

func (b *idleBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		if e := b.controller.SetReadDeadline(time.Now().Add(b.idle)); e != nil && !errors.Is(e, http.ErrNotSupported) {
			return n, e
		}
	}
	return n, err
}

// errBodyEncoding is a Content-Encoding magpie can't decode.
var errBodyEncoding = errors.New("unsupported Content-Encoding")

// decodedBody reads r.Body through its Content-Encoding: Codex sends its
// bodies zstd, to the ChatGPT backend path and to a custom provider's
// /v1/responses alike (#1223), and other clients gzip. The header is
// dropped once decoded, so nothing after this sees or forwards it.
func decodedBody(r *http.Request) (io.ReadCloser, error) {
	var rd io.ReadCloser = io.NopCloser(r.Body)
	switch enc := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding"))); enc {
	case "", "identity":
	case "zstd":
		d := bodyDecoders.Get().(*zstd.Decoder)
		if err := d.Reset(r.Body); err != nil {
			d.Reset(nil)
			bodyDecoders.Put(d)
			return nil, err
		}
		rd = &pooledZstd{d}
	case "dcz":
		// against a body another magpie sent before (remote_dict.go),
		// only one keptBodyRequests found for this request
		dict := dictOf(r.Context())
		if dict == nil {
			return nil, fmt.Errorf("%w: magpie can't read a %q body; send it as identity, gzip or zstd", errBodyEncoding, enc)
		}
		d, err := dczReader(r.Body, dict)
		if err != nil {
			return nil, err
		}
		rd = d
	case "gzip", "x-gzip":
		g, err := gzip.NewReader(r.Body)
		if err != nil {
			return nil, fmt.Errorf("request body is not gzip: %w", err)
		}
		rd = g
	default:
		return nil, fmt.Errorf("%w: magpie can't read a %q body; send it as identity, gzip or zstd", errBodyEncoding, enc)
	}
	r.Header.Del("Content-Encoding")
	return rd, nil
}

// bodyDecoders keeps zstd decoders between requests' bodies. One made for
// each body (concurrent, the package's default) allocated its window and
// block buffers again every time: 1.7 GB of 9.8 GB allocated in 10 minutes
// of three Codex sessions' turns (procmem heap profile). One decodes in
// step with its reader, as the body is read through to its end anyway, and
// is let go with the pool's other idle ones by the garbage collector.
var bodyDecoders = sync.Pool{New: func() any {
	d, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(defaultBodyLimit))
	if err != nil {
		panic(err) // only for options it doesn't know
	}
	return d
}}

// pooledZstd is a body read through a pooled decoder, which goes back to
// the pool at Close; a read after it can't reach the decoder.
type pooledZstd struct{ d *zstd.Decoder }

func (z *pooledZstd) Read(p []byte) (int, error) {
	if z.d == nil {
		return 0, net.ErrClosed
	}
	return z.d.Read(p)
}

func (z *pooledZstd) Close() error {
	if z.d != nil {
		z.d.Reset(nil)
		bodyDecoders.Put(z.d)
		z.d = nil
	}
	return nil
}

// decodedRequestBody keeps the one decoded buffer for budget inspection and
// the route that forwards it. Replacing r.Body deliberately discards this cache.
// It belongs to this request only, and still closes the original network body.
type decodedRequestBody struct {
	*bytes.Reader
	data     []byte
	original io.Closer
}

func (b *decodedRequestBody) Close() error { return b.original.Close() }

// keepRequestBody shares a prepared body with downstream readers and budgets.
func keepRequestBody(r *http.Request, body []byte) {
	// Keep only the original closer, not each superseded decoded buffer.
	// Aliases and history expansion can replace this body more than once.
	original := io.Closer(r.Body)
	if previous, ok := r.Body.(*decodedRequestBody); ok {
		original = previous.original
	}
	r.Body = &decodedRequestBody{Reader: bytes.NewReader(body), data: body, original: original}
	r.ContentLength = int64(len(body))
	r.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(body)), nil }
	r.Header.Set("Content-Length", strconv.Itoa(len(body)))
	r.Header.Del("Content-Encoding")
}

// readBoundedRequestBody reads once, with decoded-size admission and limits.
func readBoundedRequestBody(w http.ResponseWriter, r *http.Request, limits requestLimits) ([]byte, int, error) {
	if limits.body <= 0 {
		limits.body = defaultBodyLimit
	}
	if kept, ok := r.Body.(*decodedRequestBody); ok {
		if int64(len(kept.data)) > limits.body {
			return nil, http.StatusRequestEntityTooLarge, overLimit(limits.body)
		}
		return kept.data, 0, nil
	}
	controller := http.NewResponseController(w)
	reject := func(status int, err error) ([]byte, int, error) {
		// Do not let net/http drain a rejected body from a stalled client.
		w.Header().Set("Connection", "close")
		controller.SetReadDeadline(time.Now())
		if r.Body != nil {
			r.Body.Close()
		}
		controller.SetReadDeadline(time.Time{})
		return nil, status, err
	}
	if limits.readTimeout <= 0 {
		limits.readTimeout = defaultBodyTimeout
	}
	if r.ContentLength > limits.body {
		return reject(http.StatusRequestEntityTooLarge, overLimit(limits.body))
	}
	// Only an identity body's declared length describes decoded memory. Others
	// acquire room as their output buffer grows, before allocating it.
	encoding := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding")))
	if (encoding == "" || encoding == "identity") && r.ContentLength > 0 {
		if err := bodyRoom.take(bodyRoomContext(r.Context()), r.ContentLength); err != nil {
			return reject(http.StatusServiceUnavailable, err)
		}
	}
	if err := controller.SetReadDeadline(time.Now().Add(limits.readTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return reject(http.StatusInternalServerError, errors.New("could not set request body deadline"))
	}
	defer controller.SetReadDeadline(time.Time{})
	readFailure := func(err error) ([]byte, int, error) {
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			return reject(http.StatusRequestTimeout, errors.New("request body read timed out"))
		}
		return reject(http.StatusBadRequest, err)
	}
	// the wire length is the body's length only when it is sent as it is
	declared := r.ContentLength
	if enc := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding"))); enc != "" && enc != "identity" {
		declared = -1
	}
	original := r.Body
	r.Body = &idleBody{original, controller, limits.readTimeout}
	defer func() {
		if _, ok := r.Body.(*decodedRequestBody); !ok {
			r.Body = original
		}
	}()
	rd, err := decodedBody(r)
	if errors.Is(err, errBodyEncoding) {
		return reject(http.StatusUnsupportedMediaType, err)
	}
	if err != nil {
		return readFailure(err)
	}
	defer rd.Close()
	// Limit decoded bytes as well.
	var body []byte
	if b, ok := original.(socketPostBody); ok && declared >= 0 {
		if int64(b.Len()) > limits.body {
			return reject(http.StatusRequestEntityTooLarge, overLimit(limits.body))
		}
		err = bodyRoom.grow(bodyRoomContext(r.Context()), int64(b.Len()))
		if err == nil {
			body = b.Next(b.Len())
		}
	} else {
		body, err = readSizedRoom(io.LimitReader(rd, limits.body+1), declared, limits.body+1, func(n int64) error { return bodyRoom.grow(bodyRoomContext(r.Context()), n) })
	}
	if int64(len(body)) > limits.body {
		return reject(http.StatusRequestEntityTooLarge, overLimit(limits.body))
	}
	if err != nil {
		var full *bodyGrowthFull
		if errors.As(err, &full) || errors.Is(err, context.Canceled) {
			return reject(http.StatusServiceUnavailable, err)
		}
		return readFailure(err)
	}
	body, status, err := admittedTextBody(r, body, limits.body)
	if err != nil {
		return reject(status, err)
	}
	reader := bytes.NewReader(body)
	if _, socket := original.(socketPostBody); socket {
		reader = bytes.NewReader(nil)
	}
	r.Body = &decodedRequestBody{Reader: reader, data: body, original: original}
	r.ContentLength = int64(len(body))
	return body, 0, nil
}

// sizedReadFirst is the most readSized sets aside before a byte has come:
// a client that says more than it sends makes magpie hold no more than
// this, or twice what it sent.
const sizedReadFirst = 1 << 20

// bodyChunkSize is the piece a body without a length it can be held to is
// read in; bodyChunksKept of them a read goes back to bodyChunks, so a
// rare huge body doesn't keep its size pooled.
const (
	bodyChunkSize  = 64 << 10
	bodyChunksKept = 64
)

var bodyChunks = sync.Pool{New: func() any { b := make([]byte, bodyChunkSize); return &b }}

// readChunked reads r to its end into pooled chunks, then copies them once
// into a slice of what came.
func readChunked(r io.Reader) ([]byte, error) {
	return readChunkedRoom(r, 0, nil)
}

// readChunkedRoom keeps upstream's pooled reading and admits every chunk
// before allocation. Room counts decoded capacity, with bodyRoomSize leaving
// headroom for the final contiguous copy and downstream transformations.
func readChunkedRoom(r io.Reader, most int64, reserve func(int64) error) ([]byte, error) {
	var first [32]*[]byte
	chunks := first[:0]
	defer func() {
		for i, c := range chunks {
			if i < bodyChunksKept {
				bodyChunks.Put(c)
			}
		}
	}()
	total := 0
	var err error
	var probe [1]byte
	for err == nil && (most <= 0 || int64(total) < most) {
		// Probe before admission so a body ending on a chunk boundary does
		// not need another chunk merely to discover EOF.
		var n int
		n, err = r.Read(probe[:])
		if n == 0 {
			continue
		}
		capacity := int64(len(chunks)+1) * bodyChunkSize
		if reserve != nil {
			if e := reserve(capacity); e != nil {
				return nil, e
			}
		}
		c := bodyChunks.Get().(*[]byte)
		chunks = append(chunks, c)
		(*c)[0] = probe[0]
		total++
		end := bodyChunkSize
		if most > 0 {
			end = min(end, 1+int(most-int64(total)))
		}
		for at := 1; at < end && err == nil; {
			n, err = r.Read((*c)[at:end])
			at += n
			total += n
		}
	}
	out := make([]byte, total)
	at := 0
	for _, c := range chunks {
		at += copy(out[at:], *c)
	}
	if err == io.EOF {
		err = nil
	}
	return out, err
}

// readSized reads r to its end into a slice of the body's own size: an
// agent sends its whole conversation, ~1 MB or more, on every turn
// (yg6888 on X: ~1 GB). A body declared at sizedReadFirst or less is read
// into a slice the size it declared. Any other (larger, or with no length
// it can be held to: Codex sends its turns zstd-encoded) is read into
// pooled chunks, which go back to the pool, and copied once into a slice
// of what came: io.ReadAll grew one slice and copied it at each step,
// ~3 times a 2 MB body allocated, and a doubling up to a large declared
// length 1.5 to 2.6 times. Content-Length is not trusted for the
// allocation: a body shorter than it said is held at what it sent, and
// one longer reads on, as io.ReadAll would. The error is io.ReadAll's:
// nil at io.EOF.
func readSized(r io.Reader, declared int64) ([]byte, error) {
	return readSizedRoom(r, declared, 0, nil)
}

// readSizedRoom reserves buffer capacity before allocating it. An unknown
// decoded size grows in steps; it never waits while holding a partial body,
// since several such readers could otherwise wait for each other forever.
func readSizedRoom(r io.Reader, declared, most int64, room func(int64) error) ([]byte, error) {
	if declared <= 0 || declared > sizedReadFirst {
		return readChunkedRoom(r, most, room)
	}
	initial := int64(32 << 10)
	if declared > 0 {
		initial = min(declared, sizedReadFirst)
	}
	if most > 0 {
		initial = min(initial, most)
	}
	if room != nil {
		if err := room(initial); err != nil {
			return nil, err
		}
	}
	b := make([]byte, 0, initial)
	for {
		if len(b) == cap(b) {
			// Probe at the boundary before allocating: exact-size bodies do
			// not reserve another step merely to discover EOF.
			var probe [1]byte
			n, err := r.Read(probe[:])
			if n == 0 {
				if err != nil {
					if err == io.EOF {
						return b, nil
					}
					return b, err
				}
				continue
			}
			next := int64(cap(b)) * 2
			if declared > int64(len(b)) {
				next = min(next, declared)
				if declared-next < next/4 {
					next = declared
				}
			}
			if most > 0 {
				next = min(next, most)
			}
			if next <= int64(cap(b)) {
				return append(b, probe[0]), nil
			}
			if room != nil {
				if e := room(next); e != nil {
					return b, e
				}
			}
			grown := make([]byte, len(b), next)
			copy(grown, b)
			b = append(grown, probe[0])
			if err != nil {
				if err == io.EOF {
					return b, nil
				}
				return b, err
			}
		}
		n, err := r.Read(b[len(b):cap(b)])
		b = b[:len(b)+n]
		if err == io.EOF {
			return b, nil
		}
		if err != nil {
			return b, err
		}
	}
}

// overLimit says a body is over magpie's own limit, and that it is
// magpie's, not the provider's: an agent shows the message as it comes,
// and a bare "Payload Too Large" read as the model's or the vendor's
// (#1422). writeError adds what to do about it.
func overLimit(limit int64) error {
	return fmt.Errorf("request body is over magpie's gateway limit of %s (decoded); the provider was not asked", sizeWord(limit))
}

// sizeWord is a byte count in MB, or in KB or bytes when it is smaller,
// for limits set low (a test's, a route's own).
func sizeWord(n int64) string {
	switch {
	case n >= 1<<20 && n%(1<<20) == 0:
		return fmt.Sprintf("%d MB", n>>20)
	case n >= 1<<10 && n%(1<<10) == 0:
		return fmt.Sprintf("%d KB", n>>10)
	}
	return fmt.Sprintf("%d bytes", n)
}

// admittedTextBody is shared by HTTP reads and authenticated socket turns.
func admittedTextBody(r *http.Request, body []byte, limit int64) ([]byte, int, error) {
	if !jsonBody(r.Header, body) || !needsText(body) {
		return body, 0, nil
	}
	// Replacement characters can triple invalid bytes. Admit before allocating.
	n := fixedTextSize(body)
	if int64(n) > limit {
		return nil, http.StatusRequestEntityTooLarge, overLimit(limit)
	}
	if err := bodyRoom.grow(bodyRoomContext(r.Context()), int64(n)); err != nil {
		return nil, http.StatusServiceUnavailable, err
	}
	return fixTextSized(body, n), 0, nil
}
