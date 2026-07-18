// Package gosupport turns server-side errors in a Go app into Support tickets that
// carry the real server detail — no error tracker (Sentry etc.) required.
//
// It is report-gated: on a 5xx the middleware BUFFERS the error detail locally
// (short TTL), keyed by a correlation id it stamps on the response. The detail is
// pushed to Support only when a user reports it (via the Flush handler you mount),
// so Support never stores errors nobody reported and the detail stays server-side
// until then.
//
//	r := gosupport.New(gosupport.Config{
//	    IngestURL: "https://support-api.deftstar.dev/api/ingest/errors",
//	    SecretKey: os.Getenv("SUPPORT_SECRET_KEY"),
//	})
//	mux.Handle("/support/errors/flush", authOnly(http.HandlerFunc(r.Flush))) // protect it
//	http.ListenAndServe(":8080", r.Middleware(mux))
package gosupport

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

// Config configures a Reporter. Only IngestURL and SecretKey are required.
type Config struct {
	IngestURL  string        // Support ingest endpoint, e.g. https://support-api.deftstar.dev/api/ingest/errors
	SecretKey  string        // project secret key (sk_...)
	Source     string        // error source label; defaults to "local"
	HeaderName string        // correlation-id response header; defaults to "X-Request-Id"
	TTL        time.Duration // how long to buffer an error awaiting a report; defaults to 30m
	Client     *http.Client  // HTTP client for pushes; defaults to a 5s-timeout client
	NewID      func() string // correlation-id generator; defaults to a random hex id
	// Store buffers errors awaiting a report. Defaults to an in-process TTL store —
	// fine for a single instance; provide a shared (e.g. Redis-backed) store if you
	// run several, so the flush hits wherever the error was buffered.
	Store Store
	// Sample decides whether a completed request's status should be buffered.
	// Defaults to "status >= 500".
	Sample  func(r *http.Request, status int) bool
	OnError func(error) // observe push failures (best-effort)
}

// Store buffers captured errors by correlation id. Get is one-shot (delete on read).
type Store interface {
	Put(id string, payload []byte, ttl time.Duration)
	Take(id string) ([]byte, bool)
}

// Reporter buffers errors and, on report, pushes them to Support.
type Reporter struct{ cfg Config }

type ctxKey int

const ridKey ctxKey = 0

// New builds a Reporter, filling in defaults.
func New(cfg Config) *Reporter {
	if cfg.Source == "" {
		cfg.Source = "local"
	}
	if cfg.HeaderName == "" {
		cfg.HeaderName = "X-Request-Id"
	}
	if cfg.TTL == 0 {
		cfg.TTL = 30 * time.Minute
	}
	if cfg.Client == nil {
		cfg.Client = &http.Client{Timeout: 5 * time.Second}
	}
	if cfg.NewID == nil {
		cfg.NewID = randomID
	}
	if cfg.Store == nil {
		cfg.Store = newMemStore()
	}
	if cfg.Sample == nil {
		cfg.Sample = func(_ *http.Request, status int) bool { return status >= 500 }
	}
	return &Reporter{cfg: cfg}
}

// RequestID returns the correlation id stamped on the request, if any.
func RequestID(ctx context.Context) string {
	id, _ := ctx.Value(ridKey).(string)
	return id
}

// Middleware wraps h: it stamps a correlation id, recovers panics as 500s, and
// BUFFERS qualifying errors (no push). Nothing leaves the process until Flush.
func (r *Reporter) Middleware(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		id := req.Header.Get(r.cfg.HeaderName)
		if id == "" {
			id = r.cfg.NewID()
		}
		w.Header().Set(r.cfg.HeaderName, id)
		req = req.WithContext(context.WithValue(req.Context(), ridKey, id))

		sw := &statusWriter{ResponseWriter: w, status: 200}
		defer func() {
			if rec := recover(); rec != nil {
				if !sw.wrote {
					sw.WriteHeader(http.StatusInternalServerError)
				}
				r.buffer(id, "panic: "+toString(rec), map[string]any{
					"route": req.URL.Path, "method": req.Method, "status": 500, "panic": true,
				})
				panic(rec) // let the app's own recovery (if any) still run
			}
			if r.cfg.Sample(req, sw.status) {
				r.buffer(id, http.StatusText(sw.status), map[string]any{
					"route": req.URL.Path, "method": req.Method, "status": sw.status,
				})
			}
		}()
		h.ServeHTTP(sw, req)
	})
}

// Buffer stores an error explicitly (e.g. from a custom handler).
func (r *Reporter) Buffer(id, message string, detail map[string]any) {
	r.buffer(id, message, detail)
}

func (r *Reporter) buffer(id, message string, detail map[string]any) {
	body, _ := json.Marshal(map[string]any{"message": message, "detail": detail})
	r.cfg.Store.Put(id, body, r.cfg.TTL)
}

// Flush is an HTTP handler the app mounts (behind its own auth). It reads a
// correlation id (JSON body {"requestId":...} or the correlation header) and pushes
// that one buffered error to Support. Responds {"ok":true,"pushed":<bool>}.
func (r *Reporter) Flush(w http.ResponseWriter, req *http.Request) {
	id := req.Header.Get(r.cfg.HeaderName)
	if req.Body != nil {
		var b struct {
			RequestID string `json:"requestId"`
		}
		_ = json.NewDecoder(req.Body).Decode(&b)
		if b.RequestID != "" {
			id = b.RequestID
		}
	}
	pushed := id != "" && r.FlushID(id)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "pushed": pushed})
}

// FlushID pushes a single buffered error to Support. Returns true if one was
// buffered and sent.
func (r *Reporter) FlushID(id string) bool {
	payload, ok := r.cfg.Store.Take(id)
	if !ok {
		return false
	}
	var buffered struct {
		Message string         `json:"message"`
		Detail  map[string]any `json:"detail"`
	}
	_ = json.Unmarshal(payload, &buffered)
	body, _ := json.Marshal(map[string]any{
		"source":     r.cfg.Source,
		"externalId": id,
		"message":    buffered.Message,
		"detail":     buffered.Detail,
	})
	httpReq, err := http.NewRequest(http.MethodPost, r.cfg.IngestURL, bytes.NewReader(body))
	if err != nil {
		r.onError(err)
		return false
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+r.cfg.SecretKey)
	resp, err := r.cfg.Client.Do(httpReq)
	if err != nil {
		r.onError(err)
		return false
	}
	resp.Body.Close()
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}

func (r *Reporter) onError(err error) {
	if r.cfg.OnError != nil {
		r.cfg.OnError(err)
	}
}

// --- in-process TTL store (default) ---

type memStore struct {
	mu    sync.Mutex
	items map[string]memItem
}

type memItem struct {
	body []byte
	exp  time.Time
}

func newMemStore() *memStore { return &memStore{items: map[string]memItem{}} }

func (m *memStore) Put(id string, body []byte, ttl time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.items[id] = memItem{body: body, exp: time.Now().Add(ttl)}
	// opportunistic sweep
	for k, v := range m.items {
		if time.Now().After(v.exp) {
			delete(m.items, k)
		}
	}
}

func (m *memStore) Take(id string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	it, ok := m.items[id]
	if !ok || time.Now().After(it.exp) {
		delete(m.items, id)
		return nil, false
	}
	delete(m.items, id)
	return it.body, true
}

type statusWriter struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func (s *statusWriter) WriteHeader(code int) {
	s.status = code
	s.wrote = true
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusWriter) Write(b []byte) (int, error) {
	s.wrote = true
	return s.ResponseWriter.Write(b)
}

func randomID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "req-" + hex.EncodeToString(b[:])
}

func toString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case error:
		return t.Error()
	default:
		b, _ := json.Marshal(t)
		return string(b)
	}
}
