package gosupport

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type capture struct {
	mu   sync.Mutex
	got  map[string]any
	auth string
	seen chan struct{}
}

func newCapture() (*capture, *httptest.Server) {
	c := &capture{seen: make(chan struct{}, 4)}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		c.mu.Lock()
		c.auth = r.Header.Get("Authorization")
		_ = json.Unmarshal(b, &c.got)
		c.mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		c.seen <- struct{}{}
	}))
	return c, ts
}

// A 500 buffers but does NOT push; the push happens only on flush.
func TestBuffersThenFlushes(t *testing.T) {
	c, ingest := newCapture()
	defer ingest.Close()
	r := New(Config{IngestURL: ingest.URL, SecretKey: "sk_test"})

	h := r.Middleware(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if RequestID(req.Context()) == "" {
			t.Error("no request id in context")
		}
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/cases/9", nil))

	id := rec.Header().Get("X-Request-Id")
	if id == "" {
		t.Fatal("correlation id not stamped on response")
	}
	// Nothing pushed yet (report-gated).
	select {
	case <-c.seen:
		t.Fatal("pushed before a report/flush")
	case <-time.After(200 * time.Millisecond):
	}

	// Now the user reports → flush → push.
	if !r.FlushID(id) {
		t.Fatal("flush did not push a buffered error")
	}
	select {
	case <-c.seen:
	case <-time.After(2 * time.Second):
		t.Fatal("no push after flush")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.auth != "Bearer sk_test" {
		t.Fatalf("wrong auth: %q", c.auth)
	}
	if c.got["externalId"] != id {
		t.Fatalf("externalId != id: %v vs %s", c.got["externalId"], id)
	}
	detail, _ := c.got["detail"].(map[string]any)
	if detail["route"] != "/cases/9" || detail["status"].(float64) != 500 {
		t.Fatalf("unexpected detail: %v", detail)
	}
	// One-shot: a second flush finds nothing.
	if r.FlushID(id) {
		t.Fatal("flush was not one-shot")
	}
}

func TestNoBufferOn200(t *testing.T) {
	_, ingest := newCapture()
	defer ingest.Close()
	r := New(Config{IngestURL: ingest.URL, SecretKey: "sk_test"})
	h := r.Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) }))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/ok", nil))
	if r.FlushID(rec.Header().Get("X-Request-Id")) {
		t.Fatal("buffered a 200 response")
	}
}

func TestFlushHandler(t *testing.T) {
	c, ingest := newCapture()
	defer ingest.Close()
	r := New(Config{IngestURL: ingest.URL, SecretKey: "sk_test"})
	// buffer an error
	h := r.Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) }))
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/x", nil)
	req.Header.Set("X-Request-Id", "req-fixed")
	h.ServeHTTP(rec, req)

	// hit the flush handler as the frontend would
	body, _ := json.Marshal(map[string]string{"requestId": "req-fixed"})
	fr := httptest.NewRecorder()
	r.Flush(fr, httptest.NewRequest("POST", "/support/errors/flush", bytes.NewReader(body)))
	if fr.Code != 200 {
		t.Fatalf("flush handler status %d", fr.Code)
	}
	var out struct {
		Pushed bool `json:"pushed"`
	}
	json.NewDecoder(fr.Body).Decode(&out)
	if !out.Pushed {
		t.Fatal("flush handler reported nothing pushed")
	}
	<-c.seen
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.got["externalId"] != "req-fixed" {
		t.Fatalf("externalId: %v", c.got["externalId"])
	}
}
