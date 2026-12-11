package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestRelayRejectsUnexpectedRequestsAndRedirects(t *testing.T) {
	var upstream atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		upstream.Add(1)
		if q.Method != "POST" || q.URL.Path != path || q.URL.RawQuery != "" ||
			q.Header.Get("Authorization") != "Bearer nexvox-local-test-placeholder" ||
			q.Header.Get("X-Arbitrary") != "" {
			t.Error("invalid forwarded route or header")
		}
		http.Redirect(w, q, "/not-allowed", http.StatusTemporaryRedirect)
	}))
	defer target.Close()
	const origin = "http://127.0.0.1:4141"
	h, err := newRelay(origin, target.URL, "nexvox-local-test-placeholder", []byte("export {};"))
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{"http://localhost:1280", "http://127.0.0.2:1280", "https://127.0.0.1:1280", "http://127.0.0.1:1280?", "http://127.0.0.1:0"} {
		if _, ok := literal(invalid); ok {
			t.Fatal("accepted invalid literal origin")
		}
	}
	mk := func() *http.Request {
		q := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"body":"test"}`))
		q.Host = h.local
		q.Header.Set("Origin", origin)
		q.Header.Set("Authorization", marker)
		q.Header.Set("Idempotency-Key", key)
		q.Header.Set("Content-Type", "application/json")
		q.Header.Set("X-Arbitrary", "not forwarded")
		return q
	}
	for name, mutate := range map[string]func(*http.Request){
		"host":      func(q *http.Request) { q.Host = "example.invalid" },
		"origin":    func(q *http.Request) { q.Header.Set("Origin", "http://127.0.0.1:4142") },
		"duplicate": func(q *http.Request) { q.Header.Add("Origin", origin) },
		"method":    func(q *http.Request) { q.Method = http.MethodGet },
		"query":     func(q *http.Request) { q.RequestURI += "?q=x" },
		"path":      func(q *http.Request) { q.RequestURI = strings.Replace(path, "messages", "%6dessages", 1) },
		"auth":      func(q *http.Request) { q.Header.Set("Authorization", "Bearer unexpected") },
		"key":       func(q *http.Request) { q.Header.Set("Idempotency-Key", "unexpected") },
		"forwarded": func(q *http.Request) { q.Header.Set("X-Forwarded-Port", "80") },
		"body":      func(q *http.Request) { q.Body = io.NopCloser(strings.NewReader(strings.Repeat("x", 4097))) },
	} {
		t.Run(name, func(t *testing.T) {
			q := mk()
			mutate(q)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, q)
			if w.Code < 400 || h.count.Load() != 0 || upstream.Load() != 0 {
				t.Fatal("unexpected fixture request reached upstream")
			}
		})
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, mk())
	if w.Code != 502 || upstream.Load() != 1 || w.Header().Get("Location") != "" ||
		strings.Contains(w.Body.String(), h.bearer) {
		t.Fatal("upstream redirect was followed or leaked")
	}
}
