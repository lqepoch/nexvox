// Command browser serves the owned loopback REST fixture; it does not launch a browser.
// browser 命令提供受控回环 REST 测试，不启动浏览器。
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

const path = "/v1/tenants/browser-tenant/worlds/browser-world/channels/browser-chat/messages"
const key = "browser-replay"
const marker = "Bearer browser-fixture"
const moduleCap = 128 << 10

//go:embed page.js
var page []byte

const html = `<!doctype html><meta charset="utf-8"><output id="result">pending</output><script type="module" src="/page.js"></script>`

func literal(raw string) (string, bool) {
	host, ok := strings.CutPrefix(raw, "http://")
	if !ok || len(host) > 24 {
		return "", false
	}
	addr, err := netip.ParseAddrPort(host)
	return host, err == nil && addr.Addr() == netip.AddrFrom4([4]byte{127, 0, 0, 1}) && addr.Port() != 0 && host == addr.String()
}

type relay struct {
	local, target, bearer string
	module                []byte
	client                *http.Client
	count                 atomic.Uint32
}

func newRelay(local, target, bearer string, module []byte) (*relay, error) {
	l, lok := literal(local)
	t, tok := literal(target)
	if !lok || !tok || l == t || !strings.HasPrefix(bearer, "nexvox-local-test-") || len(module) == 0 || len(module) > moduleCap {
		return nil, errors.New("invalid loopback fixture inputs")
	}
	transport := &http.Transport{DisableKeepAlives: true, DisableCompression: true, MaxResponseHeaderBytes: 4096,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			// No proxies, DNS or different destinations.
			// 不允许代理、DNS 或其他目标。
			if network != "tcp" || address != t {
				return nil, errors.New("invalid relay destination")
			}
			return (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp4", t)
		}}
	return &relay{local: l, target: target, bearer: bearer, module: bytes.Clone(module),
		client: &http.Client{Transport: transport, Timeout: 2 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func (r *relay) ServeHTTP(w http.ResponseWriter, q *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'")
	if q.Host != r.local || q.URL.IsAbs() || q.RequestURI != q.URL.Path {
		http.NotFound(w, q)
		return
	}
	for k := range q.Header {
		if strings.EqualFold(k, "Forwarded") || strings.HasPrefix(strings.ToLower(k), "x-forwarded-") {
			http.NotFound(w, q)
			return
		}
	}
	if q.Method == http.MethodGet {
		switch q.URL.Path {
		case "/":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = io.WriteString(w, html)
		case "/page.js", "/client.mjs":
			w.Header().Set("Content-Type", "text/javascript; charset=utf-8")
			if q.URL.Path == "/page.js" {
				_, _ = w.Write(page)
			} else {
				_, _ = w.Write(r.module)
			}
		case "/fixture-count":
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, "{\"observed\":%d}\n", r.count.Load())
		default:
			http.NotFound(w, q)
		}
		return
	}
	if q.Method != http.MethodPost || q.URL.Path != path {
		http.NotFound(w, q)
		return
	}
	for k, expected := range map[string]string{
		"Origin": "http://" + r.local, "Authorization": marker, "Idempotency-Key": key, "Content-Type": "application/json",
	} {
		v := q.Header.Values(k)
		if len(v) != 1 || v[0] != expected {
			http.Error(w, "fixture request denied", http.StatusForbidden)
			return
		}
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, q.Body, 4096))
	if err != nil {
		http.Error(w, "fixture request invalid", http.StatusBadRequest)
		return
	}
	for {
		n := r.count.Load()
		if n >= 4 {
			http.Error(w, "fixture request limit", http.StatusTooManyRequests)
			return
		}
		if r.count.CompareAndSwap(n, n+1) {
			break
		}
	}
	unavailable := func() { http.Error(w, "fixture upstream unavailable", http.StatusBadGateway) }
	req, err := http.NewRequestWithContext(q.Context(), http.MethodPost, r.target+path, bytes.NewReader(body))
	if err != nil {
		unavailable()
		return
	}
	req.Header.Set("Authorization", "Bearer "+r.bearer)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	res, err := r.client.Do(req)
	if err != nil {
		unavailable()
		return
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusAccepted && res.StatusCode != http.StatusConflict {
		unavailable()
		return
	}
	raw, err := io.ReadAll(io.LimitReader(res.Body, 2049))
	if err != nil || len(raw) > 2048 || !json.Valid(raw) || bytes.Contains(raw, []byte(r.bearer)) {
		unavailable()
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(res.StatusCode)
	_, _ = w.Write(raw)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("browser-fixture", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	host := fs.String("host", "", "verified built nexvox-local")
	module := fs.String("module", "", "compiled TypeScript client")
	if fs.Parse(args) != nil || fs.NArg() != 0 || !filepath.IsAbs(*host) || !filepath.IsAbs(*module) {
		return errors.New("use --host /absolute/nexvox-local --module /absolute/client.mjs")
	}
	f, err := os.Open(*module)
	if err != nil {
		return errors.New("compiled SDK module unavailable")
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = f.Close()
		return errors.New("compiled SDK module invalid")
	}
	sdk, err := io.ReadAll(io.LimitReader(f, moduleCap+1))
	_ = f.Close()
	if err != nil || len(sdk) == 0 || len(sdk) > moduleCap {
		return errors.New("compiled SDK module invalid")
	}
	dir, err := os.MkdirTemp("", "nexvox-browser-owned-")
	if err != nil {
		return errors.New("cannot stage owner-only fixture")
	}
	defer os.RemoveAll(dir)
	var seed [32]byte
	if _, err := rand.Read(seed[:]); err != nil {
		return errors.New("cannot create synthetic fixture bearer")
	}
	bearer := "nexvox-local-test-" + base64.RawURLEncoding.EncodeToString(seed[:])
	body, _ := json.Marshal(map[string]any{"syntheticBearer": bearer, "tenant": "browser-tenant", "world": "browser-world",
		"channel": "browser-chat", "actor": "browser-member", "allowSend": true, "allowSubscribe": false})
	fixture := filepath.Join(dir, "fixture.json")
	if err := os.WriteFile(fixture, body, 0o600); err != nil {
		return errors.New("cannot write owner-only fixture")
	}
	childCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	child := exec.CommandContext(childCtx, *host, "--fixture", fixture, "--bind", "127.0.0.1:0")
	child.Env = []string{"PATH=/usr/bin:/bin", "HOME=" + dir}
	child.Cancel = func() error { return child.Process.Signal(syscall.SIGTERM) }
	child.WaitDelay = 4 * time.Second
	pipe, err := child.StdoutPipe()
	if err != nil || child.Start() != nil {
		return errors.New("actual NexVox local host could not start")
	}
	defer func() { cancel(); _ = child.Wait() }()
	ready := make(chan string, 1)
	go func() {
		line, err := bufio.NewReader(io.LimitReader(pipe, 64)).ReadString('\n')
		if err != nil {
			line = ""
		}
		ready <- strings.TrimSuffix(line, "\n")
	}()
	var target string
	select {
	case target = <-ready:
	case <-time.After(8 * time.Second):
	case <-ctx.Done():
	}
	if _, ok := literal(target); !ok {
		return errors.New("actual local host readiness was not a literal loopback origin")
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return errors.New("owned relay listener unavailable")
	}
	defer listener.Close()
	origin := "http://" + listener.Addr().String()
	handler, err := newRelay(origin, target, bearer, sdk)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second, ReadTimeout: 3 * time.Second,
		WriteTimeout: 4 * time.Second, IdleTimeout: time.Second, MaxHeaderBytes: 8 << 10,
		BaseContext: func(net.Listener) context.Context { return ctx }}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	fmt.Println(origin)
	select {
	case <-ctx.Done():
		_ = server.Close()
		return nil
	case err := <-done:
		if !errors.Is(err, http.ErrServerClosed) {
			return errors.New("owned browser relay stopped unexpectedly")
		}
		return nil
	}
}
