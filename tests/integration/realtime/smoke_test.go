// Package realtime_test exercises the real Centrifuge JSON protocol on loopback.
// Package realtime_test 在回环地址上验证真实 Centrifuge JSON 协议。
package realtime_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	adapter "github.com/lqepoch/nexvox/internal/realtime/centrifuge"
)

const (
	tenants            = 2
	peersPerTenant     = 8
	eventsPerTenant    = 64
	smokeTimeout       = 8 * time.Second
	connectionDeadline = 2 * time.Second
)

type event struct {
	Sequence int  `json:"sequence"`
	Tenant   int  `json:"tenant"`
	End      bool `json:"end,omitempty"`
}

type frame struct {
	ID    int                    `json:"id"`
	Error *struct{ Code uint32 } `json:"error"`
	Push  *struct {
		Channel string `json:"channel"`
		Pub     *struct{ Data json.RawMessage }
	} `json:"push"`
}

type subscriber struct {
	conn    *websocket.Conn
	decoder *json.Decoder
	tenant  int
	topic   string
}

type result struct {
	samples []time.Duration
	err     error
}

type sentAt [tenants][eventsPerTenant]atomic.Int64

func TestCentrifugeBoundedSmoke(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), smokeTimeout)
	var readers sync.WaitGroup
	defer func() {
		cancel()
		readers.Wait()
	}()

	keys, topics, tenantIDs := makeTopics(t)
	transport, endpoint := startLocal(t, tenantIDs)
	results := make(chan result, tenants*peersPerTenant)
	clockStart := time.Now()
	var offsets sentAt

	for tenant := range tenants {
		for peer := range peersPerTenant {
			sub, stop := openSubscriber(ctx, t, endpoint, tenant, topics[tenant])
			t.Cleanup(stop)
			requireCommand(t, ctx, sub, 1, "connect", map[string]string{"token": tenantIDs[tenant]}, true)
			requireCommand(t, ctx, sub, 2, "subscribe", map[string]string{"channel": topics[1-tenant]}, false)
			requireCommand(t, ctx, sub, 3, "subscribe", map[string]string{"channel": topics[tenant]}, true)
			readers.Go(func() {
				samples, err := receive(ctx, sub, clockStart, &offsets)
				if err != nil {
					err = fmt.Errorf("tenant %d peer %d: %w", tenant, peer, err)
				}
				results <- result{samples: samples, err: err}
			})
		}
	}

	publishStart := time.Now()
	for seq := range eventsPerTenant {
		for tenant := range tenants {
			offsets[tenant][seq].Store(time.Since(clockStart).Nanoseconds())
			publish(t, ctx, transport, keys[tenant], event{Sequence: seq, Tenant: tenant})
		}
	}
	for tenant := range tenants {
		publish(t, ctx, transport, keys[tenant], event{Sequence: eventsPerTenant, Tenant: tenant, End: true})
	}
	publishElapsed := time.Since(publishStart)

	want := tenants * peersPerTenant * eventsPerTenant
	samples := make([]time.Duration, 0, want)
	for range tenants * peersPerTenant {
		select {
		case r := <-results:
			if r.err != nil {
				t.Error(r.err)
			}
			samples = append(samples, r.samples...)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for all subscriber results: %v", ctx.Err())
		}
	}
	if len(samples) != want || t.Failed() {
		t.Fatalf("delivered %d/%d expected samples", len(samples), want)
	}

	slices.Sort(samples)
	t.Logf("single-node TCP loopback JSON (no TLS): %d peers, %d publications, %d deliveries, 0 missing/duplicate/foreign; publish window including end markers %s; local publish-to-decode p50=%s p95=%s p99=%s max=%s",
		tenants*peersPerTenant, tenants*eventsPerTenant, len(samples), publishElapsed,
		percentile(samples, 50), percentile(samples, 95), percentile(samples, 99), samples[len(samples)-1])
}

func makeTopics(t *testing.T) ([tenants]channel.WorldChannelKey, [tenants]string, [tenants]string) {
	t.Helper()
	var keys [tenants]channel.WorldChannelKey
	var topics [tenants]string
	ids := [tenants]string{"tenant-a", "tenant-b"}
	world, err := channel.ParseWorldID("world-1")
	if err != nil {
		t.Fatal(err)
	}
	room, err := channel.ParseChannelID("general")
	if err != nil {
		t.Fatal(err)
	}
	for i, id := range ids {
		tenant, err := channel.ParseTenantID(id)
		if err != nil {
			t.Fatal(err)
		}
		keys[i], err = channel.NewWorldChannelKey(tenant, world, room)
		if err != nil {
			t.Fatal(err)
		}
		topics[i], err = adapter.WorldTopic(keys[i])
		if err != nil {
			t.Fatal(err)
		}
	}
	return keys, topics, ids
}

func startLocal(t *testing.T, tenantIDs [tenants]string) (*adapter.Adapter, string) {
	t.Helper()
	rt, err := adapter.New(adapter.Config{
		Authenticate: func(_ context.Context, token string) (adapter.Subject, error) {
			if slices.Contains(tenantIDs[:], token) {
				return adapter.Subject{TenantID: token, UserID: "local-fixture-peer", ExpiresAt: time.Now().Add(time.Minute)}, nil
			}
			return adapter.Subject{}, errors.New("invalid local fixture credential")
		},
		AuthorizeSubscribe: func(_ context.Context, _ adapter.Subject, key channel.WorldChannelKey) error {
			if key.Channel().String() != "general" {
				return errors.New("invalid local fixture channel")
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), connectionDeadline)
		defer cancel()
		if err := rt.Shutdown(ctx); err != nil {
			t.Errorf("Centrifuge shutdown: %v", err)
		}
	})
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: rt, ReadHeaderTimeout: connectionDeadline}
	serveResult := make(chan error, 1)
	go func() { serveResult <- server.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), connectionDeadline)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			t.Errorf("HTTP shutdown: %v", err)
		}
		select {
		case err := <-serveResult:
			if !errors.Is(err, http.ErrServerClosed) {
				t.Errorf("HTTP serve: %v", err)
			}
		case <-ctx.Done():
			t.Error("HTTP serve did not stop")
		}
	})
	return rt, "ws://" + listener.Addr().String()
}

func openSubscriber(ctx context.Context, t *testing.T, endpoint string, tenant int, topic string) (*subscriber, func()) {
	t.Helper()
	dialer := websocket.Dialer{HandshakeTimeout: connectionDeadline, ReadBufferSize: 4096}
	conn, resp, err := dialer.DialContext(ctx, endpoint, nil)
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		t.Fatal(err)
	}
	conn.SetReadLimit(64 * 1024)
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	return &subscriber{conn: conn, tenant: tenant, topic: topic}, func() {
		stop()
		_ = conn.Close()
	}
}

func requireCommand(t *testing.T, ctx context.Context, s *subscriber, id int, command string, fields map[string]string, allowed bool) {
	t.Helper()
	deadline, _ := ctx.Deadline()
	if err := s.conn.SetWriteDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := s.conn.WriteJSON(map[string]any{"id": id, command: fields}); err != nil {
		t.Fatal(err)
	}
	reply, err := s.next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if reply.ID != id || (reply.Error == nil) != allowed {
		t.Fatalf("command %s: response ID=%d error=%+v, wanted ID=%d allowed=%t", command, reply.ID, reply.Error, id, allowed)
	}
}

func (s *subscriber) next(ctx context.Context) (reply frame, err error) {
	deadline, _ := ctx.Deadline()
	if err := s.conn.SetReadDeadline(deadline); err != nil {
		return reply, err
	}
	// Centrifuge can batch multiple JSON values in one text frame.
	// Centrifuge 可在一个文本帧内批量传输多个 JSON 值。
	for {
		if s.decoder != nil {
			if err := s.decoder.Decode(&reply); !errors.Is(err, io.EOF) {
				return reply, err
			}
		}
		kind, body, err := s.conn.NextReader()
		if err != nil {
			return reply, err
		}
		if kind != websocket.TextMessage {
			return reply, fmt.Errorf("expected text frame, got %d", kind)
		}
		s.decoder = json.NewDecoder(body)
	}
}

func publish(t *testing.T, ctx context.Context, rt *adapter.Adapter, key channel.WorldChannelKey, e event) {
	t.Helper()
	data, err := json.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Publish(ctx, key, data); err != nil {
		t.Fatal(err)
	}
}

func receive(ctx context.Context, s *subscriber, start time.Time, offsets *sentAt) ([]time.Duration, error) {
	var seen [eventsPerTenant]bool
	times := make([]time.Duration, 0, eventsPerTenant)
	for {
		f, err := s.next(ctx)
		now := time.Since(start)
		if err != nil {
			return times, fmt.Errorf("received %d/%d before read failed: %w", len(times), eventsPerTenant, err)
		}
		if f.ID == 0 && f.Error == nil && f.Push == nil {
			continue
		}
		if f.Push == nil || f.Push.Pub == nil || f.Push.Channel != s.topic {
			return times, fmt.Errorf("unexpected frame or foreign topic: %+v", f)
		}
		var e event
		if err = json.Unmarshal(f.Push.Pub.Data, &e); err != nil {
			return times, err
		}
		if e.Tenant != s.tenant {
			return times, fmt.Errorf("foreign payload tenant: %d", e.Tenant)
		}
		if e.End {
			if e.Sequence != eventsPerTenant || len(times) != eventsPerTenant {
				return times, fmt.Errorf("end marker %d with %d/%d unique deliveries", e.Sequence, len(times), eventsPerTenant)
			}
			return times, nil
		}
		if e.Sequence < 0 || e.Sequence >= eventsPerTenant {
			return times, fmt.Errorf("unexpected sequence: %d", e.Sequence)
		}
		if seen[e.Sequence] {
			return times, fmt.Errorf("duplicate sequence: %d", e.Sequence)
		}
		seen[e.Sequence] = true
		sent := time.Duration(offsets[e.Tenant][e.Sequence].Load())
		if sent <= 0 || sent > now {
			return times, fmt.Errorf("invalid publish timestamp for sequence %d", e.Sequence)
		}
		times = append(times, now-sent)
	}
}

func percentile(sorted []time.Duration, percent int) time.Duration {
	return sorted[(len(sorted)*percent+99)/100-1]
}
