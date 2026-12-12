package worldbroadcast

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

type pubFn func(context.Context, channel.WorldChannelKey, []byte) error

func (f pubFn) Publish(ctx context.Context, key channel.WorldChannelKey, body []byte) error {
	return f(ctx, key, body)
}

func route(t *testing.T, tenant, world, alias string) channel.WorldChannelKey {
	t.Helper()
	a, _ := channel.ParseTenantID(tenant)
	b, _ := channel.ParseWorldID(world)
	c, _ := channel.ParseChannelID(alias)
	key, err := channel.NewWorldChannelKey(a, b, c)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func fixture(t *testing.T) (Config, Actor, *atomic.Int64) {
	t.Helper()
	key := route(t, "tenant", "world", "shared")
	stamp := &atomic.Int64{}
	stamp.Store(time.Unix(3000, 0).UnixNano())
	var seq atomic.Int64
	return Config{
		Route: key, PublicationsPerWindow: 2, Window: time.Second, Timeout: time.Second,
		Now:          func() time.Time { return time.Unix(0, stamp.Load()).UTC() },
		NewID:        func(context.Context) (message.ID, error) { return message.ParseID(fmt.Sprintf("world-%d", seq.Add(1))) },
		Authorize:    func(context.Context, Actor, channel.WorldChannelKey, authorization.Action) error { return nil },
		CheckContent: func(context.Context, Actor, channel.WorldChannelKey, string) error { return nil },
	}, Actor{key.Tenant(), "account"}, stamp
}

func service(t *testing.T, cfg Config, p pubFn) *Service {
	t.Helper()
	s, err := New(cfg, p)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestWorldDirectUsesExactSameAuthorizationAndConfirmedPayload(t *testing.T) {
	cfg, actor, _ := fixture(t)
	var stages []string
	var inherited time.Time
	cfg.Authorize = func(ctx context.Context, got Actor, key channel.WorldChannelKey, act authorization.Action) error {
		stages = append(stages, "publish-gate")
		if d, ok := ctx.Deadline(); !ok || !d.Equal(inherited) || got != actor || key != cfg.Route || act != authorization.Publish {
			t.Fatalf("invalid shared gate call: %v %v %v", got, key, act)
		}
		return nil
	}
	cfg.CheckContent = func(_ context.Context, got Actor, key channel.WorldChannelKey, body string) error {
		stages = append(stages, "content")
		if got != actor || key != cfg.Route || body != "hello" {
			t.Fatal("content checked a different command")
		}
		return nil
	}
	var published string
	s := service(t, cfg, func(_ context.Context, key channel.WorldChannelKey, data []byte) error {
		stages = append(stages, "broker")
		var got struct {
			ID   string    `json:"message_id"`
			Body string    `json:"body"`
			At   time.Time `json:"accepted_at"`
		}
		if err := json.Unmarshal(data, &got); err != nil || got.Body != "hello" || !got.At.Equal(cfg.Now()) || key != cfg.Route {
			t.Fatalf("broker command: %s %v", data, err)
		}
		published = got.ID
		return nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	inherited, _ = ctx.Deadline()
	id, err := s.Broadcast(ctx, actor, cfg.Route, "hello")
	if err != nil || id.String() == "" || id.String() != published ||
		!reflect.DeepEqual(stages, []string{"publish-gate", "content", "publish-gate", "broker"}) {
		t.Fatalf("unexpected outcome: %q %v %v", id.String(), err, stages)
	}
	for _, invalid := range []channel.WorldChannelKey{
		route(t, "tenant", "other", "shared"), route(t, "other", "world", "shared"), route(t, "tenant", "world", "other"),
	} {
		if _, err := s.Broadcast(ctx, actor, invalid, "hello"); !errors.Is(err, ErrDenied) {
			t.Fatalf("route %v was not denied: %v", invalid, err)
		}
	}
	if len(stages) != 4 {
		t.Fatal("foreign input caused gate or broker effects")
	}
}

func TestSecondGateDenialDoesNotChargeOrInvoke(t *testing.T) {
	cfg, actor, _ := fixture(t)
	cfg.PublicationsPerWindow = 1
	permissions := true
	cfg.Authorize = func(context.Context, Actor, channel.WorldChannelKey, authorization.Action) error {
		if permissions {
			return nil
		}
		return authorization.ErrDenied
	}
	toggle := true
	cfg.CheckContent = func(context.Context, Actor, channel.WorldChannelKey, string) error {
		if toggle {
			permissions = false
		}
		return nil
	}
	calls := 0
	s := service(t, cfg, func(context.Context, channel.WorldChannelKey, []byte) error { calls++; return nil })
	if id, err := s.Broadcast(t.Context(), actor, cfg.Route, "no"); id.String() != "" || !errors.Is(err, ErrDenied) || calls != 0 {
		t.Fatalf("revoked attempt: %q %v %d", id.String(), err, calls)
	}
	permissions, toggle = true, false
	if _, err := s.Broadcast(t.Context(), actor, cfg.Route, "yes"); err != nil || calls != 1 {
		t.Fatalf("denial consumed quota or invoked broker: %v %d", err, calls)
	}
}

func TestDirectQuotaBoundAcrossConcurrentCallsAndUnknown(t *testing.T) {
	cfg, actor, stamp := fixture(t)
	var calls atomic.Int32
	s := service(t, cfg, func(context.Context, channel.WorldChannelKey, []byte) error {
		calls.Add(1)
		return errors.New("broker details stay private")
	})
	const n = 12
	var successes, limited atomic.Int32
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			id, err := s.Broadcast(t.Context(), actor, cfg.Route, "hello")
			var rate RateLimited
			switch {
			case id.String() == "" && errors.Is(err, ErrPublicationUnconfirmed):
				successes.Add(1)
			case id.String() == "" && errors.As(err, &rate) && rate.RetryAfter == cfg.Window:
				limited.Add(1)
			default:
				t.Errorf("unexpected concurrent result: %q %v", id.String(), err)
			}
		})
	}
	wg.Wait()
	if calls.Load() != 2 || successes.Load() != 2 || limited.Load() != n-2 {
		t.Fatalf("wrong exact call cap: %d, unknown %d, rate limited %d", calls.Load(), successes.Load(), limited.Load())
	}
	stamp.Add(-1)
	if _, err := s.Broadcast(t.Context(), actor, cfg.Route, "clock"); !errors.Is(err, ErrUnavailable) || calls.Load() != 2 {
		t.Fatalf("backwards clock reopened quota: %v", err)
	}
	stamp.Add(cfg.Window.Nanoseconds() + 1)
	if _, err := s.Broadcast(t.Context(), actor, cfg.Route, "reset"); !errors.Is(err, ErrPublicationUnconfirmed) || calls.Load() != 3 {
		t.Fatalf("window did not reopen once: %v", err)
	}
}

func TestPostInvocationCancellationRemainsUnconfirmed(t *testing.T) {
	cfg, actor, _ := fixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	s := service(t, cfg, func(context.Context, channel.WorldChannelKey, []byte) error {
		calls++
		cancel()
		return nil
	})
	if id, err := s.Broadcast(ctx, actor, cfg.Route, "hello"); id.String() != "" || !errors.Is(err, ErrPublicationUnconfirmed) || calls != 1 {
		t.Fatalf("late positive result was not suppressed: %q %v %d", id.String(), err, calls)
	}
}
