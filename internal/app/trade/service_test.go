package trade

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type broker func(context.Context, channel.RoutingKey, []byte) error

func (f broker) PublishTrade(ctx context.Context, key channel.RoutingKey, payload []byte) error {
	return f(ctx, key, payload)
}

func scopeFor(t *testing.T, tenant, world string) channel.ChannelScope {
	t.Helper()
	a, err := channel.ParseTenantID(tenant)
	if err != nil {
		t.Fatal(err)
	}
	b, err := channel.ParseWorldID(world)
	if err != nil {
		t.Fatal(err)
	}
	scope, ok := channel.NewWorldScope(a, b)
	if !ok {
		t.Fatal("invalid fixture scope")
	}
	return scope
}

func route(t *testing.T, scope channel.ChannelScope, kind channel.ChannelKind, name string) channel.RoutingKey {
	t.Helper()
	id, err := channel.ParseChannelID(name)
	if err != nil {
		t.Fatal(err)
	}
	key, ok := channel.NewRoutingKey(kind, scope, id)
	if !ok {
		t.Fatal("invalid fixture route")
	}
	return key
}

type fixture struct {
	cfg     Config
	player  Player
	manager Manager
	key     channel.RoutingKey
	now     *atomic.Int64
}

func setup(t *testing.T) fixture {
	t.Helper()
	scope := scopeFor(t, "t", "w")
	start := time.Unix(3000, 0).UTC()
	clock := &atomic.Int64{}
	clock.Store(start.UnixNano())
	var seq atomic.Int64
	cfg := Config{
		Scope: scope, PlayerSubject: "player", ManagerSubject: "manager",
		AllowBroadcast: true, AllowSubscribe: true,
		MaxDefinitions: 4, PublicationsPerWindow: 2, Window: time.Second, Timeout: time.Second,
		Now: func() time.Time { return time.Unix(0, clock.Load()).UTC() },
		NewID: func(context.Context) (message.ID, error) {
			return message.ParseID(fmt.Sprintf("allocated-%d", seq.Add(1)))
		},
		CheckContent: func(context.Context, Player, channel.RoutingKey, string) error { return nil },
	}
	return fixture{
		cfg: cfg, player: Player{scope, cfg.PlayerSubject, start.Add(time.Hour)},
		manager: Manager{scope, cfg.ManagerSubject, start.Add(time.Hour)},
		key:     route(t, scope, channel.KindTrade, "general"), now: clock,
	}
}

func build(t *testing.T, f fixture, publish broker) *Service {
	t.Helper()
	s, err := New(f.cfg, publish)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func provision(t *testing.T, s *Service, f fixture, key channel.RoutingKey) {
	t.Helper()
	def, err := s.Create(t.Context(), f.manager, key, 0)
	if err != nil || def.Key() != key || def.Revision() != 1 || def.Lifecycle() != channel.ChannelActive {
		t.Fatalf("create: %+v, %v", def, err)
	}
}

func TestManagementAndFreshAuthorization(t *testing.T) {
	f := setup(t)
	f.cfg.MaxDefinitions = 1
	s := build(t, f, func(context.Context, channel.RoutingKey, []byte) error {
		t.Error("unauthorized broadcast reached broker")
		return nil
	})
	ctx := t.Context()
	if err := s.AuthorizeSubscribe(ctx, f.player, f.key); !errors.Is(err, ErrDenied) {
		t.Fatalf("absent definition: %v", err)
	}
	world := route(t, f.cfg.Scope, channel.KindWorld, "general")
	foreignScope := scopeFor(t, "other-tenant", "w")
	foreign := route(t, foreignScope, channel.KindTrade, "general")
	otherWorld := route(t, scopeFor(t, "t", "other-world"), channel.KindTrade, "general")
	for _, tc := range []struct {
		actor Manager
		key   channel.RoutingKey
	}{
		{Manager{f.player.Scope, f.player.Subject, f.player.ExpiresAt}, f.key},
		{Manager{foreignScope, f.manager.Subject, f.manager.ExpiresAt}, f.key},
		{Manager{f.manager.Scope, f.manager.Subject, f.cfg.Now()}, f.key},
		{f.manager, world}, {f.manager, foreign}, {f.manager, otherWorld},
	} {
		if _, err := s.Create(ctx, tc.actor, tc.key, 0); !errors.Is(err, ErrDenied) {
			t.Fatalf("invalid management grant: %v", err)
		}
	}
	if _, err := s.Create(ctx, f.manager, f.key, 1); !errors.Is(err, ErrConflict) {
		t.Fatalf("nonzero initial expectation: %v", err)
	}
	provision(t, s, f, f.key)
	if err := s.AuthorizeSubscribe(ctx, f.player, f.key); err != nil {
		t.Fatal(err)
	}
	for _, key := range []channel.RoutingKey{world, foreign, otherWorld} {
		if err := s.AuthorizeSubscribe(ctx, f.player, key); !errors.Is(err, ErrDenied) {
			t.Fatalf("wrong route passed: %v", err)
		}
	}
	for _, player := range []Player{
		{foreignScope, f.player.Subject, f.player.ExpiresAt},
		{f.player.Scope, f.manager.Subject, f.player.ExpiresAt},
		{f.player.Scope, f.player.Subject, f.cfg.Now()},
	} {
		if _, err := s.Broadcast(ctx, player, f.key, "hello"); !errors.Is(err, ErrDenied) {
			t.Fatalf("wrong player passed: %v", err)
		}
	}
	if _, err := s.Archive(ctx, f.manager, f.key, 0); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale archive: %v", err)
	}
	const n = 12
	errs := collect(n, func() error {
		def, err := s.Archive(ctx, f.manager, f.key, 1)
		if err == nil && (def.Revision() != 2 || def.Key() != f.key || def.Lifecycle() != channel.ChannelArchived) {
			return fmt.Errorf("wrong archive: %+v", def)
		}
		return err
	})
	assertCounts(t, errs, 1, n-1, ErrConflict)
	if err := s.AuthorizeSubscribe(ctx, f.player, f.key); !errors.Is(err, ErrDenied) {
		t.Fatalf("fresh admission after archive: %v", err)
	}
	if _, err := s.Create(ctx, f.manager, f.key, 0); !errors.Is(err, ErrConflict) {
		t.Fatalf("archive must not allow retype/reuse: %v", err)
	}
	if _, err := s.Create(ctx, f.manager, route(t, f.cfg.Scope, channel.KindTrade, "other"), 0); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("tombstones must remain counted in the capacity bound: %v", err)
	}
}

func TestBroadcastExactPayloadQuotaAndClock(t *testing.T) {
	f := setup(t)
	var calls atomic.Int32
	var lastPublishedID string
	alternate := route(t, f.cfg.Scope, channel.KindTrade, "alternate")
	s := build(t, f, func(ctx context.Context, key channel.RoutingKey, payload []byte) error {
		calls.Add(1)
		var frame struct {
			ID   string    `json:"message_id"`
			Body string    `json:"body"`
			At   time.Time `json:"accepted_at"`
		}
		data := map[string]json.RawMessage{}
		if _, ok := ctx.Deadline(); !ok || (key != f.key && key != alternate) ||
			json.Unmarshal(payload, &frame) != nil || json.Unmarshal(payload, &data) != nil || len(data) != 3 ||
			!strings.HasPrefix(frame.ID, "allocated-") || frame.Body != "hello" || !frame.At.Equal(f.cfg.Now()) {
			t.Errorf("invalid publication: %s", payload)
		}
		lastPublishedID = frame.ID
		return nil
	})
	provision(t, s, f, f.key)
	provision(t, s, f, alternate)
	for _, key := range []channel.RoutingKey{f.key, alternate} {
		if id, err := s.Broadcast(t.Context(), f.player, key, "hello"); id.String() == "" || id.String() != lastPublishedID || err != nil {
			t.Fatalf("broadcast: %s, %v", id.String(), err)
		}
	}
	var limited RateLimited
	if id, err := s.Broadcast(t.Context(), f.player, alternate, "hello"); id.String() != "" ||
		!errors.As(err, &limited) || limited.RetryAfter != time.Second {
		t.Fatalf("independent Trade quota across aliases: %q, %v", id.String(), err)
	}
	f.now.Add(-1)
	if _, err := s.Broadcast(t.Context(), f.player, f.key, "hello"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("regressing clock must not reset quota: %v", err)
	}
	f.now.Add(int64(time.Second) + 1)
	if _, err := s.Broadcast(t.Context(), f.player, f.key, "hello"); err != nil {
		t.Fatalf("boundary reset: %v", err)
	}
	if calls.Load() != 3 {
		t.Fatalf("quota denial invoked broker: %d", calls.Load())
	}
}

func TestBroadcastClassifiesBeforeAndAfterInvocation(t *testing.T) {
	t.Run("publisher error and cancellation on confirmed return are unknown not safe retry", func(t *testing.T) {
		for _, cancelAfterCall := range []bool{false, true} {
			f := setup(t)
			f.cfg.PublicationsPerWindow = 1
			ctx, cancel := context.WithCancel(t.Context())
			var calls int
			s := build(t, f, func(_ context.Context, _ channel.RoutingKey, _ []byte) error {
				calls++
				if cancelAfterCall {
					cancel()
					return nil
				}
				return errors.New("internal broker error")
			})
			provision(t, s, f, f.key)
			id, err := s.Broadcast(ctx, f.player, f.key, "hello")
			cancel()
			if id.String() != "" || !errors.Is(err, ErrPublicationUnconfirmed) || calls != 1 {
				t.Fatalf("post-invocation must not claim success: id=%q err=%v calls=%d", id.String(), err, calls)
			}
			var limited RateLimited
			if _, err := s.Broadcast(t.Context(), f.player, f.key, "hello"); !errors.As(err, &limited) || calls != 1 {
				t.Fatalf("unknown spent quota and no internal retry: %v, %d", err, calls)
			}
		}
	})

	t.Run("successful result after effective deadline is unconfirmed", func(t *testing.T) {
		f := setup(t)
		ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
		defer cancel()
		parentDeadline, _ := ctx.Deadline()
		calls := 0
		s := build(t, f, func(op context.Context, _ channel.RoutingKey, _ []byte) error {
			calls++
			if deadline, _ := op.Deadline(); !deadline.Equal(parentDeadline) {
				t.Errorf("broker deadline expanded parent: got %v want %v", deadline, parentDeadline)
			}
			<-op.Done()
			return nil
		})
		provision(t, s, f, f.key)
		id, err := s.Broadcast(ctx, f.player, f.key, "hello")
		if id.String() != "" || !errors.Is(err, ErrPublicationUnconfirmed) || calls != 1 {
			t.Fatalf("late result: id=%q err=%v calls=%d", id.String(), err, calls)
		}
	})

	t.Run("scope and revision are checked again after content", func(t *testing.T) {
		f := setup(t)
		var s *Service
		f.cfg.CheckContent = func(ctx context.Context, _ Player, _ channel.RoutingKey, _ string) error {
			_, err := s.Archive(ctx, f.manager, f.key, 1)
			return err
		}
		s = build(t, f, func(context.Context, channel.RoutingKey, []byte) error {
			t.Error("stale admission reached broker")
			return nil
		})
		provision(t, s, f, f.key)
		if id, err := s.Broadcast(t.Context(), f.player, f.key, "hello"); id.String() != "" || !errors.Is(err, ErrDenied) {
			t.Fatalf("archive during preflight: %q, %v", id.String(), err)
		}
	})

	t.Run("content or pre-call cancellation has no broker effect", func(t *testing.T) {
		for _, cancelBeforeCall := range []bool{false, true} {
			f := setup(t)
			ctx, cancel := context.WithCancel(t.Context())
			f.cfg.CheckContent = func(context.Context, Player, channel.RoutingKey, string) error {
				if cancelBeforeCall {
					cancel()
					return nil
				}
				return ErrDenied
			}
			s := build(t, f, func(context.Context, channel.RoutingKey, []byte) error {
				t.Error("stopped precondition reached broker")
				return nil
			})
			provision(t, s, f, f.key)
			want := ErrDenied
			if cancelBeforeCall {
				want = ErrUnavailable
			}
			id, err := s.Broadcast(ctx, f.player, f.key, "hello")
			cancel()
			if id.String() != "" || !errors.Is(err, want) {
				t.Fatalf("before call: id=%q err=%v", id.String(), err)
			}
		}
	})
}

func TestConcurrentBroadcastQuota(t *testing.T) {
	f := setup(t)
	var calls atomic.Int32
	s := build(t, f, func(context.Context, channel.RoutingKey, []byte) error {
		calls.Add(1)
		return nil
	})
	provision(t, s, f, f.key)
	const n = 16
	errs := collect(n, func() error {
		_, err := s.Broadcast(t.Context(), f.player, f.key, "hello")
		return err
	})
	var limited, succeeded int
	for _, err := range errs {
		var rate RateLimited
		switch {
		case err == nil:
			succeeded++
		case errors.As(err, &rate) && rate.RetryAfter == f.cfg.Window:
			limited++
		default:
			t.Fatalf("unexpected outcome: %v", err)
		}
	}
	if succeeded != f.cfg.PublicationsPerWindow || limited != n-succeeded || int(calls.Load()) != succeeded {
		t.Fatalf("success=%d rate=%d calls=%d", succeeded, limited, calls.Load())
	}
}

func TestSeparateGrantsAndExactEncodedSize(t *testing.T) {
	for _, broadcastOnly := range []bool{true, false} {
		f := setup(t)
		f.cfg.AllowSubscribe = !broadcastOnly
		f.cfg.AllowBroadcast = broadcastOnly
		s := build(t, f, func(context.Context, channel.RoutingKey, []byte) error {
			t.Error("invalid or unauthorized broadcast reached broker")
			return nil
		})
		provision(t, s, f, f.key)
		if err := s.AuthorizeSubscribe(t.Context(), f.player, f.key); (broadcastOnly && !errors.Is(err, ErrDenied)) || (!broadcastOnly && err != nil) {
			t.Fatalf("subscribe grant: %v", err)
		}
		want := ErrDenied
		if broadcastOnly {
			want = ErrInvalid
		}
		if _, err := s.Broadcast(t.Context(), f.player, f.key, strings.Repeat("<", 4096)); !errors.Is(err, want) {
			t.Fatalf("broadcast grant and escaped limit: %v", err)
		}
	}
}

func collect(n int, fn func() error) []error {
	out := make([]error, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			out[i] = fn()
		}()
	}
	close(start)
	wg.Wait()
	return out
}

func assertCounts(t *testing.T, errs []error, successCount, failCount int, failure error) {
	t.Helper()
	for _, err := range errs {
		if err == nil {
			successCount--
		} else if errors.Is(err, failure) {
			failCount--
		} else {
			t.Fatalf("unexpected outcome: %v", err)
		}
	}
	if successCount != 0 || failCount != 0 {
		t.Fatalf("incorrect number of results: %d successful and %d failed remaining", successCount, failCount)
	}
}
