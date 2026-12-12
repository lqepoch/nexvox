package dispatch

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/outbox"
	"github.com/lqepoch/nexvox/internal/app/publication"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
)

type publishFunc func(context.Context, channel.WorldChannelKey, []byte) error

func (fn publishFunc) Publish(ctx context.Context, route channel.WorldChannelKey, body []byte) error {
	return fn(ctx, route, body)
}

type fakeOutbox struct {
	*memory.Repository
	claim func(context.Context, channel.TenantID, string, int, time.Duration) ([]memory.Claim, error)
	ack   func(context.Context, memory.Claim) error
	retry func(context.Context, memory.Claim, time.Duration) error
}

func (f fakeOutbox) ClaimDue(ctx context.Context, tenant channel.TenantID, owner string, limit int, lease time.Duration) ([]outbox.Claim, error) {
	if f.claim == nil {
		return f.Repository.DispatchOutbox().ClaimDue(ctx, tenant, owner, limit, lease)
	}
	claims, err := f.claim(ctx, tenant, owner, limit, lease)
	out := make([]outbox.Claim, len(claims))
	for i, c := range claims {
		out[i] = c
	}
	return out, err
}

func (f fakeOutbox) Acknowledge(ctx context.Context, c outbox.Claim) error {
	if f.ack != nil {
		return f.ack(ctx, c.(memory.Claim))
	}
	return f.Repository.DispatchOutbox().Acknowledge(ctx, c)
}

func (f fakeOutbox) Retry(ctx context.Context, c outbox.Claim, delay time.Duration) error {
	if f.retry != nil {
		return f.retry(ctx, c.(memory.Claim), delay)
	}
	return f.Repository.DispatchOutbox().Retry(ctx, c, delay)
}

func scope(t *testing.T, tenant string) channel.WorldChannelKey {
	t.Helper()
	a, err := channel.ParseTenantID(tenant)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := channel.ParseWorldID("world")
	c, _ := channel.ParseChannelID("channel")
	key, err := channel.NewWorldChannelKey(a, b, c)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func env(t *testing.T, id, body string, at time.Time) message.Envelope {
	t.Helper()
	key, err := message.ParseID(id)
	if err != nil {
		t.Fatal(err)
	}
	e, err := message.NewEnvelope(key, body, at)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func fixture(t *testing.T, batch, attempts int) (*memory.Repository, channel.WorldChannelKey, Config, *time.Time) {
	t.Helper()
	now := time.Now()
	store, err := memory.NewRepository(memory.Config{MaxRecords: 64, MaxAttempts: attempts, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	route := scope(t, "tenant")
	return store, route, Config{Tenant: route.Tenant(), WorkerID: "w1", BatchSize: batch, Lease: time.Second, PublishTimeout: 250 * time.Millisecond, RetryDelay: time.Millisecond}, &now
}

func appendMessage(t *testing.T, store *memory.Repository, route channel.WorldChannelKey, id, body string) message.ID {
	t.Helper()
	e := env(t, id, body, time.Date(2026, 12, 11, 0, 0, 0, 123, time.UTC))
	_, err := store.Append(t.Context(), route, "actor", id, e)
	if err != nil {
		t.Fatal(err)
	}
	return e.ID()
}

func mustNew(t *testing.T, store outbox.Store, publisher Publisher, cfg Config) *Dispatcher {
	t.Helper()
	d, err := New(store, publisher, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func assertState(t *testing.T, s *memory.Repository, route channel.WorldChannelKey, id message.ID, want memory.State) {
	t.Helper()
	got, ok, err := s.Lookup(t.Context(), route.Tenant(), id)
	if err != nil || !ok || got.State != want {
		t.Fatalf("state for %v = %v, %t, %v; want %v", id, got.State, ok, err, want)
	}
}

func TestRunOnceBoundsTenantOrdersLeasesAndEncodesStableJSON(t *testing.T) {
	store, route, cfg, _ := fixture(t, 2, 2)
	m1 := appendMessage(t, store, route, "m1", "first")
	m2 := appendMessage(t, store, route, "m2", "second")
	m3 := appendMessage(t, store, route, "m3", "third")
	foreign := scope(t, "foreign")
	foreignMessage := appendMessage(t, store, foreign, "m1", "foreign")
	claims, completed := 0, 0
	spy := fakeOutbox{
		Repository: store,
		claim: func(ctx context.Context, tenant channel.TenantID, owner string, limit int, lease time.Duration) ([]memory.Claim, error) {
			if claims != completed || limit != 1 || tenant != route.Tenant() || owner != cfg.WorkerID || lease != cfg.Lease {
				t.Fatal("dispatcher pre-leased, exceeded limits, or used the wrong tenant")
			}
			claims++
			return store.ClaimDue(ctx, tenant, owner, limit, lease)
		},
		ack: func(ctx context.Context, c memory.Claim) error {
			completed++
			return store.Acknowledge(ctx, c)
		},
	}
	pub := publishFunc(func(ctx context.Context, gotRoute channel.WorldChannelKey, payload []byte) error {
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > cfg.PublishTimeout || gotRoute != route {
			t.Fatal("publication has no bounded context or route was changed")
		}
		id, body := "m1", "first"
		if claims == 2 {
			id, body = "m2", "second"
		}
		want := fmt.Sprintf(`{"message_id":%q,"body":%q,"accepted_at":"2026-12-11T00:00:00.000000123Z"}`, id, body)
		if string(payload) != want {
			t.Fatalf("publication = %q, want %q", payload, want)
		}
		return nil
	})
	d := mustNew(t, spy, pub, cfg)
	got, err := d.RunOnce(t.Context())
	if err != nil || got != (Stats{Claimed: 2, Acknowledged: 2}) {
		t.Fatalf("stats = %+v, %v", got, err)
	}
	assertState(t, store, route, m1, memory.Published)
	assertState(t, store, route, m2, memory.Published)
	assertState(t, store, route, m3, memory.Pending)
	assertState(t, store, foreign, foreignMessage, memory.Pending)
}

func TestAmbiguousPublishRetriesSameJSONAndDoesNotAcknowledgeLateSuccess(t *testing.T) {
	for _, mode := range []string{"error", "late nil"} {
		t.Run(mode, func(t *testing.T) {
			store, route, cfg, now := fixture(t, 1, 2)
			cfg.PublishTimeout = 20 * time.Millisecond
			id := appendMessage(t, store, route, "m1", "hello")
			private := errors.New("private broker response")
			var payloads []string
			d := mustNew(t, store.DispatchOutbox(), publishFunc(func(ctx context.Context, _ channel.WorldChannelKey, body []byte) error {
				payloads = append(payloads, string(body))
				if len(payloads) > 1 {
					return nil
				}
				if mode == "error" {
					return private
				}
				<-ctx.Done()
				return nil
			}), cfg)
			first, err := d.RunOnce(t.Context())
			if !errors.Is(err, ErrPublish) || strings.Contains(err.Error(), private.Error()) || first != (Stats{Claimed: 1, RetryRecorded: 1}) {
				t.Fatalf("first poll = %+v, %v", first, err)
			}
			assertState(t, store, route, id, memory.Pending)
			*now = now.Add(cfg.RetryDelay)
			second, err := d.RunOnce(t.Context())
			if err != nil || second != (Stats{Claimed: 1, Acknowledged: 1}) || len(payloads) != 2 || payloads[0] != payloads[1] {
				t.Fatalf("replay lost stable payload: %+v, %v, %q", second, err, payloads)
			}
			assertState(t, store, route, id, memory.Published)
		})
	}
}

func TestExpiredFenceAndCancellationNeverAcknowledge(t *testing.T) {
	for _, mode := range []string{"lost lease", "cancel publish", "settlement error"} {
		t.Run(mode, func(t *testing.T) {
			store, route, cfg, now := fixture(t, 2, 2)
			id := appendMessage(t, store, route, "m1", "hello")
			next := appendMessage(t, store, route, "m2", "still pending")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var acknowledgments int
			spy := fakeOutbox{Repository: store, ack: func(ctx context.Context, c memory.Claim) error {
				acknowledgments++
				if mode == "settlement error" {
					return errors.New("storage failure")
				}
				return store.Acknowledge(ctx, c)
			}}
			d := mustNew(t, spy, publishFunc(func(_ context.Context, _ channel.WorldChannelKey, _ []byte) error {
				switch mode {
				case "lost lease":
					*now = now.Add(cfg.Lease)
				case "cancel publish":
					cancel()
				}
				return nil
			}), cfg)
			got, err := d.RunOnce(ctx)
			if !errors.Is(err, ErrSettle) || got != (Stats{Claimed: 1}) {
				t.Fatalf("uncertain settlement = %+v, %v", got, err)
			}
			if mode == "cancel publish" && (!errors.Is(err, context.Canceled) || acknowledgments != 0) {
				t.Fatal("acknowledgment attempted after parent cancellation")
			}
			assertState(t, store, route, id, memory.Leased)
			assertState(t, store, route, next, memory.Pending)
		})
	}
}

func TestUnportableStoredPayloadRetriesWithoutPublishing(t *testing.T) {
	store, route, cfg, _ := fixture(t, 2, 1)
	poison := appendMessage(t, store, route, "poison", strings.Repeat("<", 4096))
	valid := appendMessage(t, store, route, "valid", "valid")
	calls := 0
	d := mustNew(t, store.DispatchOutbox(), publishFunc(func(context.Context, channel.WorldChannelKey, []byte) error {
		calls++
		return nil
	}), cfg)
	got, err := d.RunOnce(t.Context())
	if !errors.Is(err, publication.ErrPayload) || got != (Stats{Claimed: 2, Acknowledged: 1, RetryRecorded: 1}) || calls != 1 {
		t.Fatalf("poison handling prevented valid publish: %+v, %v, calls=%d", got, err, calls)
	}
	assertState(t, store, route, poison, memory.Exhausted)
	assertState(t, store, route, valid, memory.Published)
}

func TestInvalidClaimAndConfigNeverPublish(t *testing.T) {
	store, route, cfg, now := fixture(t, 1, 2)
	pub := publishFunc(func(context.Context, channel.WorldChannelKey, []byte) error {
		t.Error("invalid input reached publisher")
		return nil
	})
	for _, invalid := range []Config{
		{}, {Tenant: route.Tenant(), WorkerID: "bad worker", BatchSize: 1, Lease: time.Second, PublishTimeout: time.Millisecond, RetryDelay: time.Second},
		{Tenant: route.Tenant(), WorkerID: "w", BatchSize: 65, Lease: time.Second, PublishTimeout: time.Millisecond, RetryDelay: time.Second},
		{Tenant: route.Tenant(), WorkerID: "w", BatchSize: 1, Lease: time.Second, PublishTimeout: time.Second, RetryDelay: time.Second},
	} {
		if _, err := New(store.DispatchOutbox(), pub, invalid); !errors.Is(err, ErrConfig) {
			t.Fatal("invalid configuration accepted")
		}
	}

	for _, test := range []struct {
		name  string
		batch []memory.Claim
		err   error
	}{
		{"foreign", []memory.Claim{{Entry: memory.Entry{Route: scope(t, "other"), State: memory.Leased, Attempts: 1}, ExpiresAt: now.Add(time.Second)}}, nil},
		{"too many", make([]memory.Claim, 2), nil},
		{"backend error", nil, errors.New("private")},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := fakeOutbox{Repository: store, claim: func(context.Context, channel.TenantID, string, int, time.Duration) ([]memory.Claim, error) {
				return test.batch, test.err
			}}
			d := mustNew(t, f, pub, cfg)
			_, err := d.RunOnce(t.Context())
			if !errors.Is(err, ErrClaim) || strings.Contains(err.Error(), "private") {
				t.Fatalf("claim error = %v", err)
			}
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	d := mustNew(t, store.DispatchOutbox(), pub, cfg)
	if got, err := d.RunOnce(ctx); got != (Stats{}) || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled run = %+v, %v", got, err)
	}
	if got, err := d.RunOnce(t.Context()); got != (Stats{}) || err != nil {
		t.Fatalf("empty run = %+v, %v", got, err)
	}
}

func TestConcurrentDispatchersNeverShareAnActiveLease(t *testing.T) {
	store, route, cfg, _ := fixture(t, 2, 2)
	const n = 20
	for i := range n {
		appendMessage(t, store, route, fmt.Sprintf("m%d", i), "hello")
	}
	var mu sync.Mutex
	emitted := make(map[string]int, n)
	pub := publishFunc(func(_ context.Context, _ channel.WorldChannelKey, b []byte) error {
		mu.Lock()
		defer mu.Unlock()
		emitted[string(b)]++
		return nil
	})
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			cfg := cfg
			cfg.WorkerID = fmt.Sprintf("w%d", i)
			d, err := New(store.DispatchOutbox(), pub, cfg)
			if err == nil {
				_, err = d.RunOnce(t.Context())
			}
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if len(emitted) != n {
		t.Fatalf("emitted %d distinct messages, want %d", len(emitted), n)
	}
	for _, count := range emitted {
		if count != 1 {
			t.Fatal("simultaneous dispatchers published a duplicate under a fresh lease")
		}
	}
}

func TestDispatchContextCurrentUsesEffectivePublishDeadline(t *testing.T) {
	effective := time.Now().Add(time.Minute)
	parent, stopParent := context.WithDeadline(context.Background(), effective)
	defer stopParent()
	requested := effective.Add(time.Minute)
	child, stopChild := context.WithDeadline(parent, requested)
	defer stopChild()
	if !dispatchContextCurrent(child, effective.Add(-time.Nanosecond)) ||
		dispatchContextCurrent(child, effective) ||
		dispatchContextCurrent(child, effective.Add(time.Nanosecond)) {
		t.Fatal("effective parent deadline must be exclusive")
	}
	stopChild()
	if dispatchContextCurrent(child, effective.Add(-time.Nanosecond)) {
		t.Fatal("canceled context appeared current")
	}
	open, stopOpen := context.WithDeadline(context.Background(), requested)
	defer stopOpen()
	if !dispatchContextCurrent(open, effective) || dispatchContextCurrent(open, requested) {
		t.Fatal("with an open parent the requested deadline governs")
	}
}

// deadlineWithoutSignal holds its deadline while modeling a timer not yet signalled.
// deadlineWithoutSignal 模拟截止时间已到但计时器尚未发出取消信号。
type deadlineWithoutSignal struct {
	context.Context
	deadline time.Time
}

func (c deadlineWithoutSignal) Deadline() (time.Time, bool) { return c.deadline, true }

func TestRunOnceDoesNotClaimAfterUnsignalledEffectiveDeadline(t *testing.T) {
	store, _, cfg, _ := fixture(t, 1, 2)
	var claims int
	f := fakeOutbox{
		Repository: store,
		claim: func(context.Context, channel.TenantID, string, int, time.Duration) ([]memory.Claim, error) {
			claims++
			return nil, nil
		},
	}
	d := mustNew(t, f, publishFunc(func(context.Context, channel.WorldChannelKey, []byte) error {
		t.Error("empty outbox must not publish")
		return nil
	}), cfg)
	expired := deadlineWithoutSignal{Context: t.Context(), deadline: time.Now().Add(-time.Second)}
	stats, err := d.RunOnce(expired)
	if !errors.Is(err, ErrClaim) || stats != (Stats{}) || claims != 0 {
		t.Fatalf("expired request reached claim: calls=%d, stats=%+v, err=%v", claims, stats, err)
	}
	stats, err = d.RunOnce(t.Context())
	if err != nil || stats != (Stats{}) || claims != 1 {
		t.Fatalf("current request did not claim once: calls=%d, stats=%+v, err=%v", claims, stats, err)
	}
}

func TestDispatchKeepsOwnedLeaseWhenSettlementBudgetElapsedUnsignalled(t *testing.T) {
	store, route, cfg, _ := fixture(t, 1, 2)
	id := appendMessage(t, store, route, "held-lease", "owned fixture")
	leases, err := store.DispatchOutbox().ClaimDue(t.Context(), cfg.Tenant, cfg.WorkerID, 1, cfg.Lease)
	if err != nil || len(leases) != 1 {
		t.Fatal("expected one owned fixture lease")
	}
	c := leases[0]
	snapshot, ok := c.PublicationFor(cfg.Tenant, cfg.WorkerID)
	if !ok {
		t.Fatal("expected an exact owned publication")
	}
	var settlements, publishes int
	f := fakeOutbox{
		Repository: store,
		ack: func(context.Context, memory.Claim) error {
			settlements++
			return nil
		},
		retry: func(context.Context, memory.Claim, time.Duration) error {
			settlements++
			return nil
		},
	}
	d := mustNew(t, f, publishFunc(func(context.Context, channel.WorldChannelKey, []byte) error {
		publishes++
		return nil
	}), cfg)
	ctx := deadlineWithoutSignal{Context: t.Context(), deadline: time.Now().Add(-time.Second)}
	var stats Stats
	var observed bool
	err = d.dispatch(ctx, c, snapshot, &stats, &observed)
	if !errors.Is(err, ErrPublish) || !errors.Is(err, ErrSettle) || publishes != 0 ||
		settlements != 0 || stats != (Stats{}) || observed {
		t.Fatalf("expired lease work reached an external path: publishes=%d, settlements=%d, stats=%+v, err=%v", publishes, settlements, stats, err)
	}
	assertState(t, store, route, id, memory.Leased)
}
