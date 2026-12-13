package send_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
)

type checkFunc func(context.Context, send.VerifiedActor, channel.WorldChannelKey) error

func (f checkFunc) AuthorizeSend(ctx context.Context, actor send.VerifiedActor, route channel.WorldChannelKey) error {
	return f(ctx, actor, route)
}

type appendFunc func(context.Context, channel.WorldChannelKey, string, string, message.Envelope) (send.CommitReceipt, error)

func (f appendFunc) Append(ctx context.Context, route channel.WorldChannelKey, actor, key string, e message.Envelope) (send.CommitReceipt, error) {
	return f(ctx, route, actor, key, e)
}

var accepted = time.Date(2026, 12, 11, 15, 0, 0, 123, time.FixedZone("test", 3600))

func requireID(t *testing.T, name string) message.ID {
	t.Helper()
	id, err := message.ParseID(name)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func route(t *testing.T, tenant, topic string) channel.WorldChannelKey {
	t.Helper()
	a, err := channel.ParseTenantID(tenant)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := channel.ParseWorldID("world")
	c, err := channel.ParseChannelID(topic)
	if err != nil {
		t.Fatal(err)
	}
	k, err := channel.NewWorldChannelKey(a, b, c)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func config() send.Config {
	var seq atomic.Uint64
	return send.Config{Timeout: time.Second, Now: func() time.Time { return accepted },
		NewID: func(context.Context) (message.ID, error) {
			return message.ParseID(fmt.Sprintf("generated-%08d", seq.Add(1)))
		}}
}

func app(t *testing.T, auth send.Authorizer, store send.Appender, cfg send.Config) *send.Service {
	t.Helper()
	service, err := send.New(auth, store, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func mem(t *testing.T, records int) (*memory.Repository, send.Appender) {
	t.Helper()
	r, err := memory.NewRepository(memory.Config{MaxRecords: records, MaxAttempts: 2, Now: time.Now})
	if err != nil {
		t.Fatal(err)
	}
	a, err := memory.NewSendAppender(r)
	if err != nil {
		t.Fatal(err)
	}
	return r, a
}

func checkErr(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("err = %v, want %v", got, want)
	}
}

func TestSendAcceptanceAndReplayReauthorize(t *testing.T) {
	store, adapter := mem(t, 2)
	r := route(t, "tenant-a", "first")
	actor := send.VerifiedActor{Tenant: r.Tenant(), Subject: "verified-account"}
	cmd := send.Command{Route: r, IdempotencyKey: "client-key", Body: "hello"}
	var checks int
	deny := false
	phase := "need-id"
	cfg := config()
	baseAllocator := cfg.NewID
	cfg.NewID = func(ctx context.Context) (message.ID, error) {
		if phase != "need-id" {
			t.Fatal("stale grant reused")
		}
		phase = "need-policy"
		return baseAllocator(ctx)
	}
	clock := accepted
	cfg.Now = func() time.Time { return clock }
	s := app(t, checkFunc(func(ctx context.Context, got send.VerifiedActor, gotRoute channel.WorldChannelKey) error {
		checks++
		if phase != "need-policy" || got != actor || gotRoute != r {
			t.Fatalf("authority got incorrect actor/route or order: %v %v %v", got, gotRoute, phase)
		}
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > cfg.Timeout {
			t.Fatal("missing bounded authorization deadline")
		}
		if deny {
			phase = "need-id"
			return errors.New("private authority detail")
		}
		phase = "need-append"
		return nil
	}), appendFunc(func(ctx context.Context, gotRoute channel.WorldChannelKey, subject, key string, e message.Envelope) (send.CommitReceipt, error) {
		if phase != "need-append" || subject != actor.Subject || key != cmd.IdempotencyKey || gotRoute != r {
			t.Fatal("write did not follow a fresh grant with correct identity")
		}
		phase = "need-id"
		return adapter.Append(ctx, gotRoute, subject, key, e)
	}), cfg)
	first, err := s.Send(t.Context(), actor, cmd)
	checkErr(t, err, nil)
	if first.MessageID.String() != "generated-00000001" || first.AcceptedAt != accepted.UTC() ||
		!first.Delivery.Has(message.Accepted) {
		t.Fatalf("unexpected acceptance = %+v", first)
	}
	for _, milestone := range []message.Milestone{message.Persisted, message.Published, message.Delivered, message.Read} {
		if first.Delivery.Has(milestone) {
			t.Fatalf("volatile write claimed milestone %v", milestone)
		}
	}
	clock = clock.Add(time.Hour)
	second, err := s.Send(t.Context(), actor, cmd)
	if err != nil || second != first || checks != 2 {
		t.Fatalf("authorized replay=%+v, %v, checks=%d", second, err, checks)
	}
	deny = true
	if got, err := s.Send(t.Context(), actor, cmd); got != (send.Result{}) || !errors.Is(err, send.ErrDenied) || strings.Contains(err.Error(), "private") || checks != 3 {
		t.Fatalf("revoked replay=%+v, %v, checks=%d", got, err, checks)
	}
	if _, found, _ := store.Lookup(t.Context(), r.Tenant(), requireID(t, "generated-00000002")); found {
		t.Fatal("replay wrote a new envelope")
	}
	items, err := store.ClaimDue(t.Context(), r.Tenant(), "reader", 2, time.Second)
	if err != nil || len(items) != 1 || items[0].Entry.Envelope.ID() != first.MessageID {
		t.Fatalf("outbox = %+v, %v", items, err)
	}
}

func TestValidationBlocksPolicyAndMutation(t *testing.T) {
	store, a := mem(t, 10)
	r := route(t, "tenant-a", "topic")
	other := route(t, "tenant-b", "topic")
	valid := send.VerifiedActor{Tenant: r.Tenant(), Subject: "subject"}
	ctx := t.Context()
	s := app(t, checkFunc(func(context.Context, send.VerifiedActor, channel.WorldChannelKey) error {
		t.Error("invalid input reached policy")
		return nil
	}), a, config())
	for _, tt := range []struct {
		name  string
		actor send.VerifiedActor
		cmd   send.Command
		want  error
	}{
		{"missing actor", send.VerifiedActor{}, send.Command{Route: r, IdempotencyKey: "key", Body: "body"}, send.ErrDenied},
		{"invalid subject", send.VerifiedActor{r.Tenant(), "bad subject"}, send.Command{Route: r, IdempotencyKey: "key", Body: "body"}, send.ErrDenied},
		{"cross tenant", valid, send.Command{Route: other, IdempotencyKey: "key", Body: "body"}, send.ErrDenied},
		{"invalid route", valid, send.Command{Route: channel.WorldChannelKey{}, IdempotencyKey: "key", Body: "body"}, send.ErrInvalid},
		{"missing idempotency key", valid, send.Command{Route: r, IdempotencyKey: "", Body: "body"}, send.ErrInvalid},
		{"whitespace body", valid, send.Command{Route: r, IdempotencyKey: "key", Body: "  \n"}, send.ErrInvalid},
		{"invalid utf8", valid, send.Command{Route: r, IdempotencyKey: "key", Body: string([]byte{0xff})}, send.ErrInvalid},
		{"oversized", valid, send.Command{Route: r, IdempotencyKey: "key", Body: strings.Repeat("x", 17000)}, send.ErrInvalid},
		{"escapes exceed wire size", valid, send.Command{Route: r, IdempotencyKey: "key", Body: strings.Repeat("<", 4000)}, send.ErrInvalid},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := s.Send(ctx, tt.actor, tt.cmd)
			checkErr(t, err, tt.want)
			if got != (send.Result{}) {
				t.Fatal("invalid send returned acceptance")
			}
		})
	}
	for _, scope := range []channel.WorldChannelKey{r, other} {
		out, err := store.ClaimDue(ctx, scope.Tenant(), "observer", 10, time.Second)
		if err != nil || len(out) != 0 {
			t.Fatal("invalid send mutated memory")
		}
	}
}

func TestBoundedPolicyAndStoreFailures(t *testing.T) {
	r := route(t, "tenant", "topic")
	actor := send.VerifiedActor{r.Tenant(), "actor"}
	cmd := send.Command{Route: r, IdempotencyKey: "key", Body: "body"}
	allow := checkFunc(func(context.Context, send.VerifiedActor, channel.WorldChannelKey) error { return nil })
	noWrite := appendFunc(func(context.Context, channel.WorldChannelKey, string, string, message.Envelope) (send.CommitReceipt, error) {
		t.Error("unexpected write")
		return send.CommitReceipt{}, nil
	})

	t.Run("missing policy rejected", func(t *testing.T) {
		s, err := send.New(nil, noWrite, config())
		if s != nil || !errors.Is(err, send.ErrDenied) {
			t.Fatalf("nil authorization = %+v, %v", s, err)
		}
		_, err = (&send.Service{}).Send(t.Context(), actor, cmd)
		checkErr(t, err, send.ErrDenied)
		if _, err := send.New(allow, nil, config()); !errors.Is(err, send.ErrInvalid) {
			t.Fatal("missing store accepted")
		}
		if _, err := memory.NewSendAppender(nil); !errors.Is(err, send.ErrInvalid) {
			t.Fatal("missing memory repository accepted")
		}
	})
	t.Run("late grant can't write", func(t *testing.T) {
		cfg := config()
		cfg.Timeout = 15 * time.Millisecond
		late := checkFunc(func(ctx context.Context, _ send.VerifiedActor, _ channel.WorldChannelKey) error {
			<-ctx.Done()
			return nil
		})
		_, err := app(t, late, noWrite, cfg).Send(t.Context(), actor, cmd)
		checkErr(t, err, send.ErrUnavailable)
		checkErr(t, err, context.DeadlineExceeded)
	})
	t.Run("pre-canceled and nil contexts", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		s := app(t, allow, noWrite, config())
		_, err := s.Send(ctx, actor, cmd)
		checkErr(t, err, send.ErrUnavailable)
		checkErr(t, err, context.Canceled)
		_, err = s.Send(nil, actor, cmd)
		checkErr(t, err, send.ErrInvalid)
	})
	t.Run("id source failure and empty time", func(t *testing.T) {
		cfg := config()
		cfg.NewID = func(context.Context) (message.ID, error) { return message.ID{}, errors.New("private source") }
		_, err := app(t, allow, noWrite, cfg).Send(t.Context(), actor, cmd)
		checkErr(t, err, send.ErrUnavailable)
		cfg = config()
		cfg.Now = func() time.Time { return time.Time{} }
		_, err = app(t, allow, noWrite, cfg).Send(t.Context(), actor, cmd)
		checkErr(t, err, send.ErrUnavailable)
	})
	t.Run("uncertain commit and malformed receipt", func(t *testing.T) {
		for _, tc := range []struct {
			receipt send.CommitReceipt
			err     error
		}{
			{send.CommitReceipt{}, errors.New("private storage")},
			{send.CommitReceipt{Route: route(t, "foreign", "topic")}, nil},
			{send.CommitReceipt{Route: r}, nil},
		} {
			s := app(t, allow, appendFunc(func(context.Context, channel.WorldChannelKey, string, string, message.Envelope) (send.CommitReceipt, error) {
				return tc.receipt, tc.err
			}), config())
			got, err := s.Send(t.Context(), actor, cmd)
			if got != (send.Result{}) || !errors.Is(err, send.ErrUnavailable) || strings.Contains(err.Error(), "private") {
				t.Fatalf("invalid commit = %+v, %v", got, err)
			}
		}
	})
	t.Run("conflict and capacity", func(t *testing.T) {
		_, mr := mem(t, 1)
		s := app(t, allow, mr, config())
		_, err := s.Send(t.Context(), actor, cmd)
		checkErr(t, err, nil)
		_, err = s.Send(t.Context(), actor, send.Command{Route: r, IdempotencyKey: cmd.IdempotencyKey, Body: "changed body"})
		checkErr(t, err, send.ErrConflict)
		_, err = s.Send(t.Context(), actor, send.Command{Route: r, IdempotencyKey: "another-key", Body: cmd.Body})
		checkErr(t, err, send.ErrUnavailable)
	})
}

func TestConcurrentSameKeyAndDifferentActorScopes(t *testing.T) {
	store, a := mem(t, 3)
	r := route(t, "tenant", "topic")
	first := send.VerifiedActor{r.Tenant(), "first"}
	second := send.VerifiedActor{r.Tenant(), "second"}
	cmd := send.Command{Route: r, IdempotencyKey: "shared-key", Body: "same body"}
	const n = 24
	var checks atomic.Int64
	s := app(t, checkFunc(func(_ context.Context, actor send.VerifiedActor, route channel.WorldChannelKey) error {
		if route != r || (actor != first && actor != second) {
			t.Error("wrong subject/route")
		}
		checks.Add(1)
		return nil
	}), a, config())
	var wg sync.WaitGroup
	results := make(chan send.Result, n)
	for range n {
		wg.Go(func() {
			got, err := s.Send(t.Context(), first, cmd)
			if err != nil {
				t.Error(err)
			}
			results <- got
		})
	}
	wg.Wait()
	close(results)
	prior := <-results
	for result := range results {
		if result != prior || result.MessageID.String() == "" {
			t.Fatal("concurrent replay did not return one original ID")
		}
	}
	other, err := s.Send(t.Context(), second, cmd)
	if err != nil || other.MessageID == prior.MessageID || checks.Load() != n+1 {
		t.Fatalf("actor scope leaked: %+v, %v", other, err)
	}
	jobs, err := store.ClaimDue(t.Context(), r.Tenant(), "reader", 3, time.Second)
	if err != nil || len(jobs) != 2 {
		t.Fatalf("claim entries = %d, %v", len(jobs), err)
	}
}

func TestContentDeniedBeforeAppenderOnEveryRetry(t *testing.T) {
	route := route(t, "tenant", "topic")
	actor := send.VerifiedActor{Tenant: route.Tenant(), Subject: "player"}
	cmd := send.Command{Route: route, IdempotencyKey: "same-key", Body: "deny"}
	cfg := config()
	checks, writes, grants := 0, 0, 0
	cfg.CheckContent = func(_ context.Context, body string) error {
		checks++
		if body == "deny" {
			return errors.New("private policy detail")
		}
		return nil
	}
	_, store := mem(t, 2)
	service := app(t, checkFunc(func(context.Context, send.VerifiedActor, channel.WorldChannelKey) error {
		grants++
		return nil
	}), appendFunc(func(ctx context.Context, k channel.WorldChannelKey, actor, key string, e message.Envelope) (send.CommitReceipt, error) {
		writes++
		return store.Append(ctx, k, actor, key, e)
	}), cfg)
	ctx := t.Context()
	if got, err := service.Send(ctx, actor, cmd); got != (send.Result{}) || err != send.ErrDenied || writes != 0 {
		t.Fatalf("rejected first send touched acceptance: %v", err)
	}
	allowed := cmd
	allowed.Body = "allowed"
	first, err := service.Send(ctx, actor, allowed)
	if err != nil || !first.Delivery.Has(message.Accepted) {
		t.Fatalf("rejection reserved key: %v", err)
	}
	if got, err := service.Send(ctx, actor, cmd); got != (send.Result{}) || err != send.ErrDenied || writes != 1 {
		t.Fatalf("rejected retry read acceptance: %v", err)
	}
	if got, err := service.Send(ctx, actor, allowed); got != first || err != nil || writes != 2 || checks != 4 || grants != 4 {
		t.Fatalf("exact allowed replay lost original receipt or bypassed current checks: %v", err)
	}
}
