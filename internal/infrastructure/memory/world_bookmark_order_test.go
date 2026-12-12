package memory

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

type orderedBookmarkPolicy struct {
	once   sync.Once
	route  channel.WorldChannelKey
	paused chan struct{}
	resume chan struct{}
}

func (p *orderedBookmarkPolicy) AuthorizeSend(ctx context.Context, actor send.VerifiedActor, route channel.WorldChannelKey) error {
	if route != p.route || actor.Tenant != route.Tenant() {
		return send.ErrDenied
	}
	switch actor.Subject {
	case "publisher-a":
		p.once.Do(func() { close(p.paused) })
		select {
		case <-p.resume:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	case "publisher-b":
		return nil
	default:
		return send.ErrDenied
	}
}

func TestWorldBookmarkCommitOrderIncludesLateAcceptance(t *testing.T) {
	for _, tc := range []struct {
		name    string
		earlier time.Duration
		commit  bool
	}{
		{name: "earlier_timestamp", earlier: time.Second},
		{name: "equal_timestamp_smaller_id"},
		{name: "commit_earlier_timestamp", earlier: time.Second, commit: true},
		{name: "commit_equal_timestamp_smaller_id", commit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tenant, _ := channel.ParseTenantID("tenant")
			world, _ := channel.ParseWorldID("world")
			ch, _ := channel.ParseChannelID("world-chat")
			route, err := channel.NewWorldChannelKey(tenant, world, ch)
			if err != nil {
				t.Fatal(err)
			}
			stamp := time.Unix(1_800_000_000, 0).UTC()
			repo, err := NewRepository(Config{MaxRecords: 8, MaxAttempts: 2, Now: func() time.Time { return stamp }})
			if err != nil {
				t.Fatal(err)
			}
			viewer := history.Actor{Tenant: tenant, Subject: "viewer"}
			mark, err := repo.NewWorldBookmark(WorldBookmarkGrant{Route: route, Actor: viewer, Expires: stamp.Add(time.Minute), CommitOrder: tc.commit})
			if err != nil {
				t.Fatal(err)
			}
			appendTo, err := NewSendAppender(repo)
			if err != nil {
				t.Fatal(err)
			}
			policy := &orderedBookmarkPolicy{route: route, paused: make(chan struct{}), resume: make(chan struct{})}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			build := func(rawID string, at time.Time) (*send.Service, message.ID) {
				t.Helper()
				id, err := message.ParseID(rawID)
				if err != nil {
					t.Fatal(err)
				}
				service, err := send.New(policy, appendTo, send.Config{
					Now:     func() time.Time { return at },
					NewID:   func(context.Context) (message.ID, error) { return id, nil },
					Timeout: 2 * time.Second,
				})
				if err != nil {
					t.Fatal(err)
				}
				return service, id
			}
			serviceA, idA := build("a", stamp.Add(-tc.earlier))
			serviceB, idB := build("z", stamp)

			type outcome struct {
				receipt send.Result
				err     error
			}
			done := make(chan outcome, 1)
			go func() {
				receipt, err := serviceA.Send(ctx, send.VerifiedActor{Tenant: tenant, Subject: "publisher-a"},
					send.Command{Route: route, IdempotencyKey: "key-a", Body: "first envelope"})
				done <- outcome{receipt, err}
			}()

			// A has already built its envelope, but nothing has been appended yet.
			// A 已构建信封，但尚未追加任何记录。
			select {
			case <-policy.paused:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if _, found, err := repo.Lookup(ctx, tenant, idA); found || err != nil {
				t.Fatalf("A committed before release: found=%t err=%v", found, err)
			}
			b, err := serviceB.Send(ctx, send.VerifiedActor{Tenant: tenant, Subject: "publisher-b"},
				send.Command{Route: route, IdempotencyKey: "key-b", Body: "second envelope"})
			if err != nil || b.MessageID != idB || !b.AcceptedAt.Equal(stamp) {
				t.Fatalf("B was not accepted: %v", err)
			}
			if anchor, err := mark.Advance(ctx, viewer, route, idB); err != nil || anchor.ID != idB {
				t.Fatalf("could not pin B: %v", err)
			}
			close(policy.resume)
			select {
			case a := <-done:
				if a.err != nil || a.receipt.MessageID != idA || !a.receipt.AcceptedAt.Equal(stamp.Add(-tc.earlier)) {
					t.Fatalf("A was not accepted after B was pinned: %v", a.err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if entry, found, err := repo.Lookup(ctx, tenant, idA); !found || err != nil || entry.Route != route {
				t.Fatalf("late A missing from exact repository: found=%t err=%v", found, err)
			}
			// The current API is timestamp-ordered, not a count of later commits.
			// 当前 API 按时间戳排序，不统计实际较晚提交的记录。
			expectedCount, expectedAnchor := uint32(0), idB
			if tc.commit {
				expectedCount, expectedAnchor = 1, idA
				again, err := serviceA.Send(ctx, send.VerifiedActor{Tenant: tenant, Subject: "publisher-a"},
					send.Command{Route: route, IdempotencyKey: "key-a", Body: "first envelope"})
				if err != nil || again.MessageID != idA || mark.lastOrdinal != 2 {
					t.Fatalf("exact replay changed the acceptance position: %v", err)
				}
			}
			if count, more, err := mark.Summary(ctx, viewer, route); count != expectedCount || more || err != nil {
				t.Fatalf("unexpected bookmark order summary: count=%d more=%t err=%v", count, more, err)
			}
			if anchor, err := mark.Advance(ctx, viewer, route, idA); err != nil || anchor.ID != expectedAnchor {
				t.Fatalf("unexpected bookmark order anchor: %v", err)
			}
		})
	}
}

func TestWorldBookmarkCommitOrderScopeSetupAndExhaustion(t *testing.T) {
	tenant, _ := channel.ParseTenantID("tenant")
	world, _ := channel.ParseWorldID("world")
	routeFor := func(name string) channel.WorldChannelKey {
		t.Helper()
		id, _ := channel.ParseChannelID(name)
		r, err := channel.NewWorldChannelKey(tenant, world, id)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	route, other := routeFor("world-chat"), routeFor("other")
	stamp := time.Unix(1_800_000_000, 0).UTC()
	cfg := Config{MaxRecords: 8, MaxAttempts: 2, Now: func() time.Time { return stamp }}
	actor := history.Actor{Tenant: tenant, Subject: "viewer"}
	grant := WorldBookmarkGrant{Route: route, Actor: actor, Expires: stamp.Add(time.Minute), CommitOrder: true}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	newRepo := func() *Repository {
		t.Helper()
		repo, err := NewRepository(cfg)
		if err != nil {
			t.Fatal(err)
		}
		return repo
	}
	envelope := func(raw string, at time.Time) message.Envelope {
		t.Helper()
		id, _ := message.ParseID(raw)
		e, err := message.NewEnvelope(id, "sample", at)
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	foreign := envelope("foreign", stamp)
	legacy := newRepo()
	if _, err := legacy.Append(ctx, other, "publisher", "foreign", foreign); err != nil {
		t.Fatal(err)
	}
	if mark, err := legacy.NewWorldBookmark(grant); mark != nil || err != ErrConflict {
		t.Fatal("position mode adopted an existing repository")
	}

	repo := newRepo()
	mark, err := repo.NewWorldBookmark(grant)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(ctx, other, "publisher", "foreign", foreign); err != nil || mark.lastOrdinal != 0 {
		t.Fatal("other route affected position", err)
	}
	if _, err := mark.Advance(ctx, actor, route, foreign.ID()); err != history.ErrNotFound {
		t.Fatal("other route anchor was eligible", err)
	}
	present, future := envelope("present", stamp), envelope("future", stamp.Add(time.Second))
	if _, err := repo.Append(ctx, route, "publisher", "present", present); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(ctx, route, "publisher", "future", future); err != nil {
		t.Fatal(err)
	}
	if _, err := mark.Advance(ctx, actor, route, future.ID()); err != history.ErrNotFound {
		t.Fatal("future anchor was eligible", err)
	}
	if count, more, err := mark.Summary(ctx, actor, route); count != 1 || more || err != nil {
		t.Fatal("future or wrong route affected visible count", count, more, err)
	}
	mark.lastOrdinal = ^uint64(0)
	if got, err := repo.Append(ctx, route, "publisher", "present", present); err != nil || got.Envelope.ID() != present.ID() {
		t.Fatal("overflow broke exact replay", err)
	}
	dropped := envelope("overflow", stamp)
	if _, err := repo.Append(ctx, route, "publisher", "overflow", dropped); err != ErrFull {
		t.Fatal("position wrapped instead of failing closed", err)
	}
	if _, found, err := repo.Lookup(ctx, tenant, dropped.ID()); found || err != nil {
		t.Fatal("overflow created an accepted row", err)
	}
}
