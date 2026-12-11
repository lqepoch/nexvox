package memory

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

func TestAcceptedHistoryPrefixKeepsSnapshotAcrossAppendAndLeaseChanges(t *testing.T) {
	repo, now := fixture(t, 80, 2)
	target := route(t, "local", "world", "shared")
	other := route(t, "local", "world", "other")
	foreign := route(t, "elsewhere", "world", "shared")
	original := mustAppend(t, repo, target, "actor", "original", envelope(t, "earlier", "payload", now.Add(-time.Second))).Envelope
	high := mustAppend(t, repo, target, "actor", "high", envelope(t, "z-tie", "payload", *now)).Envelope
	low := mustAppend(t, repo, target, "actor", "low", envelope(t, "a-tie", "payload", *now)).Envelope
	mustAppend(t, repo, other, "actor", "other", envelope(t, "other-route", "payload", *now))
	mustAppend(t, repo, foreign, "actor", "foreign", envelope(t, "foreign", "payload", *now))
	prefix, err := repo.acceptedPrefix(t.Context(), target.Tenant())
	if err != nil || len(prefix) != 4 || cap(prefix) != len(prefix) {
		t.Fatalf("invalid bounded tenant prefix: %d %v", len(prefix), err)
	}
	query := history.ReadQuery{Actor: history.Actor{Tenant: target.Tenant(), Subject: "viewer"}, Route: target,
		Window: history.Filter{Through: now.Add(time.Second)}, Limit: 2}
	reader, err := NewHistoryReader(repo, []channel.WorldChannelKey{target})
	if err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	errs := make(chan error, 1)
	// Exercise both writes to append-only indexes and mutations of the disjoint
	// lease fields concurrently with repeated scans of the original snapshot.
	// 扫描原前缀时，并发追加索引并变更独立租约字段。
	go func() {
		<-start
		for i := range 32 {
			id, err := message.ParseID(fmt.Sprintf("zz-added-%02d", i))
			if err != nil {
				errs <- err
				return
			}
			e, err := message.NewEnvelope(id, "added", *now)
			if err != nil {
				errs <- err
				return
			}
			if _, err = repo.Append(t.Context(), target, "actor", id.String(), e); err != nil {
				errs <- err
				return
			}
			claims, err := repo.ClaimDue(t.Context(), target.Tenant(), "worker", 1, time.Second)
			if err != nil || len(claims) != 1 {
				errs <- fmt.Errorf("expected one claim: %v", err)
				return
			}
			if err := repo.Acknowledge(t.Context(), claims[0]); err != nil {
				errs <- err
				return
			}
		}
		errs <- nil
	}()
	close(start)
	var reads sync.WaitGroup
	for range 8 {
		reads.Go(func() {
			for range 16 {
				selected, err := selectAcceptedRows(t.Context(), query, prefix)
				sort.Slice(selected, func(i, j int) bool { return newer(selected[i], selected[j]) })
				if err != nil || !slices.Equal([]message.Envelope(selected), []message.Envelope{high, low}) {
					t.Errorf("original snapshot changed after append or lease mutation: %v", err)
					return
				}
			}
		})
	}
	reads.Wait()
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
	next := query
	next.After = history.Anchor{AcceptedAt: low.AcceptedAt(), ID: low.ID()}
	selected, err := selectAcceptedRows(t.Context(), next, prefix)
	if err != nil || !slices.Equal([]message.Envelope(selected), []message.Envelope{original}) {
		t.Fatalf("captured prefix changed keyset semantics: %v", err)
	}
	fresh, err := reader.ReadHistory(t.Context(), query)
	if err != nil || len(fresh) != 2 || fresh[0].ID().String() != "zz-added-31" || fresh[1].ID().String() != "zz-added-30" {
		t.Fatalf("fresh scope did not see newer accepted prefix: %v", err)
	}
}

func TestCanceledAcceptedHistorySelectionReturnsNoPage(t *testing.T) {
	repo, now := fixture(t, 4, 2)
	target := route(t, "local", "world", "shared")
	mustAppend(t, repo, target, "actor", "initial", envelope(t, "message", "payload", *now))
	reader, err := NewHistoryReader(repo, []channel.WorldChannelKey{target})
	if err != nil {
		t.Fatal(err)
	}
	q := history.ReadQuery{Actor: history.Actor{Tenant: target.Tenant(), Subject: "viewer"}, Route: target,
		Window: history.Filter{Through: *now}, Limit: 1}
	captured, err := repo.acceptedPrefix(t.Context(), q.Route.Tenant())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if selected, err := selectAcceptedRows(ctx, q, captured); !errors.Is(err, context.Canceled) || selected != nil {
		t.Fatalf("canceled post-snapshot work exposed values: %v", err)
	}
	if page, err := reader.ReadHistory(ctx, q); !errors.Is(err, context.Canceled) || page != nil {
		t.Fatalf("canceled read returned a response: %v", err)
	}
}
