package privatepolicy

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/service/moderation"
)

type directoryFunc func(context.Context, Lookup) (PeerBinding, error)

func (f directoryFunc) LookupPrivatePeer(ctx context.Context, lookup Lookup) (PeerBinding, error) {
	return f(ctx, lookup)
}

type authorityFunc func(context.Context, GrantRequest) (Grant, error)

func (f authorityFunc) AuthorizePrivate(ctx context.Context, request GrantRequest) (Grant, error) {
	return f(ctx, request)
}

func peerRef(t *testing.T, raw string) PeerReference {
	t.Helper()
	ref, err := ParsePeerReference(raw)
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

func principal(t *testing.T, tenant, subject string) moderation.Principal {
	t.Helper()
	tid, err := channel.ParseTenantID(tenant)
	if err != nil {
		t.Fatal(err)
	}
	sid, err := moderation.ParseSubjectID(subject)
	if err != nil {
		t.Fatal(err)
	}
	return moderation.Principal{Tenant: tid, Subject: sid}
}

func verified(p moderation.Principal) send.VerifiedActor {
	return send.VerifiedActor{Tenant: p.Tenant, Subject: p.Subject.String()}
}

func fresh(now time.Time) Freshness {
	return Freshness{ObservedAt: now, ValidUntil: now.Add(time.Minute)}
}

func makeOverlay(t *testing.T, repository moderation.Repository, now func() time.Time) *moderation.Service {
	t.Helper()
	svc, err := moderation.New(repository, moderation.Config{Timeout: time.Second, MaxMute: time.Hour, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

func makeMemRepo(t *testing.T) *memory.ModerationRepository {
	t.Helper()
	repo, err := memory.NewModerationRepository(16)
	if err != nil {
		t.Fatal(err)
	}
	return repo
}

func privateNow() time.Time { return time.Unix(1_800_000_000, 0).UTC() }

func createPolicy(t *testing.T, directory Directory, authority Authority, overlay *moderation.Service, now func() time.Time) *Coordinator {
	t.Helper()
	policy, err := New(directory, authority, overlay, Config{Timeout: time.Second, MaxFactsAge: 30 * time.Second, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	return policy
}

func requireError(t *testing.T, policy *Coordinator, actor send.VerifiedActor, peer PeerReference, action moderation.PrivateAction, want error) {
	t.Helper()
	got, err := policy.Check(t.Context(), actor, peer, action)
	if got != (Authorized{}) || !errors.Is(err, want) {
		t.Fatalf("decision exposed a scope or returned the wrong error: %+v %v, wanted %v", got, err, want)
	}
}

func TestPrivateAuthorizationUsesFreshDirectoryAndGeneralGrant(t *testing.T) {
	now := privateNow()
	a, b := principal(t, "tenant-a", "acct-a"), principal(t, "tenant-a", "acct-b")
	ref := peerRef(t, "b-alias")
	overlay := makeOverlay(t, makeMemRepo(t), func() time.Time { return now })
	directoryCalls, grants := 0, 0
	permitted := false
	policy := createPolicy(t, directoryFunc(func(_ context.Context, lookup Lookup) (PeerBinding, error) {
		directoryCalls++
		if lookup.Tenant != a.Tenant || lookup.Peer != ref || lookup.Peer.String() != "b-alias" {
			t.Fatalf("lookup was not bound to actor and request: %+v", lookup)
		}
		return PeerBinding{Lookup: lookup, Peer: b, Age: fresh(now)}, nil
	}), authorityFunc(func(_ context.Context, request GrantRequest) (Grant, error) {
		grants++
		first, second := request.Pair.Participants()
		if request.Actor != a || request.Peer != b || request.Pair.Tenant() != a.Tenant ||
			first.Account() != "acct-a" || second.Account() != "acct-b" || !request.Pair.Valid() {
			t.Fatalf("authority saw caller data in resolved scope: %+v", request)
		}
		return Grant{Request: request, Allowed: permitted, Age: Freshness{ObservedAt: now, ValidUntil: now.Add(5 * time.Second)}}, nil
	}), overlay, func() time.Time { return now })

	requireError(t, policy, verified(a), ref, moderation.Send, ErrDenied)
	permitted = true
	for _, action := range []moderation.PrivateAction{moderation.Send, moderation.History} {
		result, err := policy.Check(t.Context(), verified(a), ref, action)
		if err != nil || result.Scope().Actor != a || result.Scope().Peer != b || result.Scope().Action != action ||
			!result.ValidUntil().Equal(now.Add(5*time.Second)) {
			t.Fatalf("authorized outcome not bound to exact grant: %+v %v", result, err)
		}
	}
	permitted = false
	requireError(t, policy, verified(a), ref, moderation.History, ErrDenied)
	if directoryCalls != 4 || grants != 4 {
		t.Fatalf("authorization was cached: directory=%d authority=%d", directoryCalls, grants)
	}
}

func TestPrivateModerationIsBilateralAndUpdatesAreVisibleWithoutCaching(t *testing.T) {
	now := privateNow()
	a, b := principal(t, "tenant-a", "acct-a"), principal(t, "tenant-a", "acct-b")
	refA, refB := peerRef(t, "alias-a"), peerRef(t, "alias-b")
	overlay := makeOverlay(t, makeMemRepo(t), func() time.Time { return now })
	directory := directoryFunc(func(_ context.Context, lookup Lookup) (PeerBinding, error) {
		peer := b
		if lookup.Peer == refA {
			peer = a
		}
		return PeerBinding{Lookup: lookup, Peer: peer, Age: fresh(now)}, nil
	})
	authority := authorityFunc(func(_ context.Context, request GrantRequest) (Grant, error) {
		return Grant{Request: request, Allowed: true, Age: fresh(now)}, nil
	})
	policy := createPolicy(t, directory, authority, overlay, func() time.Time { return now })
	apply := func(from, to moderation.Principal, cmd moderation.Mutation, expected uint64) {
		t.Helper()
		next, err := overlay.Apply(t.Context(), from, to, cmd)
		if err != nil || next != expected {
			t.Fatalf("moderation change failed: rev=%d, %v", next, err)
		}
	}
	for one, ref := range map[moderation.Principal]PeerReference{a: refB, b: refA} {
		got, err := policy.Check(t.Context(), verified(one), ref, moderation.Send)
		if err != nil || got.Scope().Actor != one {
			t.Fatalf("baseline grant rejected: %v", err)
		}
	}
	apply(a, b, moderation.Mutation{Change: moderation.Block}, 1)
	apply(b, a, moderation.Mutation{Change: moderation.Block}, 1)
	for _, action := range []moderation.PrivateAction{moderation.Send, moderation.History} {
		requireError(t, policy, verified(a), refB, action, ErrConcealed)
		requireError(t, policy, verified(b), refA, action, ErrConcealed)
	}
	apply(a, b, moderation.Mutation{Change: moderation.Unblock, ExpectedRevision: 1}, 2)
	requireError(t, policy, verified(a), refB, moderation.Send, ErrConcealed)
	if _, err := overlay.Apply(t.Context(), a, b, moderation.Mutation{Change: moderation.Block, ExpectedRevision: 1}); !errors.Is(err, moderation.ErrConflict) {
		t.Fatalf("stale public update accepted: %v", err)
	}
	apply(b, a, moderation.Mutation{Change: moderation.Unblock, ExpectedRevision: 1}, 2)
	until := now.Add(time.Minute)
	apply(b, a, moderation.Mutation{Change: moderation.Mute, ExpectedRevision: 2, Until: until}, 3)
	requireError(t, policy, verified(a), refB, moderation.Send, ErrDenied)
	for _, tc := range []struct {
		actor  moderation.Principal
		peer   PeerReference
		action moderation.PrivateAction
	}{{a, refB, moderation.History}, {b, refA, moderation.Send}, {b, refA, moderation.History}} {
		if _, err := policy.Check(t.Context(), verified(tc.actor), tc.peer, tc.action); err != nil {
			t.Fatalf("mute exceeded inbound send scope: %v", err)
		}
	}
	now = until
	if _, err := policy.Check(t.Context(), verified(a), refB, moderation.Send); err != nil {
		t.Fatalf("mute did not expire at the exact boundary: %v", err)
	}
}

func TestPolicyDeniesMalformedMissingOrForeignDirectoryFacts(t *testing.T) {
	now := privateNow()
	a, b, foreign := principal(t, "tenant-a", "a"), principal(t, "tenant-a", "b"), principal(t, "tenant-b", "b")
	ref := peerRef(t, "peer-ref")
	count := 0
	overlay := makeOverlay(t, makeMemRepo(t), func() time.Time { return now })
	auth := authorityFunc(func(_ context.Context, request GrantRequest) (Grant, error) {
		t.Error("general policy consulted for an invalid private scope")
		return Grant{Request: request, Allowed: true, Age: fresh(now)}, nil
	})
	for _, tc := range []struct {
		name  string
		amend func(*PeerBinding) error
		want  error
	}{
		{"self alias", func(c *PeerBinding) error { c.Peer = a; return nil }, ErrConcealed},
		{"cross tenant", func(c *PeerBinding) error { c.Peer = foreign; return nil }, ErrConcealed},
		{"not found", func(*PeerBinding) error { return fmt.Errorf("detail %w", ErrNoPeer) }, ErrConcealed},
		{"directory down", func(*PeerBinding) error { return errors.New("private data") }, ErrUnavailable},
		{"wrong echoed reference", func(c *PeerBinding) error { c.Lookup.Peer = PeerReference{}; return nil }, ErrUnavailable},
		{"wrong echoed tenant", func(c *PeerBinding) error { c.Lookup.Tenant = foreign.Tenant; return nil }, ErrUnavailable},
		{"malformed canonical peer", func(c *PeerBinding) error { c.Peer = moderation.Principal{}; return nil }, ErrUnavailable},
		{"stale lookup", func(c *PeerBinding) error { c.Age.ObservedAt = now.Add(-30 * time.Second); return nil }, ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := createPolicy(t, directoryFunc(func(_ context.Context, query Lookup) (PeerBinding, error) {
				count++
				binding := PeerBinding{Lookup: query, Peer: b, Age: fresh(now)}
				err := tc.amend(&binding)
				return binding, err
			}), auth, overlay, func() time.Time { return now })
			requireError(t, r, verified(a), ref, moderation.Send, tc.want)
		})
	}
	if count != 8 {
		t.Fatalf("unexpected directory checks: %d", count)
	}
	notCalled := directoryFunc(func(context.Context, Lookup) (PeerBinding, error) {
		t.Error("invalid caller reached directory")
		return PeerBinding{}, ErrUnavailable
	})
	r := createPolicy(t, notCalled, auth, overlay, func() time.Time { return now })
	requireError(t, r, send.VerifiedActor{}, ref, moderation.Send, ErrInvalid)
	requireError(t, r, send.VerifiedActor{Tenant: a.Tenant, Subject: "a/b"}, ref, moderation.Send, ErrInvalid)
	requireError(t, r, verified(a), PeerReference{}, moderation.Send, ErrInvalid)
	requireError(t, r, verified(a), ref, moderation.PrivateAction(0), ErrInvalid)
	if _, err := ParsePeerReference("../peer"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("malformed reference accepted: %v", err)
	}
}

type readHook struct {
	moderation.Repository
	next func()
}

func (r readHook) Load(ctx context.Context, key moderation.Pair) (moderation.Snapshot, error) {
	r.next()
	return r.Repository.Load(ctx, key)
}

func TestPolicyRejectsStaleMismatchedUnavailableGrantAndLateModeration(t *testing.T) {
	now := privateNow()
	a, b := principal(t, "tenant", "a"), principal(t, "tenant", "b")
	ref := peerRef(t, "b")
	directory := directoryFunc(func(_ context.Context, query Lookup) (PeerBinding, error) {
		return PeerBinding{Lookup: query, Peer: b, Age: fresh(now)}, nil
	})
	for _, tc := range []struct {
		name  string
		amend func(*Grant) error
	}{
		{"unavailable grant", func(*Grant) error { return errors.New("internal detail") }},
		{"wrong action", func(g *Grant) error { g.Request.Action = moderation.History; return nil }},
		{"wrong actor", func(g *Grant) error { g.Request.Actor = b; return nil }},
		{"wrong pair", func(g *Grant) error { g.Request.Pair = channel.PrivatePair{}; return nil }},
		{"future grant", func(g *Grant) error { g.Age.ObservedAt = now.Add(time.Second); return nil }},
		{"expired grant", func(g *Grant) error { g.Age.ValidUntil = now; return nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			overlay := makeOverlay(t, readHook{Repository: makeMemRepo(t), next: func() {
				t.Error("invalid grant reached moderation")
			}}, func() time.Time { return now })
			p := createPolicy(t, directory, authorityFunc(func(_ context.Context, request GrantRequest) (Grant, error) {
				g := Grant{Request: request, Allowed: true, Age: fresh(now)}
				err := tc.amend(&g)
				return g, err
			}), overlay, func() time.Time { return now })
			requireError(t, p, verified(a), ref, moderation.Send, ErrUnavailable)
		})
	}

	overlay := makeOverlay(t, readHook{Repository: makeMemRepo(t), next: func() {
		now = now.Add(time.Second)
	}}, func() time.Time { return now })
	p := createPolicy(t, directory, authorityFunc(func(_ context.Context, request GrantRequest) (Grant, error) {
		return Grant{Request: request, Allowed: true, Age: Freshness{ObservedAt: now, ValidUntil: now.Add(time.Second)}}, nil
	}), overlay, func() time.Time { return now })
	requireError(t, p, verified(a), ref, moderation.Send, ErrUnavailable)
}

func TestCoordinatorDeadlineAndInvalidConfiguration(t *testing.T) {
	now := privateNow()
	a := principal(t, "tenant", "a")
	directory := directoryFunc(func(ctx context.Context, _ Lookup) (PeerBinding, error) {
		<-ctx.Done()
		return PeerBinding{}, ctx.Err()
	})
	authority := authorityFunc(func(context.Context, GrantRequest) (Grant, error) {
		t.Error("expired lookup reached authority")
		return Grant{}, ErrUnavailable
	})
	overlay := makeOverlay(t, makeMemRepo(t), func() time.Time { return now })
	cfg := Config{Timeout: 10 * time.Millisecond, MaxFactsAge: time.Second, Now: func() time.Time { return now }}
	if _, err := New(directory, nil, overlay, cfg); !errors.Is(err, ErrInvalid) {
		t.Fatalf("missing authority accepted: %v", err)
	}
	p, err := New(directory, authority, overlay, cfg)
	if err != nil {
		t.Fatal(err)
	}
	requireError(t, p, verified(a), peerRef(t, "b"), moderation.Send, ErrUnavailable)
}
