package sessionregistry

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/session"
)

type localBanAuthority struct {
	mu       sync.Mutex
	clock    *fixtureClock
	rows     map[Principal]AccountAdmission
	calls    int
	second   *AccountAdmission
	override map[int]AccountAdmission
	failures map[int]error
}

func (a *localBanAuthority) CurrentGeneration(ctx context.Context, p Principal) (session.Generation, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	row, ok := a.rows[p]
	if !ok {
		return 0, errors.New("synthetic account missing")
	}
	return row.Generation, nil
}
func (a *localBanAuthority) CurrentAdmission(ctx context.Context, p Principal) (AccountAdmission, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if ctx.Err() != nil {
		return AccountAdmission{}, ctx.Err()
	}
	a.calls++
	if err := a.failures[a.calls]; err != nil {
		return AccountAdmission{}, err
	}
	row, ok := a.rows[p]
	if !ok {
		return AccountAdmission{}, errors.New("synthetic account missing")
	}
	if a.calls == 2 && a.second != nil {
		row = *a.second
	}
	if exact, ok := a.override[a.calls]; ok {
		row = exact
	}
	if row.ObservedAt.IsZero() {
		row.ObservedAt = a.clock.now()
	}
	return row, nil
}
func (a *localBanAuthority) update(row AccountAdmission) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.rows[row.Principal] = row
}

func banRegistry(t *testing.T, clock *fixtureClock, rows ...AccountAdmission) (*Registry, *localBanAuthority) {
	t.Helper()
	authority := &localBanAuthority{clock: clock, rows: make(map[Principal]AccountAdmission)}
	for _, row := range rows {
		authority.rows[row.Principal] = row
	}
	reg, err := NewWithAccountBans(authority, registryConfig(clock), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return reg, authority
}
func checkBannedRegister(t *testing.T, r *Registry, p Principal, id string, s session.Session, want error) {
	t.Helper()
	h, err := r.Register(t.Context(), p, id, s, func(context.Context) error { return nil })
	if h != nil {
		h.Release()
	}
	if (h == nil) != (want != nil) || err != want {
		t.Fatalf("local registration = %v %v; want %v", h != nil, err, want)
	}
}

func TestAccountBanExclusiveExpiryAndSameNameTenantIsolation(t *testing.T) {
	clock := newClock()
	a := fixturePrincipal(t, "tenant-a", "same-account")
	b := fixturePrincipal(t, "tenant-b", "same-account")
	expiry := clock.now().Add(time.Minute)
	r, source := banRegistry(t, clock,
		AccountAdmission{Principal: a, Generation: 1, BanRevision: 1, Ban: AccountBannedUntil, ExpiresAt: expiry},
		AccountAdmission{Principal: b, Generation: 1, BanRevision: 1, Ban: AccountAllowed})
	old := fixtureLifetime(t, expiry.Add(time.Minute), 1)
	checkBannedRegister(t, r, a, "same-id", old, ErrInactive)
	checkBannedRegister(t, r, b, "same-id", old, nil)
	clock.advance(time.Minute - time.Nanosecond)
	checkBannedRegister(t, r, a, "same-id", old, ErrInactive)
	clock.advance(time.Nanosecond)
	checkBannedRegister(t, r, a, "same-id", old, nil)

	source.update(AccountAdmission{Principal: a, Generation: 2, BanRevision: 2, Ban: AccountBannedIndefinitely})
	current := fixtureLifetime(t, expiry.Add(time.Minute), 2)
	clock.advance(time.Second)
	checkBannedRegister(t, r, a, "same-id", current, ErrInactive)
	source.update(AccountAdmission{Principal: a, Generation: 2, BanRevision: 3, Ban: AccountAllowed})
	checkBannedRegister(t, r, a, "same-id", old, ErrInactive)
	checkBannedRegister(t, r, a, "same-id", current, nil)
	if got := r.Stats(); got.Occupancy != 0 {
		t.Fatalf("leaked registration slots: %+v", got)
	}
}

func TestBanRegistrationRechecksCurrentAuthorityAtHandoff(t *testing.T) {
	for _, kind := range []string{"newly-banned", "revision-rollback", "generation-advanced"} {
		t.Run(kind, func(t *testing.T) {
			clock := newClock()
			a := fixturePrincipal(t, "tenant", "account")
			first := AccountAdmission{Principal: a, Generation: 1, BanRevision: 2, Ban: AccountAllowed}
			last := first
			want := ErrInactive
			switch kind {
			case "newly-banned":
				last.BanRevision++
				last.Ban = AccountBannedIndefinitely
			case "revision-rollback":
				last.BanRevision--
				want = ErrUnavailable
			case "generation-advanced":
				last.Generation++
			}
			r, source := banRegistry(t, clock, first)
			source.second = &last
			life := fixtureLifetime(t, clock.now().Add(time.Minute), 1)
			checkBannedRegister(t, r, a, "pending", life, want)
			if source.calls != 2 || r.Stats().Occupancy != 0 {
				t.Fatal("handoff reused stale check or retained provisional capacity")
			}
		})
	}
}

func TestAccountBanSnapshotFailsClosed(t *testing.T) {
	for _, kind := range []string{"missing", "foreign", "unknown-rule", "missing-generation", "missing-revision", "past-age", "future", "malformed-timed", "malformed-indefinite"} {
		t.Run(kind, func(t *testing.T) {
			clock := newClock()
			p := fixturePrincipal(t, "tenant", "account")
			row := AccountAdmission{Principal: p, Generation: 1, BanRevision: 1, Ban: AccountAllowed}
			switch kind {
			case "foreign":
				row.Principal = fixturePrincipal(t, "other", "account")
			case "unknown-rule":
				row.Ban = 0
			case "missing-generation":
				row.Generation = 0
			case "missing-revision":
				row.BanRevision = 0
			case "past-age":
				row.ObservedAt = clock.now().Add(-time.Second)
			case "future":
				row.ObservedAt = clock.now().Add(time.Nanosecond)
			case "malformed-timed":
				row.Ban = AccountBannedUntil
			case "malformed-indefinite":
				row.Ban = AccountBannedIndefinitely
				row.ExpiresAt = clock.now()
			}
			r, s := banRegistry(t, clock)
			if kind != "missing" {
				s.rows[p] = row
			}
			life := fixtureLifetime(t, clock.now().Add(time.Minute), 1)
			checkBannedRegister(t, r, p, "test", life, ErrUnavailable)
			if r.Stats().Occupancy != 0 {
				t.Fatal("unconfirmed authority reserved local capacity")
			}
		})
	}
}

func TestBanPolicyRevisionBindsKindAndSemanticExpiry(t *testing.T) {
	for _, kind := range []string{"changed-kind-at-handoff", "changed-expiry-at-handoff", "same-expiry-new-offset", "changed-kind-against-group"} {
		t.Run(kind, func(t *testing.T) {
			clock := newClock()
			p := fixturePrincipal(t, "tenant", "account")
			original := AccountAdmission{Principal: p, Generation: 1, BanRevision: 3, Ban: AccountBannedUntil, ExpiresAt: clock.now()}
			r, source := banRegistry(t, clock, original)
			life := fixtureLifetime(t, clock.now().Add(time.Minute), 1)
			changed := original
			want := ErrUnavailable
			switch kind {
			case "changed-kind-at-handoff", "changed-kind-against-group":
				changed.Ban = AccountAllowed
				changed.ExpiresAt = time.Time{}
			case "changed-expiry-at-handoff":
				changed.ExpiresAt = original.ExpiresAt.Add(-time.Nanosecond)
			case "same-expiry-new-offset":
				changed.ExpiresAt = original.ExpiresAt.In(time.FixedZone("synthetic-offset", 1800))
				want = nil
			}
			if kind == "changed-kind-against-group" {
				h := fixtureRegister(t, r, p, "first", life, func(context.Context) error { return nil })
				defer h.Release()
				source.update(changed)
			} else {
				source.second = &changed
			}
			checkBannedRegister(t, r, p, "check", life, want)
		})
	}
}

func TestRejectedBanCompositeCannotFenceAnEstablishedHandle(t *testing.T) {
	for _, reason := range []string{"malformed", "stale", "future", "rolled-back", "equal-revision-kind"} {
		for _, phase := range []string{"first", "handoff"} {
			t.Run(reason+"/"+phase, func(t *testing.T) {
				clock := newClock()
				p := fixturePrincipal(t, "tenant", "account")
				allowed := AccountAdmission{Principal: p, Generation: 1, BanRevision: 3, Ban: AccountAllowed}
				r, source := banRegistry(t, clock, allowed)
				life := fixtureLifetime(t, clock.now().Add(time.Minute), 1)
				established := fixtureRegister(t, r, p, "established", life, func(context.Context) error { return nil })
				forged := allowed
				forged.Generation = 9
				switch reason {
				case "malformed":
					forged.Ban = 0
				case "stale":
					forged.ObservedAt = clock.now().Add(-time.Second)
				case "future":
					forged.ObservedAt = clock.now().Add(time.Nanosecond)
				case "rolled-back":
					forged.BanRevision--
				case "equal-revision-kind":
					forged.Ban = AccountBannedIndefinitely
				}
				next := source.calls + 1
				if phase == "handoff" {
					next++
				}
				source.override = map[int]AccountAdmission{next: forged}
				checkBannedRegister(t, r, p, "attempt", life, ErrUnavailable)
				if got := r.Stats(); got.Fenced != 0 || got.Occupancy != 1 {
					t.Fatalf("rejected authority poisoned established state: %+v", got)
				}
				if err := established.Validate(t.Context()); err != nil {
					t.Fatalf("uncertain ban facts fenced existing credential: %v", err)
				}
			})
		}
	}
}

func TestSecondBanLookupFailureDoesNotReuseFirstAllow(t *testing.T) {
	clock := newClock()
	p := fixturePrincipal(t, "tenant", "account")
	r, source := banRegistry(t, clock, AccountAdmission{Principal: p, Generation: 1, BanRevision: 1, Ban: AccountAllowed})
	source.failures = map[int]error{2: errors.New("synthetic unavailable")}
	life := fixtureLifetime(t, clock.now().Add(time.Minute), 1)
	checkBannedRegister(t, r, p, "handoff", life, ErrUnavailable)
	if source.calls != 2 || r.Stats().Occupancy != 0 {
		t.Fatal("allowed by cached first read or leaked capacity")
	}
}

func TestCurrentBanDenialCanObserveSeparatelyAdvancedSessionGeneration(t *testing.T) {
	clock := newClock()
	p := fixturePrincipal(t, "tenant", "account")
	a := AccountAdmission{Principal: p, Generation: 1, BanRevision: 1, Ban: AccountAllowed}
	r, source := banRegistry(t, clock, a)
	life := fixtureLifetime(t, clock.now().Add(time.Minute), 1)
	existing := fixtureRegister(t, r, p, "established", life, func(context.Context) error { return nil })
	a.Generation = 2
	a.BanRevision = 2
	a.Ban = AccountBannedIndefinitely
	source.update(a)
	checkBannedRegister(t, r, p, "blocked", life, ErrInactive)
	// The valid snapshot may advance the independent session fence; the ban
	// alone never requests a physical close.
	// 有效快照可推进独立会话栅栏；封禁本身不请求物理关闭。
	if stats := r.Stats(); stats.Fenced != 1 || stats.Occupancy != 1 {
		t.Fatalf("confirmed generation advance not retained: %+v", stats)
	}
	if err := existing.Validate(t.Context()); err != ErrInactive {
		t.Fatalf("prior generation validated: %v", err)
	}
}
