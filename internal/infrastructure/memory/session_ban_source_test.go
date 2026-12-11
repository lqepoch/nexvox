package memory

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/domain/session"
	"github.com/lqepoch/nexvox/internal/service/moderation"
)

var _ sessionregistry.AccountBanSource = (*SessionGenerationStore[sessionregistry.Principal])(nil)

// Only tests seed an explicit ban row; there is no unaudited mutation API.
// 仅测试写入显式封禁记录；没有未审计的变更 API。
func provisionTestBan(t *testing.T, ctx context.Context, s *SessionGenerationStore[sessionregistry.Principal],
	p sessionregistry.Principal, expected uint64, rule session.AccountBan, expiry time.Time) {
	t.Helper()
	key, err := generationKey(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.lockGeneration(ctx); err != nil {
		t.Fatal(err)
	}
	defer s.unlockGeneration()
	row, ok := s.rows[key]
	if !ok || row.banRevision != expected {
		t.Fatal("test account or expected policy missing")
	}
	row.banRevision++
	row.ban = rule
	row.banExpires = expiry.UTC()
	s.rows[key] = row
}

func TestCoherentBanSourceGatesActualLocalRegistration(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	owner, binding, p := auditedOwner(t, 16)
	source := owner.Generations()
	alt := generationPrincipal(t, "tenant-b", p.User())
	gen, err := source.Initialize(ctx, alt)
	requireGeneration(t, gen, err, 1, nil)
	reg, err := sessionregistry.NewWithAccountBanSource(source, sessionregistry.Config{
		GlobalLimit: 4, PerUserLimit: 2, ConcurrentNotify: 1, Timeout: time.Second, RetryDelay: time.Second, Now: time.Now,
	}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	expires := time.Now().Add(time.Minute)
	prior, err := session.New(expires, 1)
	if err != nil {
		t.Fatal(err)
	}
	check := func(p sessionregistry.Principal, s session.Session, want error) {
		t.Helper()
		admitted, err := reg.Register(ctx, p, "fixture", s, func(context.Context) error { return nil })
		if admitted != nil {
			admitted.Release()
		}
		if !errors.Is(err, want) || (admitted != nil) != (want == nil) {
			t.Fatalf("local registry result = %t %v", admitted != nil, err)
		}
	}
	check(p, prior, sessionregistry.ErrUnavailable) // Generation alone is not a policy.
	provisionTestBan(t, ctx, source, p, 0, session.BanTimed, expires)
	provisionTestBan(t, ctx, source, alt, 0, session.BanAbsent, time.Time{})
	check(p, prior, sessionregistry.ErrInactive)
	check(alt, prior, nil)

	// A confirmed scope-specific revocation must survive independently lifting a ban.
	// 独立解除封禁不会撤销已确认的作用域代次推进。
	gen, err = source.CompareAndAdvance(ctx, p, 1)
	requireGeneration(t, gen, err, 2, nil)
	provisionTestBan(t, ctx, source, p, 1, session.BanAbsent, time.Time{})
	check(p, prior, sessionregistry.ErrInactive)
	current, err := session.New(expires, 2)
	if err != nil {
		t.Fatal(err)
	}
	check(p, current, nil)

	// The actual audited moderation owner reads the very same generation row.
	// 实际审计审核管理者读取同一代次记录。
	if _, err := owner.Apply(ctx, binding, moderation.AuditedCommand{CommandID: "old", Mutation: moderation.Mutation{Change: moderation.Block}}); err != moderation.ErrAuditDenied {
		t.Fatal("coherent ban source changed the audited moderation generation fence")
	}
}

func TestCoherentBanSourceDoesNotMixOverlappingAuthorityObservations(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	owner, _, p := auditedOwner(t, 12)
	source := owner.Generations()
	provisionTestBan(t, ctx, source, p, 0, session.BanIndefinite, time.Time{})
	start := make(chan struct{})
	var readers sync.WaitGroup
	reads := make(chan session.AccountBanObservation, 32)
	var failed atomic.Bool
	for range 32 {
		readers.Go(func() {
			<-start
			obs, err := source.CurrentAccountBan(ctx, p)
			if err != nil {
				failed.Store(true)
				return
			}
			reads <- obs
		})
	}
	close(start)
	// These operations are ordered; a later generation can never pair with
	// revision 1. Each read uses the same real gate as both updates.
	// 两次修改有序；新代次不能与版本 1 配对。读取和两次更新均共享同一实际锁。
	provisionTestBan(t, ctx, source, p, 1, session.BanAbsent, time.Time{})
	gen, err := source.CompareAndAdvance(ctx, p, 1)
	requireGeneration(t, gen, err, 2, nil)
	readers.Wait()
	close(reads)
	if failed.Load() {
		t.Fatal("coherent snapshot read unexpectedly failed")
	}
	for fact := range reads {
		if fact.Tenant != p.Tenant() || fact.Subject.String() != p.User() || fact.ObservedAt.IsZero() ||
			(fact.Revision == 1 && (fact.Rule != session.BanIndefinite || fact.Generation != 1)) ||
			(fact.Revision == 2 && (fact.Rule != session.BanAbsent || fact.Generation < 1 || fact.Generation > 2)) ||
			(fact.Revision != 1 && fact.Revision != 2) {
			t.Fatalf("torn local snapshot: revision %d generation %d", fact.Revision, fact.Generation)
		}
	}
	final, err := source.CurrentAccountBan(ctx, p)
	if err != nil || final.Revision != 2 || final.Generation != 2 || final.Rule != session.BanAbsent {
		t.Fatalf("unexpected final coherent observation: %v", err)
	}
}
