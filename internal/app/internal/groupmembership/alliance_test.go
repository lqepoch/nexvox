package groupmembership

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

var ErrInvalid, ErrDenied, ErrConflict, ErrUnavailable = Errors[Alliance]()

type fixture struct {
	cfg    Config[Alliance]
	writer Writer[Alliance]
	player Player
	other  CharacterID
	now    *atomic.Int64
}

func setup(t *testing.T) fixture {
	t.Helper()
	tenant, _ := channel.ParseTenantID("tenant")
	world, _ := channel.ParseWorldID("world")
	id, _ := channel.ParseChannelID("same-alias")
	scope, _ := channel.NewWorldScope(tenant, world)
	key, _ := channel.NewRoutingKey(channel.KindAlliance, scope, id)
	def, ok := channel.NewChannelDefinition(key, 7, channel.ChannelActive)
	if !ok {
		t.Fatal("invalid fixture definition")
	}
	group, _ := ParseGroupID[Alliance]("group-1")
	character, _ := ParseCharacterID("character-1")
	other, _ := ParseCharacterID("character-2")
	stamp := time.Unix(30, 0)
	clock := &atomic.Int64{}
	clock.Store(stamp.UnixNano())
	cfg := Config[Alliance]{
		Definition: def, Group: group, WriterServerID: "server", WriterEpoch: 2, Account: "account",
		Character: character, AllowSubscribe: true, MaxChanges: 2, MaxMembers: 3, MaxReceipts: 8,
		Timeout: time.Second, Now: func() time.Time { return time.Unix(0, clock.Load()) },
	}
	return fixture{cfg, Writer[Alliance]{"server", scope, group, 2, stamp.Add(time.Minute)}, Player{scope, "account", stamp.Add(time.Minute)}, other, clock}
}

func (f fixture) service(t *testing.T) *Service[Alliance] {
	t.Helper()
	s, err := New(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func (f fixture) delta(seq string, expected uint64, changes ...Change) Delta[Alliance] {
	id, _ := message.ParseID(seq)
	return Delta[Alliance]{f.cfg.Definition.Key(), f.cfg.Group, id, f.cfg.Definition.Revision(), expected, changes}
}

func TestDirectMembershipTypedSubscribeAndAtomicRemoval(t *testing.T) {
	f := setup(t)
	s := f.service(t)
	ctx := t.Context()
	key := f.cfg.Definition.Key()
	sub := func(want error) {
		t.Helper()
		if err := s.Authorize(ctx, f.player, key, authorization.Subscribe); !errors.Is(err, want) {
			t.Fatalf("fresh subscribe: %v, want %v", err, want)
		}
	}
	sub(ErrDenied)
	add := f.delta("join", 0, Change{f.cfg.Character, true}, Change{f.other, true})
	if rev, err := s.Apply(ctx, f.writer, add); rev != 1 || err != nil {
		t.Fatalf("add: %d %v", rev, err)
	}
	sub(nil)
	for _, action := range []authorization.Action{0, authorization.Publish, authorization.History, authorization.Recover, authorization.Admin, authorization.Presence} {
		if err := s.Authorize(ctx, f.player, key, action); !errors.Is(err, ErrDenied) {
			t.Fatalf("subscribe cannot imply action %d: %v", action, err)
		}
	}
	for _, kind := range []channel.ChannelKind{channel.KindWorld, channel.KindTrade} {
		other, _ := channel.NewRoutingKey(kind, key.Scope(), key.ID())
		if err := s.Authorize(ctx, f.player, other, authorization.Subscribe); !errors.Is(err, ErrDenied) {
			t.Fatalf("same alias of kind %d: %v", kind, err)
		}
	}
	notAccount := f.player
	notAccount.Account = f.cfg.Character.String()
	if err := s.Authorize(ctx, notAccount, key, authorization.Subscribe); !errors.Is(err, ErrDenied) {
		t.Fatalf("asserting character as account: %v", err)
	}
	remove := f.delta("remove", 1, Change{f.cfg.Character, false})
	if rev, err := s.Apply(ctx, f.writer, remove); rev != 2 || err != nil {
		t.Fatalf("remove: %d %v", rev, err)
	}
	sub(ErrDenied)
	tombstone := s.members[f.cfg.Character]
	if tombstone.present || tombstone.revision != 2 || s.members[f.other].revision != 1 {
		t.Fatalf("unexpected tombstone or unrelated change: %+v", tombstone)
	}
	add.Changes[0], add.Changes[1] = add.Changes[1], add.Changes[0]
	if rev, err := s.Apply(ctx, f.writer, add); rev != 1 || err != nil {
		t.Fatalf("historical canonical replay advanced or failed: %d %v", rev, err)
	}
	sub(ErrDenied)
	add.Changes[1].Present = false
	if rev, err := s.Apply(ctx, f.writer, add); rev != 0 || !errors.Is(err, ErrConflict) {
		t.Fatalf("changed receipt payload: %d %v", rev, err)
	}
	stale := f.delta("stale", 1, Change{f.cfg.Character, true})
	if rev, err := s.Apply(ctx, f.writer, stale); rev != 0 || !errors.Is(err, ErrConflict) {
		t.Fatalf("stale new command: %d %v", rev, err)
	}
}

func TestWriterCannotReceiveHistoricalReceiptOutsideExactCurrentAssignment(t *testing.T) {
	f := setup(t)
	s := f.service(t)
	d := f.delta("join", 0, Change{f.cfg.Character, true})
	ctx := t.Context()
	if rev, err := s.Apply(ctx, f.writer, d); rev != 1 || err != nil {
		t.Fatalf("seed: %d %v", rev, err)
	}
	wrongGroup, _ := ParseGroupID[Alliance]("group-2")
	otherWorld, _ := channel.ParseWorldID("other")
	foreignTenant, _ := channel.ParseTenantID("foreign")
	same := f.cfg.Definition.Key().Scope()
	inForeignWorld, _ := channel.NewWorldScope(same.Tenant(), otherWorld)
	inForeignTenant, _ := channel.NewWorldScope(foreignTenant, same.World())
	for _, mutate := range []func(*Writer[Alliance]){
		func(w *Writer[Alliance]) { w.Epoch-- },
		func(w *Writer[Alliance]) { w.Epoch++ },
		func(w *Writer[Alliance]) { w.ServerID = f.cfg.Account },
		func(w *Writer[Alliance]) { w.Group = wrongGroup },
		func(w *Writer[Alliance]) { w.Scope = inForeignWorld },
		func(w *Writer[Alliance]) { w.Scope = inForeignTenant },
		func(w *Writer[Alliance]) { w.ExpiresAt = f.cfg.Now() },
	} {
		writer := f.writer
		mutate(&writer)
		if rev, err := s.Apply(ctx, writer, d); rev != 0 || !errors.Is(err, ErrDenied) {
			t.Fatalf("foreign or stale assignment read prior receipt: %d %v", rev, err)
		}
	}
	for _, scope := range []channel.ChannelScope{inForeignTenant, inForeignWorld} {
		key, _ := channel.NewRoutingKey(channel.KindAlliance, scope, d.Route.ID())
		wrong := d
		wrong.Route = key
		if rev, err := s.Apply(ctx, f.writer, wrong); rev != 0 || !errors.Is(err, ErrDenied) {
			t.Fatalf("wrong route used same receipt: %d %v", rev, err)
		}
		if err := s.Authorize(ctx, f.player, key, authorization.Subscribe); !errors.Is(err, ErrDenied) {
			t.Fatalf("foreign player route: %v", err)
		}
	}
	staleDef := d
	staleDef.DefinitionRevision++
	if rev, err := s.Apply(ctx, f.writer, staleDef); rev != 0 || !errors.Is(err, ErrConflict) {
		t.Fatalf("wrong definition used receipt: %d %v", rev, err)
	}
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	if rev, err := s.Apply(ctx, f.writer, d); rev != 0 || !errors.Is(err, ErrUnavailable) {
		t.Fatalf("cancelled replay: %d %v", rev, err)
	}
}

func TestCapacityFailsClosedWithoutEvictingHistoricalReceipts(t *testing.T) {
	for _, pressure := range []string{"receipts", "members"} {
		t.Run(pressure, func(t *testing.T) {
			f := setup(t)
			if pressure == "receipts" {
				f.cfg.MaxReceipts = 1
			}
			if pressure == "members" {
				f.cfg.MaxMembers, f.cfg.MaxChanges = 1, 1
			}
			s := f.service(t)
			ctx := t.Context()
			provision := f.delta("current", 0, Change{f.cfg.Character, true})
			if rev, err := s.Apply(ctx, f.writer, provision); rev != 1 || err != nil {
				t.Fatalf("seed: %d %v", rev, err)
			}
			valid := f.delta("limited", 1, Change{f.cfg.Character, false})
			if pressure == "members" {
				valid.Changes[0] = Change{f.other, true}
			}
			bad := valid
			bad.ExpectedMembershipRevision--
			if _, err := s.Apply(ctx, f.writer, bad); !errors.Is(err, ErrConflict) {
				t.Fatal(err)
			}
			foreign := f.writer
			foreign.Epoch--
			if _, err := s.Apply(ctx, foreign, valid); !errors.Is(err, ErrDenied) {
				t.Fatal(err)
			}
			if err := s.Authorize(ctx, f.player, provision.Route, authorization.Subscribe); err != nil {
				t.Fatalf("no invalid/stale request may latch the scope: %v", err)
			}
			if rev, err := s.Apply(ctx, f.writer, valid); rev != 0 || !errors.Is(err, ErrUnavailable) {
				t.Fatalf("over capacity: %d %v", rev, err)
			}
			if err := s.Authorize(ctx, f.player, provision.Route, authorization.Subscribe); !errors.Is(err, ErrUnavailable) {
				t.Fatalf("fresh admission must fail closed: %v", err)
			}
			if rev, err := s.Apply(ctx, f.writer, provision); rev != 1 || err != nil {
				t.Fatalf("exact historical replay remains available: %d %v", rev, err)
			}
			if rev, err := s.Apply(ctx, foreign, provision); rev != 0 || !errors.Is(err, ErrDenied) {
				t.Fatalf("old writer received historical receipt: %d %v", rev, err)
			}
			if s.revision != 1 || !s.members[f.cfg.Character].present || len(s.members) != 1 || len(s.receipts) != 1 {
				t.Fatal("capacity changed membership or receipt state")
			}
		})
	}
}

func TestConcurrentExactCommandAndCompetingCAS(t *testing.T) {
	f := setup(t)
	s := f.service(t)
	ctx := t.Context()
	const n = 12
	join := f.delta("same", 0, Change{f.cfg.Character, true})
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if rev, err := s.Apply(ctx, f.writer, join); rev != 1 || err != nil {
				t.Errorf("exact command did not replay one revision: %d %v", rev, err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if s.revision != 1 || len(s.receipts) != 1 {
		t.Fatal("duplicate mutated state")
	}
	start = make(chan struct{})
	var succeeded atomic.Int32
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			d := f.delta(fmt.Sprintf("racing-%d", i), 1, Change{f.cfg.Character, false})
			rev, err := s.Apply(ctx, f.writer, d)
			if rev == 2 && err == nil {
				succeeded.Add(1)
			} else if rev != 0 || !errors.Is(err, ErrConflict) {
				t.Errorf("unexpected contention result: %d %v", rev, err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if succeeded.Load() != 1 || s.revision != 2 || len(s.receipts) != 2 || s.members[f.cfg.Character].present {
		t.Fatal("competing CAS did not establish one atomic mutation")
	}
}

func TestValidationAndWriterExpiryAtAtomicBoundary(t *testing.T) {
	f := setup(t)
	s := f.service(t)
	ctx := t.Context()
	bad := []Delta[Alliance]{
		f.delta("same", 0),
		f.delta("same", 0, Change{}),
		f.delta("same", 0, Change{f.cfg.Character, true}, Change{f.cfg.Character, false}),
		f.delta("same", ^uint64(0), Change{f.cfg.Character, true}),
	}
	for _, command := range bad {
		if rev, err := s.Apply(ctx, f.writer, command); rev != 0 || !errors.Is(err, ErrInvalid) {
			t.Fatalf("invalid didn't fail closed: %d %v", rev, err)
		}
	}
	base := f.cfg.Now()
	var reads atomic.Int32
	f.cfg.Now = func() time.Time {
		if reads.Add(1) >= 3 {
			return f.writer.ExpiresAt
		}
		return base
	}
	expiring := f.service(t)
	if rev, err := expiring.Apply(ctx, f.writer, f.delta("expires", 0, Change{f.cfg.Character, true})); rev != 0 || !errors.Is(err, ErrDenied) {
		t.Fatalf("expired writer reached mutation: %d %v", rev, err)
	}
	if expiring.unavailable || expiring.revision != 0 || len(expiring.receipts) != 0 || len(expiring.members) != 0 {
		t.Fatal("invalid or expired request must not reserve capacity or mutate")
	}
}
