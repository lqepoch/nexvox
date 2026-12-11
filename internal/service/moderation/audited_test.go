package moderation

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

type auditFixtureReceipt struct {
	digest   [32]byte
	sequence uint64
}

type auditFixtureGrant struct {
	actor, peer Principal
	action      Change
}
type auditFixtureGrantVersion struct{ generation, revision uint64 }
type auditFixtureEdge struct {
	pair  Pair
	owner SubjectID
}

// This one-lock model is evidence for contract order, not durable provider behavior.
// 此单锁模型验证契约顺序，不验证持久服务商行为。
type auditFixture struct {
	mu                   sync.Mutex
	grants               map[auditFixtureGrant]auditFixtureGrantVersion
	snapshots            map[auditFixtureEdge]Mutation
	events               map[[32]byte]AuditEvent
	receipts             map[[32]byte]auditFixtureReceipt
	sequence             map[auditFixtureEdge]uint64
	clock                time.Time
	calls, receiptReads  int
	failEvent, loseReply bool
}

func (f *auditFixture) CommitAuthorized(ctx context.Context, p PreparedAudit) (uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	a := p.Binding()
	event, delta := p.Event(), p.Mutation()
	if f.grants[auditFixtureGrant{a.Actor, a.Peer, delta.Change}] != (auditFixtureGrantVersion{a.Generation, a.GrantRevision}) {
		return 0, ErrAuditDenied
	}
	edge := auditFixtureEdge{makePair(a.Actor, a.Peer), a.Actor.Subject}
	f.receiptReads++
	if existing, ok := f.receipts[event.Operation]; ok {
		if existing.digest != p.ReplayDigest() {
			return 0, ErrConflict
		}
		return existing.sequence, nil
	}
	if f.sequence[edge] != delta.ExpectedRevision {
		return 0, ErrConflict
	}
	if delta.Change == Mute && (!delta.Until.After(f.clock) || delta.Until.Sub(f.clock) > p.MuteLimit()) {
		return 0, ErrInvalid
	}
	if f.failEvent || len(f.events) >= 4 {
		return 0, errors.New("synthetic private sink failure")
	}
	f.snapshots[edge] = delta
	f.events[event.Operation] = event
	f.receipts[event.Operation] = auditFixtureReceipt{p.ReplayDigest(), event.OwnerSequence}
	f.sequence[edge] = event.OwnerSequence
	if f.loseReply {
		f.loseReply = false
		return 0, errors.New("synthetic private lost response")
	}
	return event.OwnerSequence, nil
}

func auditFixtureFor(t *testing.T) (*AuditedService, *auditFixture, AuditBinding) {
	t.Helper()
	a, b := subject(t, "synthetic-tenant", "synthetic-actor"), subject(t, "synthetic-tenant", "synthetic-peer")
	f := &auditFixture{
		grants:    map[auditFixtureGrant]auditFixtureGrantVersion{{a, b, Block}: {1, 1}, {b, a, Block}: {1, 1}, {a, b, Unblock}: {1, 1}, {a, b, Mute}: {1, 1}},
		snapshots: make(map[auditFixtureEdge]Mutation), events: make(map[[32]byte]AuditEvent),
		receipts: make(map[[32]byte]auditFixtureReceipt), sequence: make(map[auditFixtureEdge]uint64),
		clock: time.Unix(1800000000, 0).UTC(),
	}
	s, err := NewAudited(f, AuditConfig{Key: [32]byte{12, 36}, Timeout: time.Second, MaxMute: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	return s, f, AuditBinding{a, b, 1, 1}
}

func TestAuditedModerationLostReplyAndRevokedReplayAreDistinguished(t *testing.T) {
	s, f, b := auditFixtureFor(t)
	c := AuditedCommand{"synthetic-command", Mutation{Change: Mute, Until: f.clock.Add(time.Minute)}}
	f.loseReply = true
	if v, err := s.Apply(t.Context(), b, c); v != 0 || err != ErrUnavailable || f.calls != 1 || len(f.events) != 1 {
		t.Fatalf("ambiguous commit was retried, disclosed or misreported: %d %v", v, err)
	}
	f.clock = c.Mutation.Until
	// A new credential for the same owner supersedes the original generation.
	// 新凭据推进同一所有者代次。
	f.grants[auditFixtureGrant{b.Actor, b.Peer, Mute}] = auditFixtureGrantVersion{2, 1}
	before := f.receiptReads
	if v, err := s.Apply(t.Context(), b, c); v != 0 || err != ErrAuditDenied || f.receiptReads != before {
		t.Fatalf("revoked owner consulted or obtained earlier receipt: %d %v", v, err)
	}
	b.Generation = 2
	replay := c
	replay.Mutation.Until = c.Mutation.Until.In(time.FixedZone("alternate-offset", 1800))
	if v, err := s.Apply(t.Context(), b, replay); v != 1 || err != nil || len(f.events) != 1 {
		t.Fatalf("exact committed replay was not recovered after expiry: %d %v", v, err)
	}
	replay.Mutation.Until = replay.Mutation.Until.Add(time.Nanosecond)
	if v, err := s.Apply(t.Context(), b, replay); v != 0 || err != ErrConflict || len(f.events) != 1 {
		t.Fatalf("changed exact command wrote another event: %d %v", v, err)
	}
	other := subject(t, "foreign-tenant", b.Peer.Subject.String())
	b.Peer = other
	before = f.calls
	if v, err := s.Apply(t.Context(), b, c); v != 0 || err != ErrAuditDenied || f.calls != before {
		t.Fatalf("mixed tenant request reached authority or receipt: %d %v", v, err)
	}
}

func TestAuditedModerationAtomicFixtureAndMinimalEventEgress(t *testing.T) {
	s, f, b := auditFixtureFor(t)
	c := AuditedCommand{"synthetic-command", Mutation{Change: Block}}
	f.failEvent = true
	if _, err := s.Apply(t.Context(), b, c); err != ErrUnavailable || len(f.events)+len(f.snapshots)+len(f.receipts)+len(f.sequence) != 0 {
		t.Fatalf("failed event staged a partial transaction: %v", err)
	}
	f.failEvent = false
	if v, err := s.Apply(t.Context(), b, c); v != 1 || err != nil {
		t.Fatalf("owner first event: %d %v", v, err)
	}
	reverse := AuditBinding{b.Peer, b.Actor, 1, 1}
	if v, err := s.Apply(t.Context(), reverse, c); v != 1 || err != nil {
		t.Fatalf("opposite owner has independent sequence: %d %v", v, err)
	}
	c.Mutation = Mutation{Change: Unblock, ExpectedRevision: 1}
	c.CommandID = "synthetic-unblock"
	if v, err := s.Apply(t.Context(), b, c); v != 2 || err != nil {
		t.Fatalf("owner continuation: %d %v", v, err)
	}
	if len(f.events) != 3 || len(f.sequence) != 2 || len(f.receipts) != 3 || len(f.snapshots) != 2 {
		t.Fatal("event/receipt and directional progress disagree")
	}
	for _, event := range f.events {
		raw, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		if event.Version != 1 || event.OwnerSequence < 1 || event.Operation == ([32]byte{}) || event.OwnerScope == ([32]byte{}) {
			t.Fatal("missing version or causality in minimal event")
		}
		for _, private := range []string{"synthetic-tenant", "synthetic-actor", "synthetic-peer", "synthetic-command", "synthetic-unblock", "MutedUntil", "Generation"} {
			if strings.Contains(string(raw), private) {
				t.Fatal("audit event exposes raw identity, command, timing or credential scope")
			}
		}
	}
	p, err := s.prepare(b, c)
	if err != nil {
		t.Fatal(err)
	}
	c.CommandID = "synthetic-other-command"
	stale, err := s.prepare(b, c)
	if err != nil || p.Event().OwnerScope != stale.Event().OwnerScope || p.Event().Operation == stale.Event().Operation {
		t.Fatal("owner scope and exact replay identity were not isolated")
	}
	if _, err := s.Apply(t.Context(), b, c); err != ErrConflict || len(f.events) != 3 {
		t.Fatalf("stale sequence admitted a second audit event: %v", err)
	}
}

func TestAuditBoundaryRejectsLateOrMalformedPortResults(t *testing.T) {
	_, _, b := auditFixtureFor(t)
	for _, tc := range []struct {
		name string
		out  func(context.Context, PreparedAudit) (uint64, error)
	}{
		{"wrong owner seq", func(context.Context, PreparedAudit) (uint64, error) { return 2, nil }},
		{"late receipt", func(ctx context.Context, _ PreparedAudit) (uint64, error) { <-ctx.Done(); return 1, nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, err := NewAudited(auditPortFunc(tc.out), AuditConfig{Key: [32]byte{1}, Timeout: 5 * time.Millisecond, MaxMute: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			if v, err := svc.Apply(t.Context(), b, AuditedCommand{"cmd", Mutation{Change: Block}}); v != 0 || err != ErrUnavailable {
				t.Fatalf("unconfirmed result escaped: %d %v", v, err)
			}
		})
	}
}

type auditPortFunc func(context.Context, PreparedAudit) (uint64, error)

func (f auditPortFunc) CommitAuthorized(ctx context.Context, p PreparedAudit) (uint64, error) {
	return f(ctx, p)
}

func TestAuditReplayCannotRetargetPeerOrChangeAction(t *testing.T) {
	s, f, b := auditFixtureFor(t)
	cmd := AuditedCommand{"stable-command", Mutation{Change: Block}}
	if seq, err := s.Apply(t.Context(), b, cmd); err != nil || seq != 1 {
		t.Fatalf("baseline command: %d %v", seq, err)
	}
	other := subject(t, b.Actor.Tenant.String(), "other-peer")
	retarget := AuditBinding{b.Actor, other, b.Generation, b.GrantRevision}
	reads := f.receiptReads
	if seq, err := s.Apply(t.Context(), retarget, cmd); err != ErrAuditDenied || seq != 0 || f.receiptReads != reads {
		t.Fatalf("disallowed peer reached replay: %d %v", seq, err)
	}
	f.grants[auditFixtureGrant{b.Actor, other, Block}] = auditFixtureGrantVersion{b.Generation, b.GrantRevision}
	if seq, err := s.Apply(t.Context(), retarget, cmd); err != ErrConflict || seq != 0 || f.receiptReads != reads+1 {
		t.Fatalf("changed authorized peer escaped original command binding: %d %v", seq, err)
	}
	cmd.Mutation.Change = Unmute
	reads = f.receiptReads
	if seq, err := s.Apply(t.Context(), b, cmd); err != ErrAuditDenied || seq != 0 || f.receiptReads != reads {
		t.Fatalf("disallowed action consulted replay state: %d %v", seq, err)
	}
	f.grants[auditFixtureGrant{b.Actor, b.Peer, Unmute}] = auditFixtureGrantVersion{b.Generation, b.GrantRevision}
	if seq, err := s.Apply(t.Context(), b, cmd); err != ErrConflict || seq != 0 || f.receiptReads != reads+1 {
		t.Fatalf("different authorized action escaped original command binding: %d %v", seq, err)
	}
	if len(f.events) != 1 || len(f.receipts) != 1 || len(f.sequence) != 1 || len(f.snapshots) != 1 {
		t.Fatal("retargeted replay caused a second stored action")
	}
}
