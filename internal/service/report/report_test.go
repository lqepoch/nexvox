package report

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/domain/session"
)

type reportGrant struct {
	actor  Actor
	route  channel.WorldChannelKey
	action Action
}
type evidence struct {
	actor  Actor
	target Reference
}
type reportRow struct {
	target  Reference
	audit   AuditIntent
	receipt CommitReceipt
}

// The bounded in-test model checks ordering, not persistence or a real provider.
// 有界测试模型验证顺序，不验证持久性或真实服务商。
type reportFixture struct {
	allowed                              map[reportGrant]bool
	visible                              map[evidence]bool
	operations                           map[[32]byte]reportRow
	calls, visibilityReads, receiptReads int
	refuseEvent, loseResult              bool
}

func (f *reportFixture) CommitAuthorizedReport(ctx context.Context, p Prepared) (CommitReceipt, error) {
	f.calls++
	if ctx.Err() != nil {
		return CommitReceipt{}, ctx.Err()
	}
	a, target, evt := p.Actor(), p.Target(), p.Audit()
	if evt.Action != Submit || a.Tenant != target.Route.Tenant() || !f.allowed[reportGrant{a, target.Route, evt.Action}] {
		return CommitReceipt{}, ErrNotFound
	}
	f.visibilityReads++
	if !f.visible[evidence{a, target}] {
		return CommitReceipt{}, ErrNotFound
	}
	f.receiptReads++
	if prior, ok := f.operations[evt.Operation]; ok {
		if prior.receipt.Digest != p.Digest() {
			return CommitReceipt{}, ErrConflict
		}
		return prior.receipt, nil
	}
	if len(f.operations) == 4 || f.refuseEvent {
		return CommitReceipt{}, errors.New("private fixture event storage detail")
	}
	id, err := message.ParseID(fmt.Sprintf("report-%d", len(f.operations)+1))
	if err != nil {
		return CommitReceipt{}, err
	}
	receipt := CommitReceipt{evt.Operation, p.Digest(), id}
	f.operations[evt.Operation] = reportRow{target, evt, receipt}
	if f.loseResult {
		f.loseResult = false
		return CommitReceipt{}, errors.New("private uncertain result")
	}
	return receipt, nil
}

func target(t *testing.T, tenant, room, id string) Reference {
	t.Helper()
	tn, e1 := channel.ParseTenantID(tenant)
	w, e2 := channel.ParseWorldID("fixture-world")
	ch, e3 := channel.ParseChannelID(room)
	route, e4 := channel.NewWorldChannelKey(tn, w, ch)
	m, e5 := message.ParseID(id)
	if err := errors.Join(e1, e2, e3, e4, e5); err != nil {
		t.Fatal(err)
	}
	return Reference{route, m}
}
func mustID(t *testing.T, s string) message.ID {
	t.Helper()
	id, err := message.ParseID(s)
	if err != nil {
		t.Fatal(err)
	}
	return id
}
func setup(t *testing.T) (*Service, *reportFixture, Actor, Command) {
	t.Helper()
	ref := target(t, "tenant-a", "room", "fixture-target")
	actor := Actor{ref.Route.Tenant(), "fixture-actor", 1}
	f := &reportFixture{allowed: make(map[reportGrant]bool), visible: make(map[evidence]bool), operations: make(map[[32]byte]reportRow)}
	svc, err := New(f, [32]byte{3}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return svc, f, actor, Command{Target: ref, RetryKey: mustID(t, "fixture-replay"), Reason: Spam}
}
func expect(t *testing.T, s *Service, a Actor, c Command, id string, want error) {
	t.Helper()
	got, err := s.Apply(t.Context(), a, c)
	if got.String() != id || err != want {
		t.Fatalf("report = %q %v; want %q %v", got.String(), err, id, want)
	}
}

func TestReportRequiresIndependentGrantAndCurrentVisibleEvidenceBeforeAnyReplay(t *testing.T) {
	svc, f, actor, c := setup(t)
	key := reportGrant{actor, c.Target.Route, Submit}
	f.visible[evidence{actor, c.Target}] = true
	expect(t, svc, actor, c, "", ErrNotFound)
	if f.visibilityReads != 0 || f.receiptReads != 0 {
		t.Fatal("visibility alone initiated acceptance")
	}
	f.allowed[key] = true
	expect(t, svc, actor, c, "report-1", nil)
	expect(t, svc, actor, c, "report-1", nil)
	changedReason := c
	changedReason.Reason = Harassment
	expect(t, svc, actor, changedReason, "", ErrConflict)
	before := f.calls
	changedReason.Reason = Reason("caller commentary")
	expect(t, svc, actor, changedReason, "", ErrInvalid)
	if f.calls != before {
		t.Fatal("unbounded report reason reached the owning transaction")
	}
	for _, bad := range []Action{0, 255} {
		malformed := svc.prepare(actor, c)
		malformed.audit.Action = bad
		reads := f.receiptReads
		if _, err := f.CommitAuthorizedReport(t.Context(), malformed); err != ErrNotFound || f.receiptReads != reads {
			t.Fatal("unknown action consulted receipt")
		}
	}
	changed := c
	changed.Target.ID = mustID(t, "fixture-other-target")
	reads := f.receiptReads
	expect(t, svc, actor, changed, "", ErrNotFound)
	if f.receiptReads != reads {
		t.Fatal("absent evidence exposed prior command")
	}
	f.visible[evidence{actor, changed.Target}] = true
	expect(t, svc, actor, changed, "", ErrConflict)

	f.visible[evidence{actor, c.Target}] = false
	reads = f.receiptReads
	expect(t, svc, actor, c, "", ErrNotFound)
	if f.receiptReads != reads {
		t.Fatal("hidden evidence exposed prior receipt")
	}
	delete(f.allowed, key)
	f.visible[evidence{actor, c.Target}] = true
	fresh := actor
	fresh.Generation = session.Generation(2)
	f.allowed[reportGrant{fresh, c.Target.Route, Submit}] = true
	expect(t, svc, actor, c, "", ErrNotFound)
	if f.receiptReads != reads {
		t.Fatal("revoked issued generation consulted prior receipt")
	}
	f.visible[evidence{fresh, c.Target}] = true
	expect(t, svc, fresh, c, "report-1", nil)
	if len(f.operations) != 1 {
		t.Fatal("exact authorized replay wrote an extra report")
	}
}

func TestReportTenantActorScopingAndMinimalAudit(t *testing.T) {
	svc, f, a, c := setup(t)
	f.allowed[reportGrant{a, c.Target.Route, Submit}] = true
	f.visible[evidence{a, c.Target}] = true
	expect(t, svc, a, c, "report-1", nil)
	otherTenant := c
	otherTenant.Target = target(t, "tenant-b", "room", "fixture-target")
	calls := f.calls
	expect(t, svc, a, otherTenant, "", ErrNotFound)
	if f.calls != calls {
		t.Fatal("foreign target reached owning transaction")
	}
	b := Actor{otherTenant.Target.Route.Tenant(), a.Subject, 1}
	f.allowed[reportGrant{b, otherTenant.Target.Route, Submit}] = true
	f.visible[evidence{b, otherTenant.Target}] = true
	expect(t, svc, b, otherTenant, "report-2", nil)
	peer := Actor{a.Tenant, "other-fixture-actor", 1}
	f.allowed[reportGrant{peer, c.Target.Route, Submit}] = true
	f.visible[evidence{peer, c.Target}] = true
	expect(t, svc, peer, c, "report-3", nil)
	for k, row := range f.operations {
		event := row.audit
		data, err := json.Marshal(event)
		if err != nil || event.Operation != k || event.Version != 1 || event.Action != Submit ||
			strings.Contains(string(data), "fixture") || strings.Contains(string(data), "tenant") {
			t.Fatalf("unexpected internal audit shape: %v", err)
		}
	}
}

type reportPort func(context.Context, Prepared) (CommitReceipt, error)

func (f reportPort) CommitAuthorizedReport(ctx context.Context, p Prepared) (CommitReceipt, error) {
	return f(ctx, p)
}

func TestAmbiguousReportResultAndEventFailureDoNotManufactureAcceptance(t *testing.T) {
	svc, f, a, c := setup(t)
	f.allowed[reportGrant{a, c.Target.Route, Submit}] = true
	f.visible[evidence{a, c.Target}] = true
	f.refuseEvent = true
	expect(t, svc, a, c, "", ErrUnavailable)
	if len(f.operations) != 0 {
		t.Fatal("failed model audit inserted partial report")
	}
	f.refuseEvent = false
	f.loseResult = true
	expect(t, svc, a, c, "", ErrUnavailable)
	if f.calls != 2 || len(f.operations) != 1 {
		t.Fatal("uncertain result retried automatically or lost committed state")
	}
	expect(t, svc, a, c, "report-1", nil)
	if f.calls != 3 || len(f.operations) != 1 {
		t.Fatal("exact manual retry did not reuse committed state")
	}

	for _, d := range []string{"late", "malformed-receipt", "mismatched-digest"} {
		t.Run(d, func(t *testing.T) {
			receiptID := mustID(t, "test-receipt")
			port := reportPort(func(ctx context.Context, p Prepared) (CommitReceipt, error) {
				got := CommitReceipt{p.Audit().Operation, p.Digest(), receiptID}
				switch d {
				case "late":
					<-ctx.Done()
				case "malformed-receipt":
					got.ReportID = message.ID{}
				case "mismatched-digest":
					got.Digest = [32]byte{1}
				}
				return got, nil
			})
			withPort, err := New(port, [32]byte{1}, 5*time.Millisecond)
			if err != nil {
				t.Fatal(err)
			}
			expect(t, withPort, a, c, "", ErrUnavailable)
		})
	}
}

func TestReportUsesExclusiveEffectiveDeadlineBeforeTimerDelivery(t *testing.T) {
	parentDeadline := time.Now().Add(time.Hour)
	parent, cancelParent := context.WithDeadline(t.Context(), parentDeadline)
	defer cancelParent()
	op, cancel := context.WithDeadline(parent, parentDeadline.Add(time.Hour))
	defer cancel()
	effective, ok := op.Deadline()
	if !ok || effective != parentDeadline || op.Err() != nil {
		t.Fatal("fixture did not preserve the tighter live caller deadline")
	}
	for _, tc := range []struct {
		at   time.Time
		want bool
	}{
		{effective.Add(-time.Nanosecond), true},
		{effective, false},
		{effective.Add(time.Nanosecond), false},
	} {
		if got := withinBudget(op, tc.at); got != tc.want {
			t.Fatalf("deadline offset %v was accepted=%t; want %t", tc.at.Sub(effective), got, tc.want)
		}
	}
	cancel()
	if withinBudget(op, effective.Add(-time.Nanosecond)) {
		t.Fatal("explicitly canceled context was accepted")
	}
}
