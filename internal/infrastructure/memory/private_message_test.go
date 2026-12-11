package memory

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

func fixtureRequest(t *testing.T, tenantName, actorName, peerName string) privatemessage.Request {
	t.Helper()
	tenant, err := channel.ParseTenantID(tenantName)
	if err != nil {
		t.Fatal(err)
	}
	actor, err := channel.NewPrivateParticipant(tenant, actorName)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := channel.NewPrivateParticipant(tenant, peerName)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := channel.NewPrivatePair(actor, peer)
	if err != nil {
		t.Fatal(err)
	}
	retry, err := message.ParseID("retry")
	if err != nil {
		t.Fatal(err)
	}
	return privatemessage.Request{Scope: privatemessage.Scope{Actor: actor, Peer: peer, Pair: pair}, RetryKey: retry, Body: "exact content"}
}

func TestPrivateMemoryScopedRetriesAndLimits(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	clock := func() time.Time { return now }
	f, err := NewPrivateMessageFixture(3, 2, clock)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := privatemessage.New(f, f, clock, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	local := fixtureRequest(t, "local", "alex", "bo")
	foreign := fixtureRequest(t, "foreign", "alex", "bo")
	inverse := fixtureRequest(t, "local", "bo", "alex")
	extra := fixtureRequest(t, "overflow", "alex", "bo")
	if _, err = svc.Send(ctx, local); !errors.Is(err, privatemessage.ErrDenied) {
		t.Fatal(err)
	}
	for _, req := range []privatemessage.Request{local, foreign, inverse} {
		if rev, err := f.SetRule(ctx, req.Scope, 0, true); rev != 1 || err != nil {
			t.Fatalf("provision: %d %v", rev, err)
		}
	}
	if _, err = f.SetRule(ctx, extra.Scope, 0, true); !errors.Is(err, ErrPrivateMemoryFull) {
		t.Fatal(err)
	}
	first, err := svc.Send(ctx, local)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 25; i++ {
		wg.Go(func() {
			got, err := svc.Send(ctx, local)
			if err != nil || got != first {
				t.Errorf("retry: %v", err)
			}
		})
	}
	wg.Wait()
	other, err := svc.Send(ctx, foreign)
	if err != nil || other.ID == first.ID || other.Key == first.Key {
		t.Fatalf("tenant isolation: %v", err)
	}
	if _, err = svc.Send(ctx, inverse); !errors.Is(err, privatemessage.ErrUnconfirmed) {
		t.Fatal(err)
	}
	changed := local
	changed.Body += " changed"
	if _, err = svc.Send(ctx, changed); !errors.Is(err, privatemessage.ErrConflict) {
		t.Fatal(err)
	}
	if _, err = f.SetRule(ctx, local.Scope, 0, false); !errors.Is(err, privatemessage.ErrConflict) {
		t.Fatal(err)
	}
	if _, err = f.SetRule(ctx, local.Scope, 1, false); err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Send(ctx, local); !errors.Is(err, privatemessage.ErrDenied) {
		t.Fatal(err)
	}
	if got, err := svc.Send(ctx, foreign); err != nil || got != other {
		t.Fatalf("unrelated tenant failed: %v", err)
	}
	if len(f.messages) != 2 || f.messages[first.Key].record.Request != local {
		t.Fatal("bad retained acceptance")
	}
}

type pausePrivateAppender struct {
	f        *PrivateMessageFixture
	supplied chan privatemessage.Record
	resume   chan struct{}
}

func (p pausePrivateAppender) AppendPrivate(ctx context.Context, r privatemessage.Record) (privatemessage.Receipt, error) {
	select {
	case p.supplied <- r:
	case <-ctx.Done():
		return privatemessage.Receipt{}, ctx.Err()
	}
	select {
	case <-p.resume:
	case <-ctx.Done():
		return privatemessage.Receipt{}, ctx.Err()
	}
	return p.f.AppendPrivate(ctx, r)
}

func TestPrivateMemoryFencesActualConcurrentWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	now := time.Now()
	clock := func() time.Time { return now }
	f, err := NewPrivateMessageFixture(2, 3, clock)
	if err != nil {
		t.Fatal(err)
	}
	req := fixtureRequest(t, "local", "alex", "bo")
	foreign := fixtureRequest(t, "foreign", "alex", "bo")
	for _, v := range []privatemessage.Request{req, foreign} {
		if _, err = f.SetRule(ctx, v.Scope, 0, true); err != nil {
			t.Fatal(err)
		}
	}
	appender := pausePrivateAppender{f, make(chan privatemessage.Record), make(chan struct{})}
	svc, err := privatemessage.New(f, appender, clock, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { _, err := svc.Send(ctx, req); result <- err }()
	var record privatemessage.Record
	select {
	case record = <-appender.supplied:
	case err := <-result:
		t.Fatalf("send ended early: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Still allowed, but the old revision must not be usable.
	// 当前规则仍允许，但旧版本不能继续使用。
	if _, err = f.SetRule(ctx, req.Scope, 1, true); err != nil {
		t.Fatal(err)
	}
	close(appender.resume)
	select {
	case err := <-result:
		if !errors.Is(err, privatemessage.ErrDenied) {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if len(f.messages) != 0 {
		t.Fatal("stale grant committed")
	}
	baseline, err := privatemessage.New(f, f, clock, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = baseline.Send(ctx, req); err != nil {
		t.Fatal(err)
	}
	if _, err = baseline.Send(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	record.Request.Scope = foreign.Scope
	if _, err = f.AppendPrivate(ctx, record); !errors.Is(err, privatemessage.ErrDenied) {
		t.Fatal(err)
	}
	if len(f.messages) != 2 {
		t.Fatal("scope mix committed")
	}
}

func TestPrivateMemoryExpiryCancellationAndMalformedRecord(t *testing.T) {
	now := time.Now()
	f, err := NewPrivateMessageFixture(1, 1, func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	req := fixtureRequest(t, "local", "alex", "bo")
	if _, err = f.SetRule(ctx, req.Scope, 0, true); err != nil {
		t.Fatal(err)
	}
	var record privatemessage.Record
	capture := pausePrivateAppender{f, make(chan privatemessage.Record, 1), make(chan struct{})}
	close(capture.resume)
	svc, err := privatemessage.New(f, capture, func() time.Time { return now }, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Send(ctx, req); err != nil {
		t.Fatal(err)
	}
	record = <-capture.supplied
	malformed := record
	malformed.ContentHash[0] ^= 1
	if _, err = f.AppendPrivate(ctx, malformed); !errors.Is(err, privatemessage.ErrDenied) {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err = f.AppendPrivate(canceled, record); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	now = now.Add(privateMemoryGrantTTL)
	if _, err = f.AppendPrivate(ctx, record); !errors.Is(err, privatemessage.ErrDenied) {
		t.Fatal(err)
	}
}
