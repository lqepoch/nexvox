package memory

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/moderation"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

func latestPrivateFixture(t *testing.T) (*AuditedModeration[sessionregistry.Principal], *LocalOwnBlocks[sessionregistry.Principal], *PrivatePairAuthority[sessionregistry.Principal], *PrivatePairSend[sessionregistry.Principal], LocalBlockCredential, LocalBlockCredential) {
	t.Helper()
	owner, accounts := blockOwner(t, 50)
	blocks, err := owner.EnableLocalOwnBlocks(t.Context(), accounts)
	if err != nil {
		t.Fatal(err)
	}
	receiver, err := blocks.EnablePrivatePairRead(t.Context(), [2]bool{true, true})
	if err != nil {
		t.Fatal(err)
	}
	sender, err := blocks.EnablePrivatePairSend(t.Context(), [2]bool{true, true}, 6)
	if err != nil {
		t.Fatal(err)
	}
	expiry := time.Now().Add(time.Minute)
	a := LocalBlockCredential{modPrincipal(t, "tenant-a", "account-a"), 1, expiry}
	b := LocalBlockCredential{modPrincipal(t, "tenant-a", "account-b"), 1, expiry}
	return owner, blocks, receiver, sender, a, b
}

func TestPrivateLatestDoesNotRestoreOldRowsAfterUnblock(t *testing.T) {
	ctx := t.Context()
	_, blocks, receiver, sender, a, b := latestPrivateFixture(t)
	send := func(actor LocalBlockCredential, id, text string) privatemessage.Receipt {
		t.Helper()
		key, _ := message.ParseID(id)
		got, err := sender.Send(ctx, actor, key, text)
		if err != nil || got.ID.String() == "" {
			t.Fatal("expected accepted private message", err)
		}
		return got
	}
	read := func(who LocalBlockCredential) PrivatePairReadEvidence {
		t.Helper()
		got, err := receiver.AuthorizeRead(ctx, who)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	latest := func(who LocalBlockCredential, evidence PrivatePairReadEvidence, limit int) []PrivateMessageView {
		t.Helper()
		got, err := receiver.LatestPrivate(ctx, who, evidence, limit)
		if err != nil || got == nil {
			t.Fatal("authorized latest projection failed", err)
		}
		return got
	}
	deny := func(who LocalBlockCredential, evidence PrivatePairReadEvidence) {
		t.Helper()
		if got, err := receiver.LatestPrivate(ctx, who, evidence, MaxPrivateLatest); err != moderation.ErrAuditDenied || got != nil {
			t.Fatal("denied page exposed data")
		}
	}
	first := send(a, "old-a", "first body")
	second := send(b, "old-b", "second body")
	if again := send(a, "old-a", "first body"); again != first || len(sender.state.order) != 2 {
		t.Fatal("retry changed acceptance order")
	}
	a0, b0 := read(a), read(b)
	if got := latest(a, a0, 2); len(got) != 2 ||
		got[0] != (PrivateMessageView{ID: second.ID, Body: "second body", Direction: PrivateReceived}) ||
		got[1] != (PrivateMessageView{ID: first.ID, Body: "first body", Direction: PrivateSent}) {
		t.Fatal("wrong bounded commit-order projection")
	}
	if got := latest(b, b0, 1); len(got) != 1 || got[0].ID != second.ID || got[0].Direction != PrivateSent {
		t.Fatal("wrong reverse caller projection or limit")
	}
	deny(a, b0)
	move := func(actor, peer LocalBlockCredential, cmd moderation.AuditedCommand) {
		t.Helper()
		if _, err := blocks.Apply(ctx, actor, peer.Actor, cmd); err != nil {
			t.Fatal(err)
		}
	}
	replay := blockCmd("block-first-epoch", moderation.Block, 0)
	invalid := blockCmd("invalid-block", moderation.Block, 50)
	if _, err := blocks.Apply(ctx, b, a.Actor, invalid); err != moderation.ErrConflict || sender.state.hiddenThrough != 0 {
		t.Fatal("failed audit mutation changed visibility")
	}
	move(b, a, replay)
	move(a, b, blockCmd("block-other-edge", moderation.Block, 0))
	if sender.state.hiddenThrough != 2 {
		t.Fatal("first effective directional block did not cut the pair")
	}
	deny(a, a0)
	deny(b, b0)
	move(b, a, blockCmd("unblock-first-edge", moderation.Unblock, 1))
	deny(a, a0)
	move(a, b, blockCmd("unblock-other-edge", moderation.Unblock, 1))
	deny(a, a0)
	deny(b, b0)
	a1, b1 := read(a), read(b)
	if got := latest(a, a1, MaxPrivateLatest); len(got) != 0 {
		t.Fatal("fresh authorization after unblock restored carried rows")
	}
	third := send(a, "post-clear-a", "new body")
	move(b, a, replay)
	if sender.state.hiddenThrough != 2 || len(sender.state.rows) != 3 {
		t.Fatal("block replay altered current visibility or deleted records")
	}
	for _, who := range []struct {
		credential LocalBlockCredential
		evidence   PrivatePairReadEvidence
		direction  PrivateMessageDirection
	}{{a, a1, PrivateSent}, {b, b1, PrivateReceived}} {
		got := latest(who.credential, who.evidence, MaxPrivateLatest)
		if len(got) != 1 || got[0] != (PrivateMessageView{ID: third.ID, Body: "new body", Direction: who.direction}) ||
			strings.Contains(fmt.Sprintf("%#v", got[0]), "new body") {
			t.Fatal("latest page restored old data, projected wrong direction, or logged body")
		}
	}
	move(a, b, blockCmd("block-new-epoch", moderation.Block, 2))
	if sender.state.hiddenThrough != 3 {
		t.Fatal("new blocking epoch did not cut new rows")
	}
	move(a, b, blockCmd("unblock-new-epoch", moderation.Unblock, 3))
	if got := latest(b, read(b), MaxPrivateLatest); len(got) != 0 || len(sender.state.rows) != 3 {
		t.Fatal("new visibility epoch exposed retained records or destroyed them")
	}
}

func TestPrivateLatestIndependentReadGrantAndDeadline(t *testing.T) {
	ctx := t.Context()
	owner, _, receiver, sender, a, b := latestPrivateFixture(t)
	key, _ := message.ParseID("private-row")
	if _, err := sender.Send(ctx, a, key, "private body"); err != nil {
		t.Fatal(err)
	}
	a0, err := receiver.AuthorizeRead(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	b0, err := receiver.AuthorizeRead(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := receiver.ChangeReadGrant(ctx, b.Actor, 1, false); err != nil {
		t.Fatal(err)
	}
	if got, err := receiver.LatestPrivate(ctx, b, b0, 1); err != moderation.ErrAuditDenied || got != nil {
		t.Fatal("previous read evidence or send grant obtained body")
	}
	if _, err := receiver.ChangeReadGrant(ctx, b.Actor, 2, true); err != nil {
		t.Fatal(err)
	}
	if got, err := receiver.LatestPrivate(ctx, b, b0, 1); err != moderation.ErrAuditDenied || got != nil {
		t.Fatal("read grant ABA revived evidence")
	}
	// A mute changes moderation evidence without advancing the block visibility floor.
	// 禁言改变审核凭证，但不推进阻止操作的可见边界。
	if err := owner.moderation.lock(ctx); err != nil {
		t.Fatal(err)
	}
	pair := receiver.state.blocks.pair
	row := moderation.Snapshot{Pair: pair, Revision: 1}
	if pair.First() == b.Actor.Subject {
		row.First.Revision, row.First.MutedUntil = 1, time.Now().Add(time.Minute)
	} else {
		row.Second.Revision, row.Second.MutedUntil = 1, time.Now().Add(time.Minute)
	}
	owner.moderation.rows[pair] = row
	owner.moderation.unlock()
	if got, err := receiver.LatestPrivate(ctx, a, a0, 1); err != moderation.ErrAuditDenied || got != nil {
		t.Fatal("changed moderation evidence not stale")
	}
	a1, err := receiver.AuthorizeRead(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := receiver.LatestPrivate(ctx, a, a1, 1); err != nil || len(got) != 1 || sender.state.hiddenThrough != 0 {
		t.Fatal("mute should not hide eligible history")
	}
	if err := owner.moderation.lock(ctx); err != nil {
		t.Fatal(err)
	}
	expiring, cancel := context.WithTimeout(ctx, 15*time.Millisecond)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if got, err := receiver.LatestPrivate(expiring, a, a1, 1); err != moderation.ErrUnavailable || got != nil {
			t.Error("effective deadline disclosed body while authority gate was held")
		}
	}()
	<-expiring.Done()
	owner.moderation.unlock()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("bounded history read did not return")
	}
}
