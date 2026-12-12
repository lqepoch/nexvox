package memory

import (
	"context"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/domain/session"
	"github.com/lqepoch/nexvox/internal/service/moderation"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

func TestPrivatePairAcceptsOfflineRecipientWithoutReadOrDelivery(t *testing.T) {
	ctx := t.Context()
	owner, blocks, _, a, b := localBlocksFixture(t)
	sender, err := blocks.EnablePrivatePairSend(ctx, [2]bool{true, false}, 1)
	if err != nil {
		t.Fatal(err)
	}
	key, _ := message.ParseID("first-private")
	first, err := sender.Send(ctx, a, key, "offline hello")
	if err != nil || first.ID.String() == "" {
		t.Fatal("offline canonical peer did not receive a local acceptance receipt", err)
	}
	if got, err := sender.Send(ctx, a, key, "offline hello"); err != nil || got != first {
		t.Fatal("exact retry changed receipt", err)
	}
	if got, err := sender.Send(ctx, a, key, "different"); err != privatemessage.ErrConflict || got != (privatemessage.Receipt{}) {
		t.Fatal("content mismatch did not conflict", err)
	}
	if got, err := sender.Send(ctx, b, key, "opposite"); err != privatemessage.ErrDenied || got != (privatemessage.Receipt{}) {
		t.Fatal("one direction inherited the other's grant", err)
	}
	unused, _ := message.ParseID("private-cap")
	if got, err := sender.Send(ctx, a, unused, "must not evict first"); err != privatemessage.ErrUnconfirmed || got != (privatemessage.Receipt{}) {
		t.Fatal("saturated owner invented a receipt", err)
	}
	row := sender.state.rows[first.Key]
	if len(sender.state.rows) != 1 || row.receipt != first || row.request.Body != "offline hello" ||
		row.intent.recipient.Account() != b.Actor.Subject.String() ||
		row.intent.recipient.Tenant() != b.Actor.Tenant || row.intent.messageID != first.ID || owner.privatePair != nil {
		t.Fatal("expected one immutable message/receipt/private recipient intent and no locator")
	}
	if _, err := blocks.Apply(ctx, b, a.Actor, blockCmd("block-after-acceptance", moderation.Block, 0)); err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{"offline hello", "different"} {
		if got, err := sender.Send(ctx, a, key, body); err != privatemessage.ErrDenied || got != (privatemessage.Receipt{}) {
			t.Fatal("blocked retry disclosed acceptance or conflict")
		}
	}
	if len(sender.state.rows) != 1 || sender.state.rows[first.Key] != row {
		t.Fatal("block rewrote prior acceptance")
	}
}

type pausePairAppend[P GenerationPrincipal] struct {
	attempt *pairSendAttempt[P]
	ready   chan struct{}
	resume  chan struct{}
}

func (p pausePairAppend[P]) AppendPrivate(ctx context.Context, record privatemessage.Record) (privatemessage.Receipt, error) {
	close(p.ready)
	select {
	case <-p.resume:
		return p.attempt.AppendPrivate(ctx, record)
	case <-ctx.Done():
		return privatemessage.Receipt{}, privatemessage.ErrUnconfirmed
	}
}

func TestPrivatePairAcceptanceRechecksLiveOwnerBeforeAppend(t *testing.T) {
	for _, operation := range []string{"block by sender", "block by peer", "send grant changed", "session revoked", "peer banned", "canceled"} {
		t.Run(operation, func(t *testing.T) {
			owner, blocks, accounts, a, b := localBlocksFixture(t)
			sender, err := blocks.EnablePrivatePairSend(t.Context(), [2]bool{true, true}, 1)
			if err != nil {
				t.Fatal(err)
			}
			key, _ := message.ParseID("paused-before-commit")
			attempt, err := sender.prepare(a, key, "bounded causal example")
			if err != nil {
				t.Fatal(err)
			}
			pause := pausePairAppend[sessionregistry.Principal]{attempt, make(chan struct{}), make(chan struct{})}
			app, err := privatemessage.New(attempt, pause, time.Now, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			type result struct {
				receipt privatemessage.Receipt
				err     error
			}
			done := make(chan result, 1)
			go func() {
				receipt, err := app.Send(ctx, attempt.request)
				done <- result{receipt, err}
			}()
			select {
			case <-pause.ready:
			case <-done:
				t.Fatal("send completed before the causal checkpoint")
			case <-ctx.Done():
				t.Fatal("send did not reach the causal checkpoint")
			}
			want := privatemessage.ErrDenied
			switch operation {
			case "block by sender", "block by peer":
				first, second := a, b
				if operation == "block by peer" {
					first, second = b, a
				}
				_, err = blocks.Apply(ctx, first, second.Actor, blockCmd("queued-before-block", moderation.Block, 0))
			case "send grant changed":
				_, err = sender.ChangeSendGrant(ctx, a.Actor, 1, true)
			case "session revoked":
				_, err = owner.Generations().CompareAndAdvance(ctx, accounts[0].Principal, 1)
			case "peer banned":
				setLocalBan(t, owner, b.Actor, session.BanTimed, time.Now().Add(time.Hour))
			case "canceled":
				cancel()
				want = privatemessage.ErrUnconfirmed
			}
			if err != nil {
				t.Fatal(err)
			}
			close(pause.resume)
			select {
			case got := <-done:
				if got.err != want || got.receipt != (privatemessage.Receipt{}) {
					t.Fatalf("late acceptance = %v, want %v", got.err, want)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("late acceptance did not terminate")
			}
			if len(sender.state.rows) != 0 || owner.privatePair != nil {
				t.Fatal("denied authorization left a partial acceptance or locator")
			}
		})
	}
}

func TestPrivatePairSendChecksInboundMuteAndExpiry(t *testing.T) {
	ctx := t.Context()
	owner, blocks, _, a, b := localBlocksFixture(t)
	sender, err := blocks.EnablePrivatePairSend(ctx, [2]bool{true, true}, 2)
	if err != nil {
		t.Fatal(err)
	}
	pair := sender.state.profile.pair
	mute := func(until time.Time) {
		t.Helper()
		if err := owner.moderation.lock(ctx); err != nil {
			t.Fatal(err)
		}
		defer owner.moderation.unlock()
		// Seed a preexisting authority row without exporting a mute command.
		// 预置权威状态，不公开禁言命令。
		current := owner.moderation.rows[pair]
		current.Pair = pair
		current.Revision++
		edge := &current.First
		if pair.Second() == b.Actor.Subject {
			edge = &current.Second
		}
		edge.Revision++
		edge.MutedUntil = until
		owner.moderation.rows[pair] = current
	}
	key, _ := message.ParseID("directional-mute")
	mute(time.Now().Add(time.Minute))
	if got, err := sender.Send(ctx, a, key, "inbound"); err != privatemessage.ErrDenied || got != (privatemessage.Receipt{}) {
		t.Fatal("active recipient mute did not deny sender")
	}
	if got, err := sender.Send(ctx, b, key, "reverse"); err != nil || got.ID.String() == "" {
		t.Fatal("mute direction leaked into reverse send", err)
	}
	mute(time.Now().Add(-time.Minute))
	expired := a
	expired.ExpiresAt = time.Now().Add(-time.Nanosecond)
	if got, err := sender.Send(ctx, expired, key, "inbound"); err != privatemessage.ErrDenied || got != (privatemessage.Receipt{}) || len(sender.state.rows) != 1 {
		t.Fatal("expired sender admitted after mute ended")
	}
	if got, err := sender.Send(ctx, a, key, "inbound"); err != nil || got.ID.String() == "" || len(sender.state.rows) != 2 {
		t.Fatal("fresh send after mute expiry failed", err)
	}
}
