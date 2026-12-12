package memory

import (
	"context"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

func TestWorldHistoryHideOnlySettledOwnRecordAndPreservesAcceptance(t *testing.T) {
	tenant, _ := channel.ParseTenantID("tenant")
	world, _ := channel.ParseWorldID("world")
	id, _ := channel.ParseChannelID("channel")
	route, _ := channel.NewWorldChannelKey(tenant, world, id)
	now := time.Unix(1000, 0).UTC()
	repo, err := NewRepository(Config{MaxRecords: 8, MaxAttempts: 2, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	actor := history.Actor{Tenant: tenant, Subject: "author"}
	viewer := history.Actor{Tenant: tenant, Subject: "reader"}
	expiry := now.Add(time.Minute)
	bookmark, err := repo.NewWorldBookmark(WorldBookmarkGrant{Route: route, Actor: viewer, Expires: expiry})
	if err != nil {
		t.Fatal(err)
	}
	owner, err := repo.NewWorldHistoryHide(WorldHistoryHideGrant{Route: route, Actor: actor, Expires: expiry})
	if err != nil {
		t.Fatal(err)
	}
	messageID, _ := message.ParseID("ours")
	otherID, _ := message.ParseID("not-ours")
	ours, _ := message.NewEnvelope(messageID, "original body", now)
	other, _ := message.NewEnvelope(otherID, "someone else's text", now)
	if _, err := repo.Append(ctx, route, actor.Subject, "receipt", ours); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(ctx, route, "other-author", "other-key", other); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Hide(ctx, actor, route, messageID, 0); err != ErrConflict {
		t.Fatal("pending admitted", err)
	}
	if _, err := owner.Hide(ctx, actor, route, otherID, 0); err != history.ErrNotFound {
		t.Fatal("other author existence disclosed", err)
	}
	if _, err := owner.Hide(ctx, viewer, route, messageID, 0); err != history.ErrNotFound {
		t.Fatal("viewer gained authority", err)
	}
	claims, err := repo.ClaimDue(ctx, tenant, "worker", 2, time.Second)
	if err != nil || len(claims) != 2 {
		t.Fatal("expected local jobs", err)
	}
	if _, err := owner.Hide(ctx, actor, route, messageID, 0); err != ErrConflict {
		t.Fatal("leased admitted", err)
	}
	for _, claim := range claims {
		if err := repo.Acknowledge(ctx, claim); err != nil {
			t.Fatal(err)
		}
	}
	pre, err := repo.acceptedPrefix(ctx, tenant)
	if err != nil || len(pre) != 2 {
		t.Fatal("initial history snapshot absent")
	}
	if got, err := bookmark.Advance(ctx, viewer, route, messageID); err != nil || got.ID != messageID {
		t.Fatal("initial marker missing", err)
	}
	if rev, err := owner.Hide(ctx, actor, route, messageID, 1); rev != 0 || err != ErrConflict {
		t.Fatal("wrong revision accepted", err)
	}
	for range 2 {
		if rev, err := owner.Hide(ctx, actor, route, messageID, 0); rev != 1 || err != nil {
			t.Fatal("hide or exact repeat failed", err)
		}
	}
	post, err := repo.acceptedPrefix(ctx, tenant)
	if err != nil || len(post) != 1 || post[0].entry.Envelope.ID() != otherID || len(pre) != 2 {
		t.Fatal("future visibility or existing snapshot identity changed", err)
	}
	if got, err := bookmark.Read(ctx, viewer, route); got != (history.Anchor{}) || err != nil {
		t.Fatal("hidden bookmark disclosed", err)
	}
	if got, err := bookmark.Advance(ctx, viewer, route, otherID); got != (history.Anchor{}) || err != nil {
		t.Fatal("hidden cutoff rewound", err)
	}
	if _, err := bookmark.Advance(ctx, viewer, route, messageID); err != history.ErrNotFound {
		t.Fatal("hidden anchor accepted", err)
	}
	if count, more, err := bookmark.Summary(ctx, viewer, route); count != 0 || more || err != nil {
		t.Fatal("summary counted older or hidden row", err)
	}
	replay, err := repo.Append(ctx, route, actor.Subject, "receipt", ours)
	if err != nil || replay.Envelope != ours {
		t.Fatal("legacy replay was changed", err)
	}
	if got, ok, err := repo.Lookup(ctx, tenant, messageID); !ok || err != nil || got.State != Published || got.Envelope != ours {
		t.Fatal("outbox or stored body was modified", err)
	}
	if claims, err := repo.ClaimDue(ctx, tenant, "worker", 2, time.Second); err != nil || len(claims) != 0 {
		t.Fatal("repeat created outbox work", err)
	}
	now = expiry
	if _, err := owner.Hide(ctx, actor, route, messageID, 0); err != history.ErrNotFound {
		t.Fatal("expired exact replay leaked revision", err)
	}
}
