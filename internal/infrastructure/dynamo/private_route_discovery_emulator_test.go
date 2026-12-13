package dynamo

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/privatepolicy"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

func testOwnedAuthoritativePrivatePairs(t *testing.T, ctx context.Context, sender *PrivateSend, history *PrivateHistory,
	probe *interceptedPrivateSend, legacy, current identity.SessionReference, actor channel.PrivateParticipant, actorIncarnation message.ID,
	put func(context.Context, string, map[string]types.AttributeValue),
	setBlock func(context.Context, channel.PrivateParticipant, channel.PrivateParticipant, uint64, bool)) {
	t.Helper()
	route, err := NewAuthoritativePrivateRoute(sender, history)
	if err != nil {
		t.Fatal(err)
	}
	references, err := NewOwnedPrivateMarkerReferences(route)
	if err != nil {
		t.Fatal(err)
	}
	table := sender.authority.authorityTable
	tenant := actor.Tenant()
	retry, _ := message.ParseID("dynamic-shared-retry")
	legacyPeer, _ := privatepolicy.ParsePeerReference("not-resolved")
	reads := 0
	probe.countReads = &reads
	if got, err := route.Send(ctx, legacy, legacyPeer, retry, "non-private profile"); !errors.Is(err, privatemessage.ErrDenied) || got.ID.String() != "" || reads != 0 {
		t.Fatal("a legacy session reached private route discovery", err)
	}
	if err := route.AcknowledgeRead(ctx, legacy, legacyPeer, 1, retry); !errors.Is(err, privatemessage.ErrDenied) || reads != 0 {
		t.Fatal("a legacy session reached private marker discovery", err)
	}
	probe.countReads = nil

	ids := map[message.ID]bool{}
	for _, name := range []string{"carol", "dan"} {
		participant, _ := channel.NewPrivateParticipant(tenant, name)
		ref, _ := privatepolicy.ParsePeerReference(name + "-reference")
		incarnation, _ := message.ParseID(name + "-incarnation")
		pair, _ := channel.NewPrivatePair(actor, participant)
		scope := privatemessage.Scope{Actor: actor, Peer: participant, Pair: pair}
		account := privatePeerAccountKey(participant)
		account["schema"], account["tenant"], account["account"], account["incarnation"] = str(privatePeerAccountSchema), str(tenant.String()), str(name), str(incarnation.String())
		account["revision"], account["active"] = protectedUint(1), &types.AttributeValueMemberBOOL{Value: true}
		put(ctx, table, account)
		setAlias := func(call context.Context, revision uint64) {
			row := privatePeerAliasKey(tenant, ref)
			row["schema"], row["tenant"], row["reference"] = str(privatePeerAliasSchema), str(tenant.String()), str(ref.String())
			row["account"], row["incarnation"] = str(name), str(incarnation.String())
			row["revision"], row["active"] = protectedUint(revision), &types.AttributeValueMemberBOOL{Value: true}
			put(call, table, row)
		}
		setAlias(ctx, 1)
		setBlock(ctx, actor, participant, 1, false)
		setBlock(ctx, participant, actor, 1, false)
		grant := privateSendGrantKey(scope)
		grant["schema"], grant["tenant"], grant["sender"], grant["recipient"] = str(privateSendGrantSchema), str(tenant.String()), str(actor.Account()), str(name)
		grant["sender_incarnation"], grant["recipient_incarnation"] = str(actorIncarnation.String()), str(incarnation.String())
		grant["revision"], grant["allowed"] = protectedUint(1), &types.AttributeValueMemberBOOL{Value: true}
		put(ctx, table, grant)
		body := "private body to " + name

		probe.afterRouteRead = func(call context.Context) { setAlias(call, 2) }
		if got, err := route.Send(ctx, current, ref, retry, body); !errors.Is(err, privatemessage.ErrDenied) || got.ID.String() != "" || probe.afterRouteRead != nil {
			t.Fatal("a changed alias revision silently accepted the older route", err)
		}
		accepted, err := route.Send(ctx, current, ref, retry, body)
		if err != nil || accepted.ID.String() == "" || ids[accepted.ID] {
			t.Fatal("one signed actor could not privately reach two separately authorized peers", err)
		}
		ids[accepted.ID] = true
		if got, err := route.Send(ctx, current, ref, retry, body); err != nil || got.ID != accepted.ID {
			t.Fatal("exact authoritative-route retry did not preserve the original receipt", err)
		}
		if rows, err := route.ReadRecent(ctx, current, ref, 1); !errors.Is(err, privatemessage.ErrDenied) || rows != nil {
			t.Fatal("write authorization disclosed private history", err)
		}
		historyGrant := privateHistoryGrantKey(actor, participant)
		historyGrant["schema"], historyGrant["tenant"], historyGrant["viewer"], historyGrant["peer"] = str(privateHistoryGrantSchema), str(tenant.String()), str(actor.Account()), str(name)
		historyGrant["viewer_incarnation"], historyGrant["peer_incarnation"] = str(actorIncarnation.String()), str(incarnation.String())
		historyGrant["revision"], historyGrant["allowed"] = protectedUint(1), &types.AttributeValueMemberBOOL{Value: true}
		put(ctx, table, historyGrant)
		probe.afterRouteRead = func(call context.Context) { setAlias(call, 3) }
		if rows, err := route.ReadRecent(ctx, current, ref, 1); !errors.Is(err, privatemessage.ErrDenied) || rows != nil || probe.afterRouteRead != nil {
			t.Fatal("history ignored the originally selected alias revision", err)
		}
		if rows, err := route.ReadRecent(ctx, current, ref, 1); err != nil || len(rows) != 1 || rows[0].ID != accepted.ID || rows[0].Body != body {
			t.Fatal("current private history did not return only the selected conversation", err)
		}
		if name == "carol" {
			_, oldReference, err := references.ReadRecent(ctx, current, ref, 1)
			if err != nil || oldReference == "" {
				t.Fatal("the signed directory owner did not issue a protected read reference", err)
			}
			setAlias(ctx, 4)
			if err := references.Acknowledge(ctx, current, ref, oldReference); !errors.Is(err, privatemessage.ErrDenied) {
				t.Fatal("an old read reference matched a newer alias revision", err)
			}
			_, freshReference, err := references.ReadRecent(ctx, current, ref, 1)
			if err != nil || freshReference == "" || references.Acknowledge(ctx, current, ref, freshReference) != nil {
				t.Fatal("fresh same-conversation reference could not acknowledge under current authority", err)
			}
			checkOwnedSelfReadMarker(t, ctx, route, current, ref, accepted.ID, probe,
				func(call context.Context) { setBlock(call, participant, actor, 2, true) },
				func(call context.Context) { setBlock(call, participant, actor, 3, false) })
		} else {
			for prior := range ids {
				if prior != accepted.ID && !errors.Is(route.AcknowledgeRead(ctx, current, ref, 1, prior), privatemessage.ErrDenied) {
					t.Fatal("an ID from a different conversation advanced the marker")
				}
			}
		}
	}
	t.Log("One signed private caller reached two distinct authorized peers without weakening alias or history fences")
}

func checkOwnedSelfReadMarker(t *testing.T, ctx context.Context, route *AuthoritativePrivateRoute, ref identity.SessionReference,
	peer privatepolicy.PeerReference, first message.ID, probe *interceptedPrivateSend, block, unblock func(context.Context)) {
	t.Helper()
	markerKey := func(ordinal uint64) map[string]types.AttributeValue {
		t.Helper()
		h := route.history
		selected, err := h.authority.discoverPrivateRoute(ctx, ref, h.tenant, peer)
		if err != nil {
			t.Fatal(err)
		}
		_, proof, err := h.readWindowProof(ctx, ref, selected.scope.Pair, selected.scope.Actor, peer, ordinal, 1, selected.epoch, selected.alias)
		if err != nil {
			t.Fatal(err)
		}
		return privateReadMarkerKey(proof.mostRecent)
	}
	assertMarker := func(key map[string]types.AttributeValue, ordinal uint64, id message.ID) {
		t.Helper()
		h := route.history
		row, err := h.authority.client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &h.messages, Key: key, ConsistentRead: aws.Bool(true)})
		if err != nil || row == nil || protectedReadUint(row.Item["ordinal"]) != ordinal || getString(row.Item, "message_id") != id.String() {
			t.Fatal("signed database did not retain the expected independent marker", err)
		}
	}
	originalKey := markerKey(1)
	for range 2 {
		if err := route.AcknowledgeRead(ctx, ref, peer, 1, first); err != nil {
			t.Fatal("current exact marker did not commit or replay", err)
		}
	}
	assertMarker(originalKey, 1, first)
	nextRetry, _ := message.ParseID("self-marker-next-visible")
	next, err := route.Send(ctx, ref, peer, nextRetry, "new visible message")
	if err != nil {
		t.Fatal(err)
	}
	if err := route.AcknowledgeRead(ctx, ref, peer, 2, next.ID); err != nil {
		t.Fatal("current later marker did not commit", err)
	}
	if err := route.AcknowledgeRead(ctx, ref, peer, 1, first); !errors.Is(err, privatemessage.ErrDenied) {
		t.Fatal("the self marker regressed or disclosed a different result", err)
	}
	probe.before = block
	if err := route.AcknowledgeRead(ctx, ref, peer, 2, next.ID); !errors.Is(err, privatemessage.ErrDenied) || probe.before != nil {
		t.Fatal("a durable block before marker commit was not checked", err)
	}
	assertMarker(originalKey, 2, next.ID)
	unblock(ctx)
	if err := route.AcknowledgeRead(ctx, ref, peer, 2, next.ID); !errors.Is(err, privatemessage.ErrDenied) {
		t.Fatal("a prior visibility epoch accepted a new marker after unblock", err)
	}
	freshRetry, _ := message.ParseID("self-marker-new-epoch")
	fresh, err := route.Send(ctx, ref, peer, freshRetry, "visible only under the new epoch")
	if err != nil {
		t.Fatal(err)
	}
	if err := route.AcknowledgeRead(ctx, ref, peer, 3, fresh.ID); err != nil {
		t.Fatal("new visibility epoch did not accept the new exact marker", err)
	}
	assertMarker(markerKey(3), 3, fresh.ID)
	assertMarker(originalKey, 2, next.ID)
	t.Log("Signed self marker preserved idempotency, monotonicity and distinct bilateral visibility epochs")
}
