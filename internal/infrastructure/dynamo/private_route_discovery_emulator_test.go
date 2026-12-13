package dynamo

import (
	"context"
	"errors"
	"testing"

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
	table := sender.authority.authorityTable
	tenant := actor.Tenant()
	retry, _ := message.ParseID("dynamic-shared-retry")
	legacyPeer, _ := privatepolicy.ParsePeerReference("not-resolved")
	reads := 0
	probe.countReads = &reads
	if got, err := route.Send(ctx, legacy, legacyPeer, retry, "non-private profile"); !errors.Is(err, privatemessage.ErrDenied) || got.ID.String() != "" || reads != 0 {
		t.Fatal("a legacy session reached private route discovery", err)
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
	}
	t.Log("One signed private caller reached two distinct authorized peers without weakening alias or history fences")
}
