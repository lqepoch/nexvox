package dynamo

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge/valkey"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

func TestAWSEmulatorProtectedTypedGroupAdmission(t *testing.T) {
	if os.Getenv(localfixture.AWSEmulatorDirEnv) == "" || os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("requires explicitly owned signed AWS Emulator")
	}
	login := ownedEmulatorAccessToken(t)
	ctx, stop := context.WithTimeout(t.Context(), 12*time.Second)
	defer stop()
	client, closeClient, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeClient)
	table, directoryTable := localfixture.Table(t, ctx, client), localfixture.Table(t, ctx, client)
	route, err := channel.ParseWorldRoutingKey(channel.KindGuild, "group-tenant", "group-world", "shared-group")
	if err != nil {
		t.Fatal(err)
	}
	tenant, world := route.Scope().Tenant(), route.Scope().World()
	account, _ := identity.ParseUserID("group-account")
	character, _ := message.ParseID("group-character")
	issuer, _ := message.ParseID("group-issuer")
	audience, _ := message.ParseID("group-audience")
	actor := identity.ProtectedActor{Tenant: tenant, World: world, Account: account, Character: character, Generation: 1, Revision: 1}
	put := func(table string, row map[string]types.AttributeValue) {
		t.Helper()
		if _, err := client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &table, Item: row}); err != nil {
			t.Fatal("could not provision the exact typed group fixture", err)
		}
	}
	active := &types.AttributeValueMemberBOOL{Value: true}
	window := protectedInt(time.Now().Add(time.Minute).UnixNano())
	seedActor := func(a identity.ProtectedActor) {
		t.Helper()
		key := protectedBindingKey(tenant, a.Account)
		row := protectedActorItem(a)
		row["pk"], row["sk"], row["schema"], row["active"], row["valid_ns"] = key["pk"], key["sk"], str(bindingSchema), active, window
		put(table, row)
	}
	seedActor(actor)
	external := identity.IssuerSubject{Issuer: login.identity.Issuer, Subject: login.identity.Subject}
	bind := cognitoBindingKey(external)
	bind["schema"], bind["issuer"], bind["subject"], bind["tenant"] = str(cognitoBindingSchema), str(external.Issuer), str(external.Subject), str(tenant.String())
	bind["account"], bind["active"], bind["valid_ns"] = str(account.String()), active, window
	put(directoryTable, bind)
	resolver, err := NewCognitoBindingResolver(CognitoBindingConfig{Issuer: external.Issuer, Tenant: tenant, Table: directoryTable, Timeout: time.Second}, client)
	if err != nil {
		t.Fatal(err)
	}
	auth, err := identity.StartCognitoLocal(ctx, identity.Config{
		Cognito: cognitoConfigForLocalHost(login, external.Issuer), Tenant: tenant, Resolver: resolver,
		RefreshInterval: 15 * time.Second, RefreshTimeout: time.Second, BindingTimeout: time.Second, MaxBindingAge: 30 * time.Second,
	}, login.emulator)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		drain, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := auth.Close(drain); err != nil {
			t.Error(err)
		}
	}()
	authority, err := NewSessionAuthority(table, client)
	if err != nil {
		t.Fatal(err)
	}
	sessions, err := identity.NewProtectedSessions(auth, authority, identity.SessionConfig{Tenant: tenant, Issuer: issuer, Audience: audience,
		Lifetime: 20 * time.Second, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	loginActor := func() identity.ProtectedActor {
		t.Helper()
		bearer, _, err := sessions.Exchange(ctx, login.token, character)
		if err != nil {
			t.Fatal("owned Cognito session was not issued", err)
		}
		ref, err := sessions.Bind(ctx, bearer.Reveal())
		verified, ok := ref.Initial()
		if err != nil || !ok {
			t.Fatal("owned sealed Cognito session was not bound", err)
		}
		return verified.Actor
	}
	current := loginActor()
	provider, err := NewProtectedGroupSubscription(table, client)
	if err != nil {
		t.Fatal(err)
	}
	deny := func(who identity.ProtectedActor, key channel.RoutingKey) {
		t.Helper()
		if err := provider.Authorize(ctx, who, key); !errors.Is(err, identity.ErrUnauthenticated) {
			t.Fatal("unexpected group policy outcome", err)
		}
	}
	groupRow := func(key map[string]types.AttributeValue, scope channel.RoutingKey, schema string) map[string]types.AttributeValue {
		key["schema"], key["tenant"], key["world"], key["channel"], key["kind"] =
			str(schema), str(tenant.String()), str(world.String()), str(scope.ID().String()), protectedUint(uint64(scope.Kind()))
		return key
	}
	define := func(scope channel.RoutingKey, revision uint64, enabled bool) {
		row := groupRow(protectedGroupDefinitionKey(scope), scope, protectedGroupDefinitionSchema)
		row["revision"], row["active"] = protectedUint(revision), &types.AttributeValueMemberBOOL{Value: enabled}
		put(table, row)
	}
	member := func(scope channel.RoutingKey, revision, def uint64, who identity.ProtectedActor, subscribed bool) {
		row := groupRow(protectedGroupMemberKey(scope, account), scope, protectedGroupMemberSchema)
		row["revision"], row["definition_revision"] = protectedUint(revision), protectedUint(def)
		row["present"], row["subscribe"] = active, &types.AttributeValueMemberBOOL{Value: subscribed}
		row["account"], row["character"] = str(account.String()), str(character.String())
		row["generation"], row["binding_revision"] = protectedUint(uint64(who.Generation)), protectedUint(who.Revision)
		put(table, row)
	}
	deny(current, route)
	define(route, 1, true)
	member(route, 1, 1, current, false)
	deny(current, route)
	member(route, 2, 1, current, true)
	if err := provider.Authorize(ctx, current, route); err != nil {
		t.Fatal("owned typed group admission did not use the verified session and explicit grant", err)
	}
	for _, kind := range []channel.ChannelKind{channel.KindAlliance, channel.KindParty, channel.KindRaid, channel.KindWorld, channel.KindTrade, channel.KindMap} {
		other, _ := channel.NewRoutingKey(kind, route.Scope(), route.ID())
		deny(current, other)
	}
	define(route, 2, false)
	deny(current, route)
	define(route, 3, true)
	deny(current, route)
	member(route, 3, 3, current, true)
	actor.Generation++
	actor.Revision++
	seedActor(actor)
	deny(current, route)
	fresh := loginActor()
	deny(fresh, route)
	member(route, 4, 3, fresh, true)
	if err := provider.Authorize(ctx, fresh, route); err != nil {
		t.Fatal("explicit new generation and current group membership were refused", err)
	}
	for _, kind := range []channel.ChannelKind{channel.KindAlliance, channel.KindParty, channel.KindRaid} {
		other, _ := channel.NewRoutingKey(kind, route.Scope(), route.ID())
		define(other, 1, true)
		deny(fresh, other)
		member(other, 1, 1, fresh, true)
		if err := provider.Authorize(ctx, fresh, other); err != nil {
			t.Fatal("shared typed authority did not admit an explicitly provisioned kind", err)
		}
	}
	writerID, _ := message.ParseID("owned-removal-writer")
	setWriter := func(epoch uint64, enabled bool) {
		w := groupRow(protectedGroupWriterKey(route, writerID), route, protectedGroupWriterSchema)
		w["owner"], w["epoch"], w["enabled"] = str(writerID.String()), protectedUint(epoch), &types.AttributeValueMemberBOOL{Value: enabled}
		put(table, w)
	}
	retired, err := NewGroupRemovalOwner(table, client, route, writerID, 1)
	if err != nil {
		t.Fatal(err)
	}
	revokeDenied := func(owner *GroupRemovalOwner, target identity.ProtectedActor, def, rev uint64) {
		t.Helper()
		if got, err := owner.Revoke(ctx, target, def, rev); got != 0 || !errors.Is(err, identity.ErrUnauthenticated) {
			t.Fatal("an unqualified removal writer changed membership", err)
		}
	}
	revokeDenied(retired, fresh, 3, 4)
	setWriter(1, false)
	revokeDenied(retired, fresh, 3, 4)
	setWriter(2, true)
	revokeDenied(retired, fresh, 3, 4)
	owner, err := NewGroupRemovalOwner(table, client, route, writerID, 2)
	if err != nil {
		t.Fatal(err)
	}
	revokeDenied(owner, current, 3, 4)
	revokeDenied(owner, fresh, 2, 4)
	revokeDenied(owner, fresh, 3, 3)
	if err := provider.Authorize(ctx, fresh, route); err != nil {
		t.Fatal("a rejected owner action changed current membership", err)
	}
	var broker *valkey.ProtectedLoopback
	nodes := 1
	if pinned := os.Getenv("NEXVOX_DYNAMO_VALKEY_SERVER"); pinned != "" {
		broker = ownedProtectedClaimBroker(t, ctx, pinned)
		nodes = 2
	}
	var worldAuthority *ProtectedWorldSubscription
	if broker != nil {
		control, err := channel.NewWorldChannelKey(tenant, world, route.ID())
		if err != nil {
			t.Fatal(err)
		}
		row := protectedWorldSubscriptionKey(control)
		row["schema"], row["tenant"], row["world"] = str(protectedWorldSubscriptionSchema), str(tenant.String()), str(world.String())
		row["channel"], row["revision"], row["public_live"] = str(control.Channel().String()), protectedUint(1), active
		put(table, row)
		worldAuthority, err = NewProtectedWorldSubscription(table, client)
		if err != nil {
			t.Fatal(err)
		}
	}
	sockets := make([]ownedGroupSocket, 0, nodes)
	for range nodes {
		sockets = append(sockets, openOwnedGroupSocket(t, ctx, authority, sessions, login.token, fresh, route, provider, worldAuthority, broker))
	}
	denyPlayerSend := func(target channel.RoutingKey) {
		t.Helper()
		if got, err := sockets[0].sendPlayer(target, "unauthorized group body"); got.String() != "" || !errors.Is(err, send.ErrDenied) {
			t.Fatal("group publication without current exact authorization returned success", err)
		}
	}
	if broker != nil {
		denyPlayerSend(route)
		setSend := func(memberRevision uint64, allowed bool) {
			row := groupRow(protectedGroupSendKey(route, fresh.Account), route, protectedGroupSendSchema)
			row["account"], row["character"] = str(fresh.Account.String()), str(fresh.Character.String())
			row["generation"], row["binding_revision"] = protectedUint(uint64(fresh.Generation)), protectedUint(fresh.Revision)
			row["definition_revision"], row["member_revision"], row["revision"] = protectedUint(3), protectedUint(memberRevision), protectedUint(1)
			row["allowed"] = &types.AttributeValueMemberBOOL{Value: allowed}
			put(table, row)
		}
		setSend(3, true)
		denyPlayerSend(route)
		setSend(4, false)
		denyPlayerSend(route)
		setSend(4, true)
		other, valid := channel.NewRoutingKey(channel.KindAlliance, route.Scope(), route.ID())
		if !valid {
			t.Fatal("could not construct an independent group route")
		}
		denyPlayerSend(other)
		const body = "authorized player group body"
		id, err := sockets[0].sendPlayer(route, body)
		if err != nil || id.String() == "" {
			t.Fatal("current signed player and group send grant did not publish", err)
		}
		for _, socket := range sockets {
			socket.expectPlayer(id, body)
		}
		t.Log("One independent current group-send grant published the same server-attributed v2 player frame to both original native sockets")
	}
	const markerBefore = `{"marker":"before-member-removal"}`
	sockets[0].publish(markerBefore)
	for _, socket := range sockets {
		socket.expectBefore(markerBefore)
	}
	if worldAuthority != nil {
		sockets[0].publishWorld("world-before", "World before Guild removal")
		for _, socket := range sockets {
			socket.expectWorld("world-before", "World before Guild removal")
		}
	}
	if worldAuthority != nil {
		elapsed := time.NewTimer(ownedRenewedGroupLease + 200*time.Millisecond)
		defer elapsed.Stop()
		select {
		case <-elapsed.C:
		case <-ctx.Done():
			t.Fatal("the owned renewal observation exceeded its test budget")
		}
		const renewed = `{"marker":"after-original-membership-lease"}`
		sockets[0].publish(renewed)
		for _, socket := range sockets {
			socket.expectBefore(renewed)
		}
		t.Log("Original native Guild subscriptions stayed live after their initial lease under unchanged signed authority")
	}
	type removal struct {
		revision uint64
		err      error
	}
	results := make(chan removal, 2)
	start := make(chan struct{})
	for range 2 {
		go func() {
			<-start
			revision, err := owner.Revoke(ctx, fresh, 3, 4)
			results <- removal{revision, err}
		}()
	}
	close(start)
	success := 0
	for range 2 {
		result := <-results
		switch {
		case result.err == nil && result.revision == 5:
			success++
		case result.revision == 0 && (errors.Is(result.err, identity.ErrUnauthenticated) || errors.Is(result.err, identity.ErrUnavailable)):
		default:
			t.Fatal("invalid response from the competing owner", result.err)
		}
	}
	if success != 1 {
		t.Fatal("the exact removal transaction did not have one confirmed winner")
	}
	deny(fresh, route)
	if broker != nil {
		denyPlayerSend(route)
	}
	for _, socket := range sockets {
		socket.waitForRemoval()
	}
	sockets[0].publish(`{"marker":"after-member-removal"}`)
	for _, socket := range sockets {
		socket.assertFenced()
	}
	if worldAuthority != nil {
		sockets[0].publishWorld("world-after", "World after Guild removal")
		for _, socket := range sockets {
			socket.expectWorld("world-after", "World after Guild removal")
		}
		t.Log("Both original sockets continued receiving World publications after Guild dequeue denial")
	}
	t.Logf("Independent owned DynamoDB rechecks fenced %d existing Guild WSS connections and retained World admission", nodes)
	other, _ := channel.NewRoutingKey(channel.KindAlliance, route.Scope(), route.ID())
	if err := provider.Authorize(ctx, fresh, other); err != nil {
		t.Fatal("Guild membership removal changed the unrelated Alliance owner", err)
	}
	testOwnedGamePlacement(t, ctx, client, table, fresh, provider, put)
	t.Log("Owned Cognito and DynamoDB independently verified current typed group subscription scope")

}
