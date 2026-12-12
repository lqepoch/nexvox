package openapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/alliance"
	"github.com/lqepoch/nexvox/internal/app/guild"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const localSpec = "nexvox-local-opt-in.json"

type localWire struct{ tenant channel.TenantID }

func (e localWire) Authenticate(_ context.Context, token string) (httpapi.Actor, error) {
	if token != "player-fixture" {
		return httpapi.Actor{}, httpapi.ErrUnauthenticated
	}
	return httpapi.Actor{Tenant: e.tenant, Subject: "account"}, nil
}
func (e localWire) AuthenticateTradeManager(_ context.Context, token string) (httpapi.TradeManager, error) {
	if token != "manager-fixture" {
		return httpapi.TradeManager{}, httpapi.ErrUnauthenticated
	}
	return httpapi.TradeManager{Tenant: e.tenant, Subject: "manager"}, nil
}
func (e localWire) AuthenticateAllianceWriter(_ context.Context, token string) (alliance.Writer, error) {
	if token != "writer-fixture" {
		return alliance.Writer{}, httpapi.ErrUnauthenticated
	}
	group, _ := alliance.ParseGroupID("group")
	world, _ := channel.ParseWorldID("world")
	scope, _ := channel.NewWorldScope(e.tenant, world)
	return alliance.Writer{ServerID: "writer", Scope: scope, Group: group, Epoch: 2, ExpiresAt: time.Now().Add(time.Minute)}, nil
}
func (e localWire) AuthenticateGuildWriter(_ context.Context, token string) (guild.Writer, error) {
	if token != "guild-writer-fixture" {
		return guild.Writer{}, httpapi.ErrUnauthenticated
	}
	group, _ := guild.ParseGroupID("group")
	world, _ := channel.ParseWorldID("world")
	scope, _ := channel.NewWorldScope(e.tenant, world)
	return guild.Writer{ServerID: "guild-writer", Scope: scope, Group: group, Epoch: 2, ExpiresAt: time.Now().Add(time.Minute)}, nil
}
func (localWire) BroadcastWorld(_ context.Context, _ httpapi.Actor, _ channel.WorldChannelKey, body string) (message.ID, time.Duration, error) {
	switch body {
	case "rate":
		return message.ID{}, 1200 * time.Millisecond, httpapi.ErrRateLimited
	case "unknown":
		return message.ID{}, 0, httpapi.ErrPublicationUnconfirmed
	case "unavailable":
		return message.ID{}, 0, httpapi.ErrUnavailable
	}
	id, _ := message.ParseID("local-example")
	return id, 0, nil
}
func (e localWire) BroadcastTrade(ctx context.Context, a httpapi.Actor, _ channel.RoutingKey, body string) (message.ID, time.Duration, error) {
	return e.BroadcastWorld(ctx, a, channel.WorldChannelKey{}, body)
}
func (localWire) CreateTrade(_ context.Context, _ httpapi.TradeManager, _ channel.RoutingKey, expected uint64) (uint64, error) {
	if expected != 0 {
		return 0, httpapi.ErrConflict
	}
	return 1, nil
}
func (localWire) ArchiveTrade(_ context.Context, _ httpapi.TradeManager, _ channel.RoutingKey, expected uint64) (uint64, error) {
	if expected != 1 {
		return 0, httpapi.ErrConflict
	}
	return 2, nil
}

func TestLocalOptInSpecMatchesMountedOperationConstants(t *testing.T) {
	doc := load(t, localSpec)
	verifyRefs(t, doc, doc)
	paths := at(t, doc, "paths")
	roles := map[string]string{
		httpapi.WorldBroadcastPath: "LocalPlayer", httpapi.TradeBroadcastPath: "LocalPlayer",
		httpapi.TradeCreatePath: "LocalTradeManager", httpapi.TradeArchivePath: "LocalTradeManager",
		httpapi.AllianceMembershipPath:  "LocalAllianceWriter",
		httpapi.GuildMembershipPath:     "LocalGuildWriter",
		httpapi.PartyMembershipPath:     "LocalPartyWriter",
		httpapi.RaidMembershipPath:      "LocalRaidWriter",
		httpapi.MapAssignmentPath:       "LocalMapWriter",
		httpapi.ProximityAssignmentPath: "LocalProximityWriter",
		httpapi.SystemAnnouncementPath:  "LocalSystemWriter",
	}
	if len(paths) != len(roles)+7 || paths[route] != nil || doc["security"] != nil {
		t.Fatal("local contract must not alter inherited v1 security or routes")
	}
	self := at(t, paths, httpapi.LocationSelfPath)
	get := at(t, self, "get")
	if len(self) != 2 || !reflect.DeepEqual(get["security"], []any{object{"LocalPlayer": []any{}}}) ||
		get["requestBody"] != nil || !strings.Contains(get["description"].(string), "Idempotency-Key") ||
		at(t, get, "responses", "200", "headers", "Cache-Control", "schema")["const"] != "private, no-store" {
		t.Fatal("unexpected own location method, authority, request, or cache contract")
	}
	bookmark := at(t, paths, httpapi.WorldBookmarkPath)
	if len(bookmark) != 3 {
		t.Fatal("bookmark must keep only exact local GET and PUT")
	}
	for _, method := range []string{"get", "put"} {
		op := at(t, bookmark, method)
		responses := at(t, op, "responses")
		if len(responses) != 6 || responses["400"] == nil || responses["401"] == nil || responses["403"] == nil || responses["404"] == nil || responses["503"] == nil ||
			!reflect.DeepEqual(op["security"], []any{object{"LocalPlayer": []any{}}, object{"LocalWorldHistoryViewer": []any{}}}) ||
			at(t, responses, "200", "headers", "Cache-Control", "schema")["const"] != "private, no-store" ||
			at(t, responses, "200", "content", "application/json", "schema")["$ref"] != "#/components/schemas/LocalWorldBookmarkResponse" ||
			(op["requestBody"] != nil) != (method == "put") {
			t.Fatalf("unexpected bookmark operation contract: %s", method)
		}
	}
	response := at(t, doc, "components", "schemas", "LocalWorldBookmarkResponse", "properties", "bookmark")
	variants, ok := response["oneOf"].([]any)
	if !ok || !reflect.DeepEqual(variants, []any{object{"type": "null"}, object{"$ref": "#/components/schemas/LocalWorldBookmark"}}) {
		t.Fatal("bookmark response must be nullable or exact metadata")
	}

	summary := at(t, paths, httpapi.WorldBookmarkSummaryPath)
	op := at(t, summary, "get")
	if len(summary) != 2 || op["requestBody"] != nil ||
		!reflect.DeepEqual(op["security"], []any{object{"LocalWorldHistoryViewer": []any{}}}) ||
		at(t, op, "responses", "200", "headers", "Cache-Control", "schema")["const"] != "private, no-store" {
		t.Fatal("local summary expanded beyond its dedicated reader role")
	}

	hide := at(t, paths, httpapi.WorldHistoryHidePath)
	put := at(t, hide, "put")
	if len(hide) != 2 ||
		!reflect.DeepEqual(put["security"], []any{object{"LocalPlayer": []any{}}}) ||
		at(t, put, "responses", "200", "headers", "Cache-Control", "schema")["const"] != "private, no-store" ||
		at(t, put, "responses")["409"] == nil ||
		at(t, put, "requestBody", "content", "application/json", "schema")["$ref"] != "#/components/schemas/LocalWorldHistoryHideCommand" {
		t.Fatal("local history hide role or transition contract changed")
	}
	for path, role := range roles {
		item := at(t, paths, path)
		post := at(t, item, "post")
		if len(item) != 2 || !reflect.DeepEqual(post["security"], []any{object{role: []any{}}}) ||
			!strings.Contains(post["description"].(string), "Idempotency-Key") {
			t.Fatalf("unexpected path roles or replay boundary for %s", path)
		}
		desc := at(t, doc, "components", "securitySchemes", role)
		if desc["type"] != "http" || desc["scheme"] != "bearer" {
			t.Fatalf("unexpected bearer scheme %s", role)
		}
	}
}

func TestLocalOptInActualHandlersMatchDeclaredResponses(t *testing.T) {
	doc := load(t, localSpec)
	tenant, _ := channel.ParseTenantID("tenant")
	e := localWire{tenant}
	wh, err := httpapi.NewWorldBroadcastHandler(e, e, time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	th, err := httpapi.NewTradeHandler(e, e, e, e, time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	writer, _ := e.AuthenticateAllianceWriter(t.Context(), "writer-fixture")
	id, _ := channel.ParseChannelID("same")
	key, _ := channel.NewRoutingKey(channel.KindAlliance, writer.Scope, id)
	def, _ := channel.NewChannelDefinition(key, 7, channel.ChannelActive)
	character, _ := alliance.ParseCharacterID("char")
	owner, err := alliance.New(alliance.Config{Definition: def, Group: writer.Group, WriterServerID: writer.ServerID, WriterEpoch: writer.Epoch,
		Account: "account", Character: character, AllowSubscribe: true, MaxChanges: 1, MaxMembers: 1, MaxReceipts: 4, Timeout: time.Second, Now: time.Now})
	if err != nil {
		t.Fatal(err)
	}
	ah, err := httpapi.NewAllianceMembershipHandler(e, owner, time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	gw, _ := e.AuthenticateGuildWriter(t.Context(), "guild-writer-fixture")
	guildKey, _ := channel.NewRoutingKey(channel.KindGuild, gw.Scope, id)
	guildDef, _ := channel.NewChannelDefinition(guildKey, 7, channel.ChannelActive)
	guildCharacter, _ := guild.ParseCharacterID("char")
	guildOwner, err := guild.New(guild.Config{Definition: guildDef, Group: gw.Group, WriterServerID: gw.ServerID, WriterEpoch: gw.Epoch,
		Account: "account", Character: guildCharacter, AllowSubscribe: true, MaxChanges: 1, MaxMembers: 1, MaxReceipts: 2, Timeout: time.Second, Now: time.Now})
	if err != nil {
		t.Fatal(err)
	}
	gh, err := httpapi.NewGuildMembershipHandler(e, guildOwner, time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	type testcase struct {
		path         string
		h            http.Handler
		token, body  string
		retrySeconds int
		key          bool
		code         int
		want         object
	}
	pub := object{"message_id": "local-example", "status": "published"}
	failure := func(reason, retry string) object { return object{"reason": reason, "retry": retry} }
	join := `{"commandId":"join","definitionRevision":7,"expectedMembershipRevision":0,"changes":[{"characterId":"char","present":true}]}`
	remove := `{"commandId":"remove","definitionRevision":7,"expectedMembershipRevision":1,"changes":[{"characterId":"char","present":false}]}`
	for _, tc := range []testcase{
		{httpapi.WorldBroadcastPath, wh, "player-fixture", `{"body":"hello"}`, 0, false, 200, pub},
		{httpapi.TradeBroadcastPath, th, "player-fixture", `{"body":"hello"}`, 0, false, 200, pub},
		{httpapi.WorldBroadcastPath, wh, "player-fixture", `{"body":"hello"}`, 0, true, 400, failure("invalid_request", "no_retry")},
		{httpapi.TradeBroadcastPath, th, "player-fixture", `{"body":"rate"}`, 2, false, 429, failure("resource_exhausted", "retry_with_hint")},
		{httpapi.WorldBroadcastPath, wh, "player-fixture", `{"body":"unknown"}`, 0, false, 503, failure("publication_unconfirmed", "no_retry")},
		{httpapi.TradeBroadcastPath, th, "player-fixture", `{"body":"unavailable"}`, 0, false, 503, failure("unavailable", "retry_with_backoff")},
		{httpapi.TradeCreatePath, th, "player-fixture", `{"expectedRevision":0}`, 0, false, 401, failure("unauthenticated", "no_retry")},
		{httpapi.TradeCreatePath, th, "manager-fixture", `{"expectedRevision":1}`, 0, false, 409, failure("conflict", "no_retry")},
		{httpapi.TradeCreatePath, th, "manager-fixture", `{"expectedRevision":0}`, 0, false, 201, object{"revision": float64(1), "state": "active"}},
		{httpapi.TradeArchivePath, th, "manager-fixture", `{"expectedRevision":1}`, 0, false, 200, object{"revision": float64(2), "state": "archived"}},
		{httpapi.AllianceMembershipPath, ah, "manager-fixture", join, 0, false, 401, failure("unauthenticated", "no_retry")},
		{httpapi.AllianceMembershipPath, ah, "writer-fixture", strings.Replace(join, `,"present":true`, "", 1), 0, false, 400, failure("invalid_request", "no_retry")},
		{httpapi.AllianceMembershipPath, ah, "writer-fixture", join, 0, false, 200, object{"membershipRevision": float64(1)}},
		{httpapi.AllianceMembershipPath, ah, "writer-fixture", remove, 0, false, 200, object{"membershipRevision": float64(2)}},
		{httpapi.AllianceMembershipPath, ah, "writer-fixture", join, 0, false, 200, object{"membershipRevision": float64(1)}},
		{httpapi.AllianceMembershipPath, ah, "writer-fixture", strings.Replace(join, "true", "false", 1), 0, false, 409, failure("conflict", "no_retry")},
		{httpapi.AllianceMembershipPath, ah, "guild-writer-fixture", join, 0, false, 401, failure("unauthenticated", "no_retry")},
		{httpapi.GuildMembershipPath, gh, "writer-fixture", join, 0, false, 401, failure("unauthenticated", "no_retry")},
		{httpapi.GuildMembershipPath, gh, "player-fixture", join, 0, false, 401, failure("unauthenticated", "no_retry")},
		{httpapi.GuildMembershipPath, gh, "guild-writer-fixture", join, 0, true, 400, failure("invalid_request", "no_retry")},
		{httpapi.GuildMembershipPath, gh, "guild-writer-fixture", strings.Replace(join, `,"present":true`, "", 1), 0, false, 400, failure("invalid_request", "no_retry")},
		{httpapi.GuildMembershipPath, gh, "guild-writer-fixture", join, 0, false, 200, object{"membershipRevision": float64(1)}},
		{httpapi.GuildMembershipPath, gh, "guild-writer-fixture", remove, 0, false, 200, object{"membershipRevision": float64(2)}},
		{httpapi.GuildMembershipPath, gh, "guild-writer-fixture", join, 0, false, 200, object{"membershipRevision": float64(1)}},
		{httpapi.GuildMembershipPath, gh, "guild-writer-fixture", strings.Replace(join, "true", "false", 1), 0, false, 409, failure("conflict", "no_retry")},
		{httpapi.GuildMembershipPath, gh, "guild-writer-fixture", strings.NewReplacer(`"join"`, `"new-after-cap"`, `"expectedMembershipRevision":0`, `"expectedMembershipRevision":2`).Replace(join), 0, false, 503, failure("unavailable", "retry_with_backoff")},
		{httpapi.GuildMembershipPath, gh, "guild-writer-fixture", join, 0, false, 200, object{"membershipRevision": float64(1)}},
	} {
		url := strings.NewReplacer("{tenantId}", "tenant", "{worldId}", "world", "{channelId}", "same").Replace(tc.path)
		req := httptest.NewRequest("POST", url, strings.NewReader(tc.body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+tc.token)
		if tc.key {
			req.Header.Set("Idempotency-Key", "unsupported")
		}
		w := httptest.NewRecorder()
		tc.h.ServeHTTP(w, req)
		var got object
		if w.Code != tc.code || json.Unmarshal(w.Body.Bytes(), &got) != nil || !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s = %d %s; want %d %+v", url, w.Code, w.Body, tc.code, tc.want)
		}
		if tc.retrySeconds != 0 && w.Header().Get("Retry-After") != strconv.Itoa(tc.retrySeconds) {
			t.Fatal("expected rounded up delay")
		}
		response := at(t, doc, "paths", tc.path, "post", "responses", strconv.Itoa(tc.code))
		response = resolveLocal(t, doc, response)
		schema := at(t, response, "content", "application/json", "schema")
		if !declaredLocalShape(t, doc, schema, got) {
			t.Fatalf("document excludes actual %s shape: %+v", url, got)
		}
	}
}

func resolveLocal(t *testing.T, doc, o object) object {
	t.Helper()
	if reference, ok := o["$ref"].(string); ok {
		return at(t, doc, strings.Split(strings.TrimPrefix(reference, "#/"), "/")...)
	}
	return o
}

func declaredLocalShape(t *testing.T, doc, schema, received object) bool {
	t.Helper()
	schema = resolveLocal(t, doc, schema)
	if variants, ok := schema["oneOf"].([]any); ok {
		for _, candidate := range variants {
			if declaredLocalShape(t, doc, candidate.(object), received) {
				return true
			}
		}
		return false
	}
	props := at(t, schema, "properties")
	if len(list(t, schema, "required")) != len(received) || len(props) != len(received) {
		return false
	}
	for key, value := range received {
		p, ok := props[key].(object)
		if !ok || (p["const"] != nil && p["const"] != value) {
			return false
		}
		switch p["type"] {
		case "string":
			if _, ok := value.(string); !ok {
				return false
			}
		case "integer":
			if _, ok := value.(float64); !ok {
				return false
			}
		}
	}
	return true
}
