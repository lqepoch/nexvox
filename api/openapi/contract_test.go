package openapi_test

import (
	"encoding/json"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

type object = map[string]any

const route = "/v1/tenants/{tenantId}/worlds/{worldId}/channels/{channelId}/messages"

func load(t *testing.T, path string) object {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var root object
	if err := json.Unmarshal(data, &root); err != nil {
		t.Fatal(err)
	}
	return root
}

func at(t *testing.T, o object, path ...string) object {
	t.Helper()
	for i, k := range path {
		child, ok := o[k].(object)
		if !ok {
			t.Fatalf("missing object at %s", strings.Join(path[:i+1], "/"))
		}
		o = child
	}
	return o
}

func list(t *testing.T, o object, key string) []any {
	t.Helper()
	items, ok := o[key].([]any)
	if !ok {
		t.Fatalf("%s is not a list", key)
	}
	return items
}

func verifyRefs(t *testing.T, doc object, cur any) {
	t.Helper()
	switch value := cur.(type) {
	case object:
		if ref, ok := value["$ref"].(string); ok {
			if !strings.HasPrefix(ref, "#/components/") {
				t.Fatalf("unexpected external reference: %s", ref)
			}
			at(t, doc, strings.Split(strings.TrimPrefix(ref, "#/"), "/")...)
		}
		for _, v := range value {
			verifyRefs(t, doc, v)
		}
	case []any:
		for _, item := range value {
			verifyRefs(t, doc, item)
		}
	}
}

func TestOperationBoundary(t *testing.T) {
	doc := load(t, "nexvox-v1.json")
	verifyRefs(t, doc, doc)
	paths := at(t, doc, "paths")
	p := at(t, paths, route)
	if len(paths) != 21 || len(p) != 3 {
		t.Fatal("unexpected path or operation")
	}
	if !reflect.DeepEqual(doc["security"], []any{object{"BearerAuth": []any{}}}) ||
		at(t, doc, "components", "securitySchemes", "BearerAuth")["scheme"] != "bearer" {
		t.Fatal("Bearer authentication contract changed")
	}

	// Every untrusted selector must remain typed and mandatory, independent of authentication.
	// 每个不可信路由参数必须保留类型并设为必填，且不得代替身份验证。
	params := list(t, p, "parameters")
	for i, name := range []string{"TenantId", "WorldId", "ChannelId"} {
		if len(params) != 3 || !reflect.DeepEqual(params[i], object{"$ref": "#/components/parameters/" + name}) {
			t.Fatalf("route does not reference %s", name)
		}
		parameter := at(t, doc, "components", "parameters", name)
		if parameter["required"] != true || parameter["in"] != "path" ||
			at(t, parameter, "schema")["$ref"] != "#/components/schemas/"+name {
			t.Fatalf("%s is not a typed required route parameter", name)
		}
	}

	schemas := at(t, doc, "components", "schemas")
	sendRequest := at(t, schemas, "SendMessageRequest")
	if sendRequest["additionalProperties"] != false || len(at(t, sendRequest, "properties")) != 2 ||
		at(t, sendRequest, "properties", "body")["type"] != "string" ||
		at(t, sendRequest, "properties", "replyTo")["$ref"] != "#/components/schemas/MessageId" ||
		!reflect.DeepEqual(list(t, sendRequest, "required"), []any{"body"}) {
		t.Fatal("send body must not accept caller-supplied actor identity")
	}
	post := at(t, p, "post")
	get := at(t, p, "get")
	if post["operationId"] != "SendMessage" || get["operationId"] != "ListMessages" || post["security"] != nil || get["security"] != nil {
		t.Fatal("operation identity or Bearer inheritance changed")
	}
	if !reflect.DeepEqual(list(t, post, "parameters"), []any{object{"$ref": "#/components/parameters/IdempotencyKey"}}) {
		t.Fatal("send must require an idempotency key")
	}
	key := at(t, doc, "components", "parameters", "IdempotencyKey")
	if key["name"] != "Idempotency-Key" || key["in"] != "header" || key["required"] != true ||
		at(t, key, "schema")["$ref"] != "#/components/schemas/OpaqueId" {
		t.Fatal("idempotency key transport contract changed")
	}
	if !reflect.DeepEqual(list(t, get, "parameters"), []any{
		object{"$ref": "#/components/parameters/PageSize"}, object{"$ref": "#/components/parameters/PageToken"},
	}) {
		t.Fatal("history pagination contract changed")
	}
	if at(t, doc, "components", "parameters", "PageSize", "schema")["maximum"] != float64(4294967295) {
		t.Fatal("page size must retain the protobuf uint32 bound")
	}
}

func TestWorldReplyContextIsAnExactSelector(t *testing.T) {
	doc := load(t, "nexvox-v1.json")
	action := at(t, doc, "paths", "/v1/chat/world/replies/context", "post")
	in := at(t, action, "requestBody", "content", "application/json", "schema")
	out := at(t, action, "responses", "200", "content", "application/json", "schema")
	if in["additionalProperties"] != false || out["additionalProperties"] != false ||
		len(at(t, in, "properties")) != 1 || len(at(t, out, "properties")) != 3 ||
		!reflect.DeepEqual(list(t, in, "required"), []any{"replyId"}) ||
		!reflect.DeepEqual(list(t, out, "required"), []any{"messageId", "body", "acceptedAt"}) {
		t.Fatal("reply context may not become an arbitrary history lookup or disclose private metadata")
	}
}

func TestPublicStatuses(t *testing.T) {
	doc := load(t, "nexvox-v1.json")
	fixtures := load(t, "testdata/message_contract.json")
	if !reflect.DeepEqual(fixtures["absent"], fixtures["concealed"]) {
		t.Fatal("absence and concealment fixtures must have the same public result")
	}
	p := at(t, doc, "paths", route)
	listResponses := at(t, p, "get", "responses")
	sendResponses := at(t, p, "post", "responses")
	if len(listResponses) != 8 || len(sendResponses) != 9 {
		t.Fatal("unexpected public status surface")
	}
	for _, entry := range []struct {
		code, component, reason, retry string
		inList                         bool
	}{
		{"400", "Invalid", "invalid_request", "no_retry", true},
		{"401", "Unauthenticated", "unauthenticated", "no_retry", true},
		{"403", "Denied", "permission_denied", "no_retry", true},
		{"404", "NotFound", "not_found", "no_retry", true},
		{"409", "Conflict", "conflict", "no_retry", false},
		{"429", "Exhausted", "resource_exhausted", "retry_with_hint", true},
		{"500", "Internal", "internal", "no_retry", true},
		{"503", "Unavailable", "unavailable", "retry_with_backoff", true},
	} {
		wantRef := "#/components/responses/" + entry.component
		if at(t, sendResponses, entry.code)["$ref"] != wantRef ||
			(entry.inList && at(t, listResponses, entry.code)["$ref"] != wantRef) {
			t.Errorf("unexpected public contract for %s", entry.code)
		}
		if !entry.inList && listResponses[entry.code] != nil {
			t.Errorf("GET incorrectly exposes send-only %s", entry.code)
		}
		r := at(t, doc, "components", "responses", entry.component)
		if at(t, r, "headers", "Cache-Control")["$ref"] != "#/components/headers/PrivateNoStore" {
			t.Errorf("status %s may be cached", entry.code)
		}
		example := at(t, r, "content", "application/json", "example")
		if !reflect.DeepEqual(example, object{"reason": entry.reason, "retry": entry.retry}) {
			t.Errorf("status %s reason or retry changed", entry.code)
		}
		if entry.code == "404" && !reflect.DeepEqual(example, fixtures["concealed"]) {
			t.Error("concealment fixture diverges from the canonical 404")
		}
	}
	at(t, doc, "components", "responses", "Unauthenticated", "headers", "WWW-Authenticate")
	at(t, doc, "components", "responses", "Exhausted", "headers", "Retry-After")
	at(t, sendResponses, "202")
	at(t, listResponses, "200")
}

func TestLifecycleFixtures(t *testing.T) {
	doc := load(t, "nexvox-v1.json")
	fixtures := load(t, "testdata/message_contract.json")
	schemas := at(t, doc, "components", "schemas")
	want := []any{"DELIVERY_MILESTONE_ACCEPTED", "DELIVERY_MILESTONE_PERSISTED", "DELIVERY_MILESTONE_PUBLISHED", "DELIVERY_MILESTONE_DELIVERED", "DELIVERY_MILESTONE_READ"}
	if got := list(t, at(t, schemas, "DeliveryMilestone"), "enum"); !slices.Equal(got, want) {
		t.Fatal("public delivery values no longer match the v1 protobuf")
	}
	m := at(t, schemas, "SendMessageResponse", "properties", "milestones")
	if m["uniqueItems"] != true || at(t, m, "contains")["const"] != want[0] ||
		!reflect.DeepEqual(list(t, at(t, fixtures, "accepted"), "milestones"), want[:1]) {
		t.Fatal("acceptance must not synthesize later evidence")
	}
	text := at(t, fixtures, "send")["body"]
	id := at(t, fixtures, "accepted")["messageId"]
	history := list(t, at(t, fixtures, "history"), "messages")
	if len(history) != 1 {
		t.Fatal("expected one synthetic history item")
	}
	record, ok := history[0].(object)
	if !ok || record["messageId"] != id || record["body"] != text || record["milestones"] != nil {
		t.Fatal("history does not preserve the synthetic message or leaked a receipt")
	}
	if at(t, schemas, "Message", "properties", "acceptedAt")["format"] != "date-time" {
		t.Fatal("history acceptance time lost its date-time format")
	}
	if _, err := time.Parse(time.RFC3339, record["acceptedAt"].(string)); err != nil {
		t.Fatalf("invalid synthetic acceptance timestamp: %v", err)
	}
	idPattern := regexp.MustCompile(at(t, schemas, "OpaqueId", "not")["pattern"].(string))
	if idPattern.MatchString(id.(string)) || !idPattern.MatchString("invalid\n") {
		t.Fatal("ID schema accepts an invalid route character")
	}
}

func TestProtectedSelfConnectionOperationBoundaries(t *testing.T) {
	doc := load(t, "nexvox-v1.json")
	verifyRefs(t, doc, doc)
	listing := at(t, doc, "paths", "/v1/chat/me/connections", "get")
	if listing["operationId"] != "ListSelfConnections" || listing["requestBody"] != nil || listing["security"] != nil {
		t.Fatal("self listing accepts an unexpected authority or body")
	}
	params := list(t, listing, "parameters")
	if len(params) != 2 || params[0].(object)["name"] != "pageSize" || params[1].(object)["name"] != "after" {
		t.Fatal("unexpected scope selectors in the inventory")
	}
	disconnect := at(t, doc, "paths", "/v1/chat/me/connections/{reference}/disconnect", "post")
	if disconnect["operationId"] != "DisconnectSelfConnection" || disconnect["requestBody"] != nil || disconnect["security"] != nil {
		t.Fatal("incorrect disconnect authority or body")
	}
	target := list(t, disconnect, "parameters")
	if len(target) != 1 || target[0].(object)["name"] != "reference" || target[0].(object)["required"] != true {
		t.Fatal("disconnect lacks an exact opaque target selector")
	}
	results := at(t, disconnect, "responses")
	if results["200"] != nil || results["202"] == nil || results["503"] == nil {
		t.Fatal("disconnect must expose acceptance, not physical closure")
	}
	page := at(t, doc, "components", "schemas", "SelfConnectionPage")
	if page["additionalProperties"] != false || len(at(t, page, "properties")) != 4 ||
		at(t, page, "properties", "scope")["const"] != "observed-chat-nodes" {
		t.Fatal("inventory exposes optional data outside the approved contract")
	}
}

func TestPrivateInboxContractKeepsScopesAndOpaqueReferencesSeparate(t *testing.T) {
	doc := load(t, "nexvox-v1.json")
	for _, path := range []string{"/session/exchange", "/send", "/conversations", "/history", "/read"} {
		post := at(t, doc, "paths", "/v1/chat/private"+path, "post")
		credential := "PrivateSession"
		if path == "/session/exchange" {
			credential = "CognitoAccessToken"
		}
		if !reflect.DeepEqual(post["security"], []any{object{credential: []any{}}}) {
			t.Fatalf("expected only %s on %s", credential, path)
		}
		req := at(t, post, "requestBody", "content", "application/json", "schema")
		if req["additionalProperties"] != false {
			t.Fatalf("unbounded private request at %s", path)
		}
		props := at(t, req, "properties")
		for _, field := range []string{"account", "tenantId", "viewer", "sender", "recipient"} {
			if props[field] != nil {
				t.Fatalf("caller-supplied identity %s at %s", field, path)
			}
		}
		at(t, post, "responses", "404")
	}
	if at(t, doc, "components", "schemas", "PrivateOrdinal")["type"] != "string" {
		t.Fatal("a private ordinal must not be truncated by JSON number consumers")
	}
}

func TestTimedEventsKeepMachineAndPlayerContractsSeparate(t *testing.T) {
	doc := load(t, "nexvox-v1.json")
	for _, item := range []struct{ path, method, credential string }{
		{"/v1/control/chat/events", "post", "CognitoWorkloadToken"},
		{"/v1/control/chat/events/{eventId}", "get", "CognitoWorkloadToken"},
		{"/v1/control/chat/events/{eventId}/archive", "post", "CognitoWorkloadToken"},
		{"/v1/control/chat/events/{eventId}/members/{accountId}", "post", "CognitoWorkloadToken"},
		{"/v1/chat/events", "get", "ProtectedPlayerSession"},
		{"/v1/chat/events/{eventId}", "get", "ProtectedPlayerSession"},
		{"/v1/chat/events/{eventId}/messages", "post", "ProtectedPlayerSession"},
	} {
		op := at(t, doc, "paths", item.path, item.method)
		if !reflect.DeepEqual(op["security"], []any{object{item.credential: []any{}}}) {
			t.Fatalf("expected only %s on %s", item.credential, item.path)
		}
		at(t, op, "responses", "404")
	}
	failure := at(t, doc, "components", "schemas", "TimedEventUnconfirmedPublication", "properties")
	if at(t, failure, "retry")["const"] != "no_retry" {
		t.Fatal("unconfirmed event publication must not advertise replay")
	}
}

func TestEventRosterStatusExposesOnlyBoundedPlayerObservations(t *testing.T) {
	doc := load(t, "nexvox-v1.json")
	op := at(t, doc, "paths", "/v1/chat/events/{eventId}/member-statuses", "post")
	if !reflect.DeepEqual(op["security"], []any{object{"ProtectedPlayerSession": []any{}}}) {
		t.Fatal("roster status must accept only a protected player session")
	}
	query := at(t, doc, "components", "schemas", "EventRosterStatusQuery", "properties", "accounts")
	if query["maxItems"] != float64(8) || query["uniqueItems"] != true {
		t.Fatal("roster selector must be unique and bounded")
	}
	status := at(t, doc, "components", "schemas", "EventRosterMemberStatus", "properties")
	if !reflect.DeepEqual(at(t, status, "connection")["enum"], []any{"connected", "not_observed", "unknown"}) ||
		!reflect.DeepEqual(at(t, status, "activity")["enum"], []any{"recent", "not_observed", "unknown"}) {
		t.Fatal("observation states must not interpret missing coverage as offline")
	}
}

func TestWorldReportSeparatesConsentEvidenceAndOperatorDecision(t *testing.T) {
	doc := load(t, "nexvox-v1.json")
	p := at(t, doc, "paths")
	req := func(path string) object {
		return at(t, p, path, "post", "requestBody", "content", "application/json", "schema")
	}
	submit := req("/v1/chat/world/reports")
	if at(t, submit, "properties", "consent")["const"] != true ||
		!reflect.DeepEqual(list(t, submit, "required"), []any{"messageId", "reason", "consent"}) ||
		submit["additionalProperties"] != false {
		t.Fatal("report must require consent and a finite exact target")
	}
	evidence := req("/v1/control/world/reports/evidence")
	if !reflect.DeepEqual(list(t, evidence, "required"), []any{"caseId"}) || len(at(t, evidence, "properties")) != 1 {
		t.Fatal("evidence must be anchored by a case, not a caller-selected original")
	}
	caseFields := at(t, doc, "components", "schemas", "WorldReportCase", "properties")
	if len(caseFields) != 7 || caseFields["body"] != nil || caseFields["operator"] != nil || caseFields["target"] != nil {
		t.Fatal("case metadata must not carry an evidence body, author or subject")
	}
}
