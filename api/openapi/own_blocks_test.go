package openapi_test

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/service/moderation"
)

type scopedBlocks struct {
	actor httpapi.OwnBlocksActor
	edges []httpapi.OwnBlock
}

func (s *scopedBlocks) AuthenticateOwnBlocks(_ context.Context, token string) (httpapi.OwnBlocksActor, error) {
	if token != "owner-fixture" {
		return httpapi.OwnBlocksActor{}, httpapi.ErrUnauthenticated
	}
	return s.actor, nil
}
func (s *scopedBlocks) ListOwnBlocks(_ context.Context, actor httpapi.OwnBlocksActor) ([]httpapi.OwnBlock, error) {
	if actor != s.actor {
		return nil, moderation.ErrAuditDenied
	}
	return s.edges, nil
}
func (s *scopedBlocks) ApplyOwnBlock(_ context.Context, actor httpapi.OwnBlocksActor, peer moderation.Principal, cmd moderation.AuditedCommand) (uint64, error) {
	if actor != s.actor || peer.Tenant != actor.Principal.Tenant {
		return 0, moderation.ErrAuditDenied
	}
	switch peer.Subject.String() {
	case "unknown", "revoked", "foreign":
		return 0, moderation.ErrAuditDenied
	case "unavailable":
		return 0, moderation.ErrUnavailable
	}
	if cmd.Mutation.ExpectedRevision != 1 {
		return 0, moderation.ErrConflict
	}
	if cmd.CommandID != "fixture-command" || cmd.Mutation.Change != moderation.Unblock {
		return 0, moderation.ErrInvalid
	}
	return 2, nil
}

func TestLocalOwnBlocksSpecMatchesActualHTTPHandler(t *testing.T) {
	doc := load(t, localSpec)
	item := at(t, doc, "paths", httpapi.OwnBlocksPath)
	if len(item) != 3 {
		t.Fatal("unexpected own block operations")
	}
	for _, method := range []string{"get", "post"} {
		op := at(t, item, method)
		if !reflect.DeepEqual(op["security"], []any{object{"LocalOwnBlocksOwner": []any{}}}) {
			t.Fatalf("invalid role for %s", method)
		}
	}
	if at(t, item, "get")["requestBody"] != nil || at(t, item, "get")["parameters"] != nil {
		t.Fatal("GET must not accept content or command key")
	}
	post := at(t, item, "post")
	header := resolveLocal(t, doc, list(t, post, "parameters")[0].(object))
	if header["in"] != "header" || header["name"] != "Idempotency-Key" || header["required"] != true {
		t.Fatal("POST requires one Idempotency-Key")
	}
	body := resolveLocal(t, doc, at(t, post, "requestBody", "content", "application/json", "schema"))
	wantBody := []any{"peerId", "blocked", "expectedRevision"}
	if !reflect.DeepEqual(list(t, body, "required"), wantBody) || body["additionalProperties"] != false {
		t.Fatal("own block request is not closed")
	}
	edge := at(t, doc, "components", "schemas", "OwnBlock")
	if !reflect.DeepEqual(list(t, edge, "required"), []any{"peerId", "revision"}) || edge["additionalProperties"] != false {
		t.Fatal("outgoing projection discloses additional state")
	}

	tenant, _ := channel.ParseTenantID("tenant")
	subject, _ := moderation.ParseSubjectID("owner")
	auth := &scopedBlocks{actor: httpapi.OwnBlocksActor{Principal: moderation.Principal{Tenant: tenant, Subject: subject}, Generation: 2, ExpiresAt: time.Now().Add(time.Minute)}}
	h, err := httpapi.NewOwnBlocksHandler(auth, auth, time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	bodyFor := func(peer string, rev uint64) string {
		return `{"peerId":"` + peer + `","blocked":false,"expectedRevision":` + strconv.FormatUint(rev, 10) + "}"
	}
	errBody := func(reason, retry string) object { return object{"reason": reason, "retry": retry} }
	for _, tc := range []struct {
		method, tenant, token, body string
		keys                        []string
		code                        int
		want                        object
		seed                        bool
	}{
		{"GET", "tenant", "owner-fixture", "", nil, 200, object{"blocks": []any{}}, false},
		{"GET", "tenant", "owner-fixture", "", nil, 200, object{"blocks": []any{object{"peerId": "peer-a", "revision": float64(1)}}}, true},
		{"GET", "tenant", "owner-fixture", "{}", nil, 400, errBody("invalid_request", "no_retry"), false},
		{"GET", "tenant", "owner-fixture", "", []string{"fixture-command"}, 400, errBody("invalid_request", "no_retry"), false},
		{"GET", "tenant", "manager-fixture", "", nil, 401, errBody("unauthenticated", "no_retry"), false},
		{"GET", "other", "owner-fixture", "", nil, 404, errBody("not_found", "no_retry"), false},
		{"POST", "tenant", "owner-fixture", bodyFor("peer-a", 1), nil, 400, errBody("invalid_request", "no_retry"), false},
		{"POST", "tenant", "owner-fixture", bodyFor("peer-a", 1), []string{"fixture-command", "another"}, 400, errBody("invalid_request", "no_retry"), false},
		{"POST", "tenant", "owner-fixture", `{"peerId":"peer-a","expectedRevision":1}`, []string{"fixture-command"}, 400, errBody("invalid_request", "no_retry"), false},
		{"POST", "tenant", "owner-fixture", bodyFor("peer-a", 1), []string{"fixture-command"}, 200, object{"revision": float64(2)}, false},
		{"POST", "tenant", "owner-fixture", bodyFor("peer-a", 0), []string{"fixture-command"}, 409, errBody("conflict", "no_retry"), false},
		{"POST", "tenant", "owner-fixture", bodyFor("unknown", 1), []string{"fixture-command"}, 404, errBody("not_found", "no_retry"), false},
		{"POST", "tenant", "owner-fixture", bodyFor("revoked", 1), []string{"fixture-command"}, 404, errBody("not_found", "no_retry"), false},
		{"POST", "tenant", "owner-fixture", bodyFor("foreign", 1), []string{"fixture-command"}, 404, errBody("not_found", "no_retry"), false},
		{"POST", "tenant", "owner-fixture", bodyFor("unavailable", 1), []string{"fixture-command"}, 503, errBody("unavailable", "retry_with_backoff"), false},
	} {
		auth.edges = nil
		if tc.seed {
			auth.edges = []httpapi.OwnBlock{{PeerID: "peer-a", Revision: 1}}
		}
		r := httptest.NewRequest(tc.method, strings.Replace(httpapi.OwnBlocksPath, "{tenantId}", tc.tenant, 1), strings.NewReader(tc.body))
		r.Header.Set("Authorization", "Bearer "+tc.token)
		r.Header.Set("Content-Type", "application/json")
		for _, key := range tc.keys {
			r.Header.Add("Idempotency-Key", key)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		var got object
		if w.Code != tc.code || json.Unmarshal(w.Body.Bytes(), &got) != nil || !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s = %d %s; want %d %+v", tc.method, w.Code, w.Body, tc.code, tc.want)
		}
		res := resolveLocal(t, doc, at(t, item, strings.ToLower(tc.method), "responses", strconv.Itoa(tc.code)))
		if !declaredLocalShape(t, doc, at(t, res, "content", "application/json", "schema"), got) {
			t.Fatalf("document excludes actual shape: %+v", got)
		}
	}
}
