package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/lqepoch/nexvox/internal/app/alliance"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// AllianceMembershipPath is the service-only route for direct group membership.
// AllianceMembershipPath 是仅游戏服务可使用的直接联盟成员路由。
const AllianceMembershipPath = "/v1/tenants/{tenantId}/worlds/{worldId}/alliance-channels/{channelId}/membership"

// AllianceWriterAuthenticator resolves a verified game server and its assignment.
// AllianceWriterAuthenticator 解析经过验证的游戏服务器及其分配。
type AllianceWriterAuthenticator interface {
	AuthenticateAllianceWriter(context.Context, string) (alliance.Writer, error)
}

// AllianceMembershipApplier atomically applies membership as the verified writer.
// AllianceMembershipApplier 以核验过的写入方身份原子更新成员关系。
type AllianceMembershipApplier interface {
	Apply(context.Context, alliance.Writer, alliance.Delta) (uint64, error)
}

type allianceMembershipHandler struct {
	auth    AllianceWriterAuthenticator
	apply   AllianceMembershipApplier
	timeout time.Duration
	log     SendDiagnostics
}

// NewAllianceMembershipHandler binds one writer authority to one membership owner.
// NewAllianceMembershipHandler 将一个写入方权威服务绑定到一个成员状态所有者。
func NewAllianceMembershipHandler(auth AllianceWriterAuthenticator, apply AllianceMembershipApplier, timeout time.Duration, recorder SendDiagnostics) (http.Handler, error) {
	if auth == nil || apply == nil || timeout <= 0 {
		return nil, ErrUnavailable
	}
	return &allianceMembershipHandler{auth, apply, timeout, recorder}, nil
}

func (h *allianceMembershipHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	fail := func(err error) { recordSendResponse(h.log, writeFailure(w, err)) }
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
		recordSendResponse(h.log, http.StatusMethodNotAllowed)
		return
	}
	token, ok := bearer(r.Header.Values("Authorization"))
	if !ok {
		fail(ErrUnauthenticated)
		return
	}
	ctx, stop := context.WithTimeout(r.Context(), h.timeout)
	defer stop()
	writer, err := h.auth.AuthenticateAllianceWriter(ctx, token)
	switch {
	case ctx.Err() != nil:
		fail(ErrUnavailable)
		return
	case errors.Is(err, ErrUnauthenticated):
		fail(ErrUnauthenticated)
		return
	case err != nil:
		fail(ErrUnavailable)
		return
	}
	key, err := allianceRoute(r)
	if err != nil {
		fail(err)
		return
	}
	if writer.Scope != key.Scope() {
		fail(ErrNotFound)
		return
	}
	var request struct {
		CommandID  string  `json:"commandId"`
		Definition *uint64 `json:"definitionRevision"`
		Expected   *uint64 `json:"expectedMembershipRevision"`
		Changes    []struct {
			Character string `json:"characterId"`
			Present   *bool  `json:"present"`
		} `json:"changes"`
	}
	if len(r.Header.Values("Idempotency-Key")) != 0 || readJSONBody(w, r, 8192, &request) != nil ||
		request.Definition == nil || request.Expected == nil || len(request.Changes) == 0 || len(request.Changes) > 32 {
		fail(ErrInvalidRequest)
		return
	}
	id, err := message.ParseID(request.CommandID)
	if err != nil {
		fail(ErrInvalidRequest)
		return
	}
	delta := alliance.Delta{Route: key, Group: writer.Group, CommandID: id, DefinitionRevision: *request.Definition, ExpectedMembershipRevision: *request.Expected,
		Changes: make([]alliance.Change, 0, len(request.Changes))}
	for _, change := range request.Changes {
		character, err := alliance.ParseCharacterID(change.Character)
		if err != nil || change.Present == nil {
			fail(ErrInvalidRequest)
			return
		}
		delta.Changes = append(delta.Changes, alliance.Change{Character: character, Present: *change.Present})
	}
	if ctx.Err() != nil {
		fail(ErrUnavailable)
		return
	}
	revision, err := h.apply.Apply(ctx, writer, delta)
	switch {
	case ctx.Err() != nil, errors.Is(err, alliance.ErrUnavailable):
		fail(ErrUnavailable)
	case errors.Is(err, alliance.ErrDenied):
		fail(ErrNotFound)
	case errors.Is(err, alliance.ErrInvalid):
		fail(ErrInvalidRequest)
	case errors.Is(err, alliance.ErrConflict):
		fail(ErrConflict)
	case err != nil || revision == 0:
		fail(nil)
	default:
		writeJSON(w, http.StatusOK, struct {
			Revision uint64 `json:"membershipRevision"`
		}{revision})
		recordSendResponse(h.log, http.StatusOK)
	}
}

func allianceRoute(r *http.Request) (channel.RoutingKey, error) {
	path := r.URL.Path
	if len(path) > len("/v1/tenants//worlds//alliance-channels//membership")+3*channel.MaxIDBytes || path != r.URL.EscapedPath() {
		return channel.RoutingKey{}, ErrNotFound
	}
	p := strings.SplitN(path, "/", 10)
	if len(p) != 9 || p[0] != "" || p[1] != "v1" || p[2] != "tenants" || p[4] != "worlds" || p[6] != "alliance-channels" || p[8] != "membership" {
		return channel.RoutingKey{}, ErrNotFound
	}
	tenant, te := channel.ParseTenantID(p[3])
	world, we := channel.ParseWorldID(p[5])
	id, ie := channel.ParseChannelID(p[7])
	scope, sok := channel.NewWorldScope(tenant, world)
	key, kok := channel.NewRoutingKey(channel.KindAlliance, scope, id)
	if te != nil || we != nil || ie != nil || !sok || !kok || r.URL.RawQuery != "" || r.URL.ForceQuery {
		return channel.RoutingKey{}, ErrInvalidRequest
	}
	return key, nil
}
