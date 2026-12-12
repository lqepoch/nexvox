package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type incomingMemberChange struct {
	Character string `json:"characterId"`
	Present   *bool  `json:"present"`
}

type membershipCommand struct {
	id         message.ID
	definition uint64
	expected   uint64
	changes    []incomingMemberChange
}

type applyMembership func(context.Context, channel.RoutingKey, membershipCommand) (uint64, error)
type bindMembershipWriter func(context.Context, string) (channel.ChannelScope, applyMembership, error)

type membershipHandler struct {
	kind     channel.ChannelKind
	resource string
	bind     bindMembershipWriter
	timeout  time.Duration
	log      SendDiagnostics
}

func newMembershipHandler(kind channel.ChannelKind, resource string, bind bindMembershipWriter, timeout time.Duration, recorder SendDiagnostics) (http.Handler, error) {
	if bind == nil || timeout <= 0 {
		return nil, ErrUnavailable
	}
	return &membershipHandler{kind, resource, bind, timeout, recorder}, nil
}

func membershipError(err, unavailable, denied, invalid, conflict error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, unavailable):
		return ErrUnavailable
	case errors.Is(err, denied):
		return ErrNotFound
	case errors.Is(err, invalid):
		return ErrInvalidRequest
	case errors.Is(err, conflict):
		return ErrConflict
	default:
		return err
	}
}

func (h *membershipHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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
	scope, apply, err := h.bind(ctx, token)
	switch {
	case ctx.Err() != nil:
		fail(ErrUnavailable)
		return
	case errors.Is(err, ErrUnauthenticated):
		fail(ErrUnauthenticated)
		return
	case err != nil || apply == nil:
		fail(ErrUnavailable)
		return
	}
	key, err := membershipRoute(r, h.kind, h.resource)
	if err != nil {
		fail(err)
		return
	}
	if scope != key.Scope() {
		fail(ErrNotFound)
		return
	}
	var request struct {
		CommandID  string                 `json:"commandId"`
		Definition *uint64                `json:"definitionRevision"`
		Expected   *uint64                `json:"expectedMembershipRevision"`
		Changes    []incomingMemberChange `json:"changes"`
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
	for _, change := range request.Changes {
		if change.Present == nil {
			fail(ErrInvalidRequest)
			return
		}
	}
	if ctx.Err() != nil {
		fail(ErrUnavailable)
		return
	}
	revision, err := apply(ctx, key, membershipCommand{id, *request.Definition, *request.Expected, request.Changes})
	switch {
	case ctx.Err() != nil:
		fail(ErrUnavailable)
	case err != nil || revision == 0:
		fail(err)
	default:
		writeJSON(w, http.StatusOK, struct {
			Revision uint64 `json:"membershipRevision"`
		}{revision})
		recordSendResponse(h.log, http.StatusOK)
	}
}

func membershipRoute(r *http.Request, kind channel.ChannelKind, resource string) (channel.RoutingKey, error) {
	path := r.URL.Path
	if len(path) > len("/v1/tenants//worlds///membership")+len(resource)+3*channel.MaxIDBytes || path != r.URL.EscapedPath() {
		return channel.RoutingKey{}, ErrNotFound
	}
	p := strings.SplitN(path, "/", 10)
	if len(p) != 9 || p[0] != "" || p[1] != "v1" || p[2] != "tenants" || p[4] != "worlds" || p[6] != resource || p[8] != "membership" {
		return channel.RoutingKey{}, ErrNotFound
	}
	tenant, te := channel.ParseTenantID(p[3])
	world, we := channel.ParseWorldID(p[5])
	id, ie := channel.ParseChannelID(p[7])
	scope, sok := channel.NewWorldScope(tenant, world)
	key, kok := channel.NewRoutingKey(kind, scope, id)
	if te != nil || we != nil || ie != nil || !sok || !kok || r.URL.RawQuery != "" || r.URL.ForceQuery {
		return channel.RoutingKey{}, ErrInvalidRequest
	}
	return key, nil
}
