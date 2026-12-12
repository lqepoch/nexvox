package httpapi

import (
	"bytes"
	"context"
	stdjson "encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/lqepoch/nexvox/internal/app/locationassignment"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// MapAssignmentPath and ProximityAssignmentPath have independent game-writer authority.
// MapAssignmentPath 与 ProximityAssignmentPath 有各自独立的游戏写入授权。
const (
	MapAssignmentPath       = "/v1/tenants/{tenantId}/worlds/{worldId}/map-assignment"
	ProximityAssignmentPath = "/v1/tenants/{tenantId}/worlds/{worldId}/proximity-assignment"
)

// NewLocationAssignmentHandler binds one fixed assignment kind before parsing commands.
// NewLocationAssignmentHandler 在解析指令前绑定一个固定的位置分配类型。
func NewLocationAssignmentHandler(kind channel.ChannelKind, auth func(context.Context, string) (locationassignment.Writer, error), owner *locationassignment.Service, timeout time.Duration, log SendDiagnostics) (http.Handler, error) {
	var action string
	switch kind {
	case channel.KindMap:
		action = "map-assignment"
	case channel.KindProximity:
		action = "proximity-assignment"
	default:
		return nil, ErrInvalidRequest
	}
	if auth == nil || owner == nil || timeout <= 0 {
		return nil, ErrUnavailable
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		fail := func(err error) { recordSendResponse(log, writeFailure(w, err)) }
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
			recordSendResponse(log, http.StatusMethodNotAllowed)
			return
		}
		token, ok := bearer(r.Header.Values("Authorization"))
		if !ok {
			fail(ErrUnauthenticated)
			return
		}
		ctx, stop := context.WithTimeout(r.Context(), timeout)
		defer stop()
		writer, err := auth(ctx, token)
		if !locationDeadline(ctx) {
			fail(ErrUnavailable)
			return
		}
		if err != nil {
			if errors.Is(err, ErrUnauthenticated) {
				fail(ErrUnauthenticated)
			} else {
				fail(ErrUnavailable)
			}
			return
		}
		scope, err := locationAssignmentScope(r, action)
		if err != nil {
			fail(err)
			return
		}
		if writer.Scope != scope || writer.Kind != kind {
			fail(ErrNotFound)
			return
		}
		delta, err := locationAssignmentDelta(w, r, scope, kind)
		if err != nil {
			fail(err)
			return
		}
		rev, err := owner.Apply(ctx, writer, delta)
		if !locationDeadline(ctx) {
			fail(ErrUnavailable)
			return
		}
		if err != nil {
			fail(membershipError(err, locationassignment.ErrUnavailable, locationassignment.ErrDenied, locationassignment.ErrInvalid, locationassignment.ErrConflict))
			return
		}
		if rev == 0 {
			fail(ErrUnavailable)
			return
		}
		writeJSON(w, http.StatusOK, struct {
			Revision uint64 `json:"revision"`
		}{rev})
		recordSendResponse(log, http.StatusOK)
	}), nil
}

func locationAssignmentScope(r *http.Request, action string) (channel.ChannelScope, error) {
	path := r.URL.Path
	if len(path) > len("/v1/tenants//worlds//")+len(action)+2*channel.MaxIDBytes || path != r.URL.EscapedPath() {
		return channel.ChannelScope{}, ErrNotFound
	}
	p := strings.SplitN(path, "/", 8)
	if len(p) != 7 || p[0] != "" || p[1] != "v1" || p[2] != "tenants" ||
		p[4] != "worlds" || p[6] != action {
		return channel.ChannelScope{}, ErrNotFound
	}
	tenant, terr := channel.ParseTenantID(p[3])
	world, werr := channel.ParseWorldID(p[5])
	scope, ok := channel.NewWorldScope(tenant, world)
	if terr != nil || werr != nil || !ok || r.URL.RawQuery != "" || r.URL.ForceQuery {
		return channel.ChannelScope{}, ErrInvalidRequest
	}
	return scope, nil
}

func locationAssignmentDelta(w http.ResponseWriter, r *http.Request, scope channel.ChannelScope, kind channel.ChannelKind) (locationassignment.Delta, error) {
	var body struct {
		CommandID        string             `json:"commandId"`
		CharacterID      string             `json:"characterId"`
		ExpectedRevision *uint64            `json:"expectedRevision"`
		Destination      stdjson.RawMessage `json:"destinationId"`
	}
	if len(r.Header.Values("Idempotency-Key")) != 0 || readJSONBody(w, r, 2048, &body) != nil ||
		body.ExpectedRevision == nil || len(body.Destination) == 0 {
		return locationassignment.Delta{}, ErrInvalidRequest
	}
	command, cmdErr := message.ParseID(body.CommandID)
	character, actorErr := message.ParseID(body.CharacterID)
	if cmdErr != nil || actorErr != nil {
		return locationassignment.Delta{}, ErrInvalidRequest
	}
	var route channel.RoutingKey
	if !bytes.Equal(body.Destination, []byte("null")) {
		var raw string
		if err := stdjson.Unmarshal(body.Destination, &raw); err != nil {
			return locationassignment.Delta{}, ErrInvalidRequest
		}
		id, err := channel.ParseChannelID(raw)
		rk, ok := channel.NewRoutingKey(kind, scope, id)
		if err != nil || !ok {
			return locationassignment.Delta{}, ErrInvalidRequest
		}
		route = rk
	}
	return locationassignment.Delta{
		Kind: kind, Character: character, CommandID: command,
		ExpectedRevision: *body.ExpectedRevision, Destination: route,
	}, nil
}

func locationDeadline(ctx context.Context) bool {
	end, ok := ctx.Deadline()
	return ok && ctx.Err() == nil && time.Now().Before(end)
}
