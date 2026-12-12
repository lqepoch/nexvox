package httpapi

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/lqepoch/nexvox/internal/app/locationassignment"
)

// LocationSelfPath exposes only the current authenticated player's own assignments.
// LocationSelfPath 仅公开当前已认证玩家自己的分配。
const LocationSelfPath = "/v1/tenants/{tenantId}/worlds/{worldId}/location-assignments"

type locationSlotView struct {
	State       string  `json:"state"`
	Revision    uint64  `json:"revision"`
	Destination *string `json:"destinationId"`
}

func locationView(current locationassignment.CurrentSlot) locationSlotView {
	out := locationSlotView{State: "disabled", Revision: current.Revision}
	switch {
	case !current.Enabled:
	case current.Revision == 0:
		out.State = "unassigned"
	case current.Destination.String() == "":
		out.State = "cleared"
	default:
		id := current.Destination.String()
		out.State, out.Destination = "assigned", &id
	}
	return out
}

// NewLocationSnapshotHandler binds a player verifier, separate from both writer roles.
// NewLocationSnapshotHandler 绑定玩家验证器，与两种写入角色相分离。
func NewLocationSnapshotHandler(auth func(context.Context, string) (locationassignment.Player, error), owner *locationassignment.Service, timeout time.Duration, log SendDiagnostics) (http.Handler, error) {
	if auth == nil || owner == nil || timeout <= 0 {
		return nil, ErrUnavailable
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		fail := func(err error) { recordSendResponse(log, writeFailure(w, err)) }
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
			recordSendResponse(log, http.StatusMethodNotAllowed)
			return
		}
		token, ok := bearer(r.Header.Values("Authorization"))
		if !ok {
			fail(ErrUnauthenticated)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		player, err := auth(ctx, token)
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
		scope, err := locationAssignmentScope(r, "location-assignments")
		if err != nil {
			fail(err)
			return
		}
		if scope != player.Scope {
			fail(ErrNotFound)
			return
		}
		if r.ContentLength != 0 || len(r.TransferEncoding) != 0 || len(r.Header.Values("Idempotency-Key")) != 0 {
			fail(ErrInvalidRequest)
			return
		}
		current, err := owner.Snapshot(ctx, player)
		if !locationDeadline(ctx) {
			fail(ErrUnavailable)
			return
		}
		if err != nil {
			fail(membershipError(err, locationassignment.ErrUnavailable, locationassignment.ErrDenied, locationassignment.ErrInvalid, locationassignment.ErrConflict))
			return
		}
		writeJSON(w, http.StatusOK, struct {
			Map       locationSlotView `json:"map"`
			Proximity locationSlotView `json:"proximity"`
		}{locationView(current.Map), locationView(current.Proximity)})
		recordSendResponse(log, http.StatusOK)
	}), nil
}
