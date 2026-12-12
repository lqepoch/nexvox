package httpapi

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

// WorldHistoryHidePath hides one settled own message from future local history snapshots.
// WorldHistoryHidePath 只从未来本地历史快照中隐藏一条属于自己的已结算消息。
const WorldHistoryHidePath = ListMessagesPath + "/history-hide"

// NewWorldHistoryHideHandler exposes neither the accepted body nor a recall operation.
// NewWorldHistoryHideHandler 不公开已接收正文，也不提供撤回操作。
func NewWorldHistoryHideHandler(auth Authenticator, hide func(context.Context, history.Actor, channel.WorldChannelKey, message.ID, uint64) (uint64, error),
	route channel.WorldChannelKey, timeout time.Duration, log SendDiagnostics) (http.Handler, error) {
	if auth == nil || hide == nil || !route.Valid() || timeout <= 0 {
		return nil, ErrUnavailable
	}
	path := "/v1/tenants/" + route.Tenant().String() + "/worlds/" + route.World().String() + "/channels/" + route.Channel().String() + "/messages/history-hide"
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		fail := func(err error) { recordSendResponse(log, writeFailure(w, err)) }
		if r.Method != http.MethodPut {
			w.Header().Set("Allow", http.MethodPut)
			writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
			return
		}
		token, ok := bearer(r.Header.Values("Authorization"))
		if !ok {
			fail(ErrUnauthenticated)
			return
		}
		op, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		actor, err := auth.Authenticate(op, token)
		switch {
		case !locationDeadline(op):
			fail(ErrUnavailable)
			return
		case errors.Is(err, ErrUnauthenticated):
			fail(ErrUnauthenticated)
			return
		case err != nil:
			fail(ErrUnavailable)
			return
		case actor.Tenant != route.Tenant() || r.URL.Path != path || r.URL.EscapedPath() != path:
			fail(ErrNotFound)
			return
		case r.URL.RawQuery != "" || r.URL.ForceQuery || len(r.Header.Values("Idempotency-Key")) != 0:
			fail(ErrInvalidRequest)
			return
		}
		var cmd struct {
			ID       string  `json:"messageId"`
			Expected *uint64 `json:"expectedRevision"`
		}
		if err := readJSONBody(w, r, 512, &cmd); err != nil {
			fail(err)
			return
		}
		id, err := message.ParseID(cmd.ID)
		if err != nil || cmd.Expected == nil {
			fail(ErrInvalidRequest)
			return
		}
		revision, err := hide(op, history.Actor{Tenant: actor.Tenant, Subject: actor.Subject}, route, id, *cmd.Expected)
		if !locationDeadline(op) {
			fail(ErrUnavailable)
			return
		}
		if err != nil {
			if errors.Is(err, ErrConflict) {
				fail(ErrConflict)
			} else {
				fail(bookmarkFailure(err))
			}
			return
		}
		if revision != 1 {
			fail(ErrUnavailable)
			return
		}
		writeJSON(w, http.StatusOK, struct {
			Revision uint64 `json:"revision"`
		}{revision})
		recordSendResponse(log, http.StatusOK)
	}), nil
}
