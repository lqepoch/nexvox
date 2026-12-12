package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

// WorldHistoryEditPath is the separate, local-only message presentation overlay.
// WorldHistoryEditPath 是独立且仅限本地的消息展示覆盖路径。
const WorldHistoryEditPath = ListMessagesPath + "/history-edit"

// NewWorldHistoryEditHandler gives each method its independently verified role.
// NewWorldHistoryEditHandler 为每种方法使用独立验证的角色。
func NewWorldHistoryEditHandler(author, viewer Authenticator,
	read func(context.Context, history.Actor, channel.WorldChannelKey, message.ID) (uint64, string, error),
	write func(context.Context, history.Actor, channel.WorldChannelKey, message.ID, uint64, string) (uint64, error),
	route channel.WorldChannelKey, timeout time.Duration, log SendDiagnostics) (http.Handler, error) {
	if author == nil || viewer == nil || read == nil || write == nil || !route.Valid() || timeout <= 0 {
		return nil, ErrUnavailable
	}
	path := "/v1/tenants/" + route.Tenant().String() + "/worlds/" + route.World().String() + "/channels/" + route.Channel().String() + "/messages/history-edit"
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		fail := func(err error) { recordSendResponse(log, writeFailure(w, err)) }
		auth := viewer
		switch r.Method {
		case http.MethodGet:
		case http.MethodPut:
			auth = author
		default:
			w.Header().Set("Allow", "GET, PUT")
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
		case len(r.Header.Values("Idempotency-Key")) != 0:
			fail(ErrInvalidRequest)
			return
		}
		a := history.Actor{Tenant: actor.Tenant, Subject: actor.Subject}
		if r.Method == http.MethodGet {
			if r.ContentLength != 0 || len(r.TransferEncoding) != 0 || len(r.URL.RawQuery) > 512 {
				fail(ErrInvalidRequest)
				return
			}
			values, err := url.ParseQuery(r.URL.RawQuery)
			ids := values["messageId"]
			if err != nil || len(values) != 1 || len(ids) != 1 {
				fail(ErrInvalidRequest)
				return
			}
			id, err := message.ParseID(ids[0])
			if err != nil {
				fail(ErrInvalidRequest)
				return
			}
			revision, body, err := read(op, a, route, id)
			if !locationDeadline(op) {
				fail(ErrUnavailable)
				return
			}
			if err != nil {
				fail(bookmarkFailure(err))
				return
			}
			if (revision == 0) != (body == "") {
				fail(ErrUnavailable)
				return
			}
			var copyBody *string
			if revision != 0 {
				copyBody = &body
			}
			writeJSON(w, http.StatusOK, struct {
				Revision uint64  `json:"revision"`
				Body     *string `json:"body"`
			}{revision, copyBody})
		} else {
			if r.URL.RawQuery != "" || r.URL.ForceQuery {
				fail(ErrInvalidRequest)
				return
			}
			var cmd struct {
				ID       string  `json:"messageId"`
				Expected *uint64 `json:"expectedRevision"`
				Body     *string `json:"body"`
			}
			if err := readJSONBody(w, r, MaxSendRequestBytes, &cmd); err != nil {
				fail(err)
				return
			}
			id, err := message.ParseID(cmd.ID)
			if err != nil || cmd.Expected == nil || cmd.Body == nil {
				fail(ErrInvalidRequest)
				return
			}
			revision, err := write(op, a, route, id, *cmd.Expected, *cmd.Body)
			if !locationDeadline(op) {
				fail(ErrUnavailable)
				return
			}
			switch {
			case errors.Is(err, ErrConflict), errors.Is(err, ErrDenied), errors.Is(err, ErrInvalidRequest):
				fail(err)
				return
			case err != nil:
				fail(bookmarkFailure(err))
				return
			case revision == 0:
				fail(ErrUnavailable)
				return
			}
			writeJSON(w, http.StatusOK, struct {
				Revision uint64 `json:"revision"`
			}{revision})
		}
		recordSendResponse(log, http.StatusOK)
	}), nil
}
