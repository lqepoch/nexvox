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

// WorldBookmarkPath exposes only the authenticated local player's private position.
// WorldBookmarkPath 仅公开已认证本地玩家自己的私有位置。
const WorldBookmarkPath = ListMessagesPath + "/bookmark"

// WorldBookmarkSummaryPath is a separate opt-in route for bounded accepted metadata counts.
// WorldBookmarkSummaryPath 是用于有界接收元数据计数的独立可选路由。
const WorldBookmarkSummaryPath = WorldBookmarkPath + "/summary"

// WorldBookmarker checks the current verified actor and exact route under its owner.
// WorldBookmarker 在所有者权限边界内校验当前已认证主体及确切路由。
type WorldBookmarker interface {
	Read(context.Context, history.Actor, channel.WorldChannelKey) (history.Anchor, error)
	Advance(context.Context, history.Actor, channel.WorldChannelKey, message.ID) (history.Anchor, error)
}

type bookmarkView struct {
	ID         string    `json:"messageId"`
	AcceptedAt time.Time `json:"acceptedAt"`
}

// NewWorldBookmarkHandler mounts an exact local view; an advance is not a read receipt.
// NewWorldBookmarkHandler 挂载确切本地视图，推进位置不构成已读回执。
func NewWorldBookmarkHandler(auth Authenticator, owner WorldBookmarker, route channel.WorldChannelKey, timeout time.Duration, log SendDiagnostics) (http.Handler, error) {
	return newWorldBookmarkHandler(auth, owner, nil, route, timeout, log)
}

type bookmarkSummary func(context.Context, history.Actor, channel.WorldChannelKey) (uint32, bool, error)

// NewWorldBookmarkSummaryHandler exposes only a bounded accepted-since-position count.
// NewWorldBookmarkSummaryHandler 只公开保存位置之后的有界接收计数。
func NewWorldBookmarkSummaryHandler(auth Authenticator, summary func(context.Context, history.Actor, channel.WorldChannelKey) (uint32, bool, error),
	route channel.WorldChannelKey, timeout time.Duration, log SendDiagnostics) (http.Handler, error) {
	if summary == nil {
		return nil, ErrUnavailable
	}
	return newWorldBookmarkHandler(auth, nil, summary, route, timeout, log)
}

func newWorldBookmarkHandler(auth Authenticator, owner WorldBookmarker, summary bookmarkSummary, route channel.WorldChannelKey, timeout time.Duration, log SendDiagnostics) (http.Handler, error) {
	if auth == nil || (owner == nil) == (summary == nil) || !route.Valid() || timeout <= 0 {
		return nil, ErrUnavailable
	}
	path := "/v1/tenants/" + route.Tenant().String() + "/worlds/" + route.World().String() + "/channels/" + route.Channel().String() + "/messages/bookmark"
	if summary != nil {
		path += "/summary"
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		fail := func(err error) { recordSendResponse(log, writeFailure(w, err)) }
		raw, ok := bearer(r.Header.Values("Authorization"))
		if !ok {
			fail(ErrUnauthenticated)
			return
		}
		op, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		actor, err := auth.Authenticate(op, raw)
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
		principal := history.Actor{Tenant: actor.Tenant, Subject: actor.Subject}
		if summary != nil {
			if r.Method != http.MethodGet {
				w.Header().Set("Allow", http.MethodGet)
				writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
				recordSendResponse(log, http.StatusMethodNotAllowed)
				return
			}
			if r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
				fail(ErrInvalidRequest)
				return
			}
			count, more, err := summary(op, principal, route)
			if !locationDeadline(op) {
				fail(ErrUnavailable)
				return
			}
			if err != nil {
				fail(bookmarkFailure(err))
				return
			}
			writeJSON(w, http.StatusOK, struct {
				Count   uint32 `json:"newAcceptedSinceBookmark"`
				HasMore bool   `json:"hasMore"`
			}{count, more})
			recordSendResponse(log, http.StatusOK)
			return
		}
		var current history.Anchor
		switch r.Method {
		case http.MethodGet:
			if r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
				fail(ErrInvalidRequest)
				return
			}
			current, err = owner.Read(op, principal, route)
		case http.MethodPut:
			var cmd struct {
				ID string `json:"messageId"`
			}
			if err := readJSONBody(w, r, 512, &cmd); err != nil {
				fail(err)
				return
			}
			id, errParse := message.ParseID(cmd.ID)
			if errParse != nil {
				fail(ErrInvalidRequest)
				return
			}
			current, err = owner.Advance(op, principal, route, id)
		default:
			w.Header().Set("Allow", "GET, PUT")
			writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
			recordSendResponse(log, http.StatusMethodNotAllowed)
			return
		}
		if !locationDeadline(op) {
			fail(ErrUnavailable)
			return
		}
		if err != nil {
			fail(bookmarkFailure(err))
			return
		}
		var view *bookmarkView
		if current.ID != (message.ID{}) {
			view = &bookmarkView{current.ID.String(), current.AcceptedAt.UTC()}
		}
		writeJSON(w, http.StatusOK, struct {
			Bookmark *bookmarkView `json:"bookmark"`
		}{view})
		recordSendResponse(log, http.StatusOK)
	}), nil
}

func bookmarkFailure(err error) error {
	if errors.Is(err, history.ErrNotFound) {
		return ErrNotFound
	}
	return ErrUnavailable
}
