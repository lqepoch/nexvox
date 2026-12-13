package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
)

// SelfConnectionsPath serves the authenticated player's own ephemeral chat connections.
// SelfConnectionsPath 提供已验证玩家自己的临时聊天连接。
const SelfConnectionsPath = "/v1/chat/me/connections"

// NewSelfConnectionsHandler uses the existing sealed application-session binder.
// NewSelfConnectionsHandler 使用已有的密封应用会话绑定器。
func NewSelfConnectionsHandler(bind func(context.Context, string) (identity.SessionReference, error),
	list func(context.Context, identity.SessionReference, int, string) (sessionregistry.InventoryPage, error),
	closeConnection func(context.Context, identity.SessionReference, string) error,
) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		if r.URL.Path != r.URL.EscapedPath() {
			writeFailure(w, ErrNotFound)
			return
		}
		tail := strings.TrimPrefix(r.URL.Path, SelfConnectionsPath+"/")
		target, disconnect := strings.CutSuffix(tail, "/disconnect")
		inventory := r.URL.Path == SelfConnectionsPath
		if !inventory && (!disconnect || !strings.HasPrefix(r.URL.Path, SelfConnectionsPath+"/") || !sessionregistry.ValidConnectionReference(target)) {
			writeFailure(w, ErrNotFound)
			return
		}
		want := http.MethodGet
		if !inventory {
			want = http.MethodPost
		}
		if r.Method != want {
			w.Header().Set("Allow", want)
			writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
			return
		}
		bearerToken, ok := bearer(r.Header.Values("Authorization"))
		if !ok || len(bearerToken) > protectedExchangeTokenBytes {
			writeFailure(w, ErrUnauthenticated)
			return
		}
		if r.ContentLength != 0 || len(r.TransferEncoding) != 0 || r.URL.ForceQuery || len(r.URL.RawQuery) > 96 || len(r.Header.Values("Idempotency-Key")) != 0 ||
			!inventory && r.URL.RawQuery != "" {
			writeFailure(w, ErrInvalidRequest)
			return
		}
		limit, after := sessionregistry.MaxInventoryPage, ""
		if inventory && r.URL.RawQuery != "" {
			var valid bool
			limit, after, valid = selfConnectionQuery(r.URL.RawQuery)
			if !valid {
				writeFailure(w, ErrInvalidRequest)
				return
			}
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		ref, err := bind(ctx, bearerToken)
		if err != nil {
			connectionFailure(w, err)
			return
		}
		if !inventory {
			if err := closeConnection(ctx, ref, target); err != nil {
				connectionFailure(w, err)
				return
			}
			writeJSON(w, http.StatusAccepted, struct {
				Accepted bool `json:"accepted"`
			}{true})
			return
		}
		page, err := list(ctx, ref, limit, after)
		if err != nil {
			connectionFailure(w, err)
			return
		}
		writeJSON(w, http.StatusOK, struct {
			Connections []sessionregistry.ConnectionView `json:"connections"`
			Next        string                           `json:"next"`
			Partial     bool                             `json:"partial"`
			Scope       string                           `json:"scope"`
		}{Connections: page.Connections, Next: page.Next, Partial: page.Partial, Scope: "observed-chat-nodes"})
	})
}

func selfConnectionQuery(query string) (int, string, bool) {
	limit, after := sessionregistry.MaxInventoryPage, ""
	limitSeen, afterSeen := false, false
	for _, part := range strings.Split(query, "&") {
		key, raw, ok := strings.Cut(part, "=")
		if !ok {
			return 0, "", false
		}
		switch key {
		case "pageSize":
			n, err := strconv.Atoi(raw)
			if limitSeen || err != nil || n < 1 || n > sessionregistry.MaxInventoryPage || strconv.Itoa(n) != raw {
				return 0, "", false
			}
			limit, limitSeen = n, true
		case "after":
			if afterSeen || !sessionregistry.ValidConnectionReference(raw) {
				return 0, "", false
			}
			after, afterSeen = raw, true
		default:
			return 0, "", false
		}
	}
	return limit, after, true
}

func connectionFailure(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, identity.ErrUnauthenticated):
		writeFailure(w, ErrUnauthenticated)
	case errors.Is(err, sessionregistry.ErrConnectionNotFound):
		writeFailure(w, ErrNotFound)
	case errors.Is(err, sessionregistry.ErrInvalid):
		writeFailure(w, ErrInvalidRequest)
	default:
		writeFailure(w, ErrUnavailable)
	}
}
