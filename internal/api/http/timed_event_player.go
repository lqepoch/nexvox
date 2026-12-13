package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

// TimedEventPlayerPath is the protected player discovery and publication surface.
// TimedEventPlayerPath 是受保护的玩家活动发现和发布路径。
const TimedEventPlayerPath = "/v1/chat/events"

// TimedEventPlayerView carries an authorized definition and a topic hint, not a subscription grant.
// TimedEventPlayerView 携带已授权的定义和主题提示，不授予订阅权限。
type TimedEventPlayerView struct {
	Definition channel.ChannelDefinition
	Label      string
	Topic      string
}

// TimedEventPlayerOperations accept only a sealed current player session.
// TimedEventPlayerOperations 只接受已密封的当前玩家会话。
type TimedEventPlayerOperations struct {
	List func(context.Context, identity.SessionReference) ([]TimedEventPlayerView, bool, error)
	Get  func(context.Context, identity.SessionReference, channel.RoutingKey) (TimedEventPlayerView, error)
}

// NewTimedEventPlayerHandler mounts a bounded discovery view separate from the management API.
// NewTimedEventPlayerHandler 挂载与管理 API 分开的有界活动发现视图。
func NewTimedEventPlayerHandler(scope channel.ChannelScope, bind func(context.Context, string) (identity.SessionReference, error),
	ops TimedEventPlayerOperations, timeout time.Duration, diagnostic SendDiagnostics,
) (http.Handler, error) {
	if !scope.Valid() || bind == nil || ops.List == nil || ops.Get == nil || timeout <= 0 || timeout > 3*time.Second {
		return nil, ErrUnavailable
	}
	type eventJSON struct {
		ID        string    `json:"eventId"`
		Label     string    `json:"label"`
		Topic     string    `json:"topic"`
		OpensAt   time.Time `json:"opensAt"`
		ExpiresAt time.Time `json:"expiresAt"`
	}
	render := func(view TimedEventPlayerView) (eventJSON, bool) {
		start, end, exact := view.Definition.EventWindow()
		key := view.Definition.Key()
		if !exact || key.Scope() != scope || view.Topic == "" || view.Label == "" ||
			!view.Definition.ActiveAt(time.Now()) {
			return eventJSON{}, false
		}
		return eventJSON{key.ID().String(), view.Label, view.Topic, start, end}, true
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		fail := func(err error) {
			code := writeFailure(w, err)
			if diagnostic != nil {
				reason := logging.NoReason
				if code == http.StatusUnauthorized || code == http.StatusNotFound {
					reason = logging.NotAllowed
				}
				diagnostic.TryLog(logging.Event{Module: logging.Channel, Code: logging.RequestRejected, Reason: reason})
			}
		}
		list := r.URL.Path == TimedEventPlayerPath
		if r.URL.EscapedPath() != r.URL.Path {
			fail(ErrNotFound)
			return
		}
		var route channel.RoutingKey
		if !list {
			raw, valid := strings.CutPrefix(r.URL.Path, TimedEventPlayerPath+"/")
			id, parseErr := channel.ParseChannelID(raw)
			if !valid || parseErr != nil {
				fail(ErrNotFound)
				return
			}
			route, valid = channel.NewRoutingKey(channel.KindEvent, scope, id)
			if !valid {
				fail(ErrNotFound)
				return
			}
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
			return
		}
		credential, ok := bearer(r.Header.Values("Authorization"))
		if !ok || len(credential) > protectedExchangeTokenBytes {
			fail(ErrUnauthenticated)
			return
		}
		if r.URL.RawQuery != "" || r.URL.ForceQuery || r.ContentLength != 0 {
			fail(ErrInvalidRequest)
			return
		}
		call, stop := context.WithTimeout(r.Context(), timeout)
		defer stop()
		ref, err := bind(call, credential)
		if errors.Is(err, identity.ErrUnauthenticated) {
			fail(ErrUnauthenticated)
			return
		}
		initial, valid := ref.Initial()
		if err != nil || !valid {
			fail(ErrUnavailable)
			return
		}
		call, deadline := context.WithDeadline(call, initial.ExpiresAt)
		defer deadline()
		if !list {
			view, err := ops.Get(call, ref, route)
			if !locationDeadline(call) {
				fail(ErrUnavailable)
				return
			}
			if err != nil {
				fail(err)
				return
			}
			out, ok := render(view)
			if !ok || view.Definition.Key() != route {
				fail(ErrNotFound)
				return
			}
			writeJSON(w, http.StatusOK, out)
		} else {
			rows, partial, err := ops.List(call, ref)
			if !locationDeadline(call) || len(rows) > 6 {
				fail(ErrUnavailable)
				return
			}
			if err != nil {
				fail(err)
				return
			}
			events := make([]eventJSON, 0, len(rows))
			for _, row := range rows {
				if item, ok := render(row); ok {
					events = append(events, item)
				}
			}
			writeJSON(w, http.StatusOK, struct {
				Events  []eventJSON `json:"events"`
				Partial bool        `json:"partial"`
			}{events, partial})
		}
		if diagnostic != nil {
			diagnostic.TryLog(logging.Event{Module: logging.Channel, Code: logging.WorkCompleted})
		}
	}), nil
}
