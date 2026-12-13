package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lqepoch/nexvox/internal/app/publication"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// GroupTestSendPath is the explicitly mounted owned ephemeral group path.
// GroupTestSendPath 是显式挂载的自有临时群组路径。
const GroupTestSendPath = "/internal/test/group/send"

// NewProtectedGroupTestHandler accepts only a body for one exact server-owned route.
// NewProtectedGroupTestHandler 只为确切的服务端自有路由接收正文。
func NewProtectedGroupTestHandler(route channel.RoutingKey, timeout time.Duration,
	publish func(context.Context, string, channel.RoutingKey, string) (message.ID, error)) (http.Handler, error) {
	switch route.Kind() {
	case channel.KindGuild, channel.KindAlliance, channel.KindParty, channel.KindRaid:
	default:
		return nil, ErrUnavailable
	}
	if !route.Valid() {
		return nil, ErrUnavailable
	}
	return newProtectedGroupIngress(timeout, publish, func(path string) (channel.RoutingKey, bool) {
		return route, path == GroupTestSendPath
	})
}

// NewTimedEventSendHandler accepts an ephemeral player message for an exact event in the configured scope.
// NewTimedEventSendHandler 为已配置范围内的确切活动接收临时玩家消息。
func NewTimedEventSendHandler(scope channel.ChannelScope, timeout time.Duration,
	publish func(context.Context, string, channel.RoutingKey, string) (message.ID, error)) (http.Handler, error) {
	if !scope.Valid() {
		return nil, ErrUnavailable
	}
	return newProtectedGroupIngress(timeout, publish, func(path string) (channel.RoutingKey, bool) {
		leaf, prefix := strings.CutPrefix(path, TimedEventPlayerPath+"/")
		raw, suffix := strings.CutSuffix(leaf, "/messages")
		id, err := channel.ParseChannelID(raw)
		if !prefix || !suffix || err != nil {
			return channel.RoutingKey{}, false
		}
		return channel.NewRoutingKey(channel.KindEvent, scope, id)
	})
}

func newProtectedGroupIngress(timeout time.Duration, publish func(context.Context, string, channel.RoutingKey, string) (message.ID, error),
	pick func(string) (channel.RoutingKey, bool)) (http.Handler, error) {
	if timeout <= 0 || timeout > 3*time.Second || publish == nil {
		return nil, ErrUnavailable
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		route, exact := pick(r.URL.Path)
		if !exact || r.URL.Path != r.URL.EscapedPath() {
			writeFailure(w, ErrNotFound)
			return
		}

		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
			return
		}
		credential, ok := bearer(r.Header.Values("Authorization"))
		if !ok || len(credential) > protectedExchangeTokenBytes {
			writeFailure(w, ErrUnauthenticated)
			return
		}
		if r.URL.RawQuery != "" || r.URL.ForceQuery || len(r.Header.Values("Idempotency-Key")) != 0 {
			writeFailure(w, ErrInvalidRequest)
			return
		}
		var in struct {
			Body string `json:"body"`
		}
		if readJSONBody(w, r, 24*1024, &in) != nil || len(in.Body) < 1 || len(in.Body) > publication.MaxBytes || !utf8.ValidString(in.Body) {
			writeFailure(w, ErrInvalidRequest)
			return
		}
		call, stop := context.WithTimeout(r.Context(), timeout)
		defer stop()
		id, err := publish(call, credential, route, in.Body)
		switch {
		case errors.Is(err, send.ErrDenied) && locationDeadline(call):
			writeFailure(w, ErrNotFound)
		case err != nil || id.String() == "" || !locationDeadline(call):
			// Ephemeral submission has no durable retry key or replay contract.
			// 临时提交没有持久重试键，也不提供重放约定。
			writeJSON(w, http.StatusServiceUnavailable, publicError{"publication_unconfirmed", "no_retry"})
		default:
			writeJSON(w, http.StatusOK, struct {
				ID       string `json:"messageId"`
				Delivery string `json:"delivery"`
			}{ID: id.String(), Delivery: "ephemeral"})
		}
	}), nil
}
