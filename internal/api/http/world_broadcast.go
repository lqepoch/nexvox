package httpapi

import (
	"context"
	"net/http"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// WorldBroadcastPath is the optional live path alongside historical send.
// WorldBroadcastPath 是旧发送接口之外可选的实时发布路径。
const WorldBroadcastPath = "/v1/tenants/{tenantId}/worlds/{worldId}/channels/{channelId}/broadcasts"

// WorldBroadcaster admits and performs one direct World publication.
// WorldBroadcaster 准入并执行一次直接世界频道发布。
type WorldBroadcaster interface {
	BroadcastWorld(context.Context, Actor, channel.WorldChannelKey, string) (message.ID, time.Duration, error)
}

// NewWorldBroadcastHandler wraps direct publication without enabling replay.
// NewWorldBroadcastHandler 包装直接发布，不启用重放。
func NewWorldBroadcastHandler(auth Authenticator, publisher WorldBroadcaster, timeout time.Duration, recorder SendDiagnostics) (http.Handler, error) {
	if auth == nil || publisher == nil || timeout <= 0 {
		return nil, ErrUnavailable
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
			recordSendResponse(recorder, http.StatusMethodNotAllowed)
			return
		}
		raw, ok := bearer(r.Header.Values("Authorization"))
		if !ok {
			recordSendResponse(recorder, writeFailure(w, ErrUnauthenticated))
			return
		}
		key, err := parseWorldAction(r, "broadcasts")
		if err != nil {
			recordSendResponse(recorder, writeFailure(w, err))
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		serveLiveBroadcast(ctx, w, r, raw, key.Tenant(), auth, recorder, func(ctx context.Context, actor Actor, body string) (message.ID, time.Duration, error) {
			return publisher.BroadcastWorld(ctx, actor, key, body)
		})
	}), nil
}
