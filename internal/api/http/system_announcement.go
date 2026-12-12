package httpapi

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// SystemAnnouncementPath accepts best-effort announcements from the exact service role.
// SystemAnnouncementPath 仅接受确切服务角色提交的尽力而为公告。
const SystemAnnouncementPath = "/v1/tenants/{tenantId}/worlds/{worldId}/system-channels/{channelId}/announcements"

// SystemAnnouncer performs one direct publication as a verified system writer.
// SystemAnnouncer 以已核验系统写入方的身份执行一次直接发布。
type SystemAnnouncer interface {
	AnnounceSystem(context.Context, Actor, channel.RoutingKey, string) (message.ID, time.Duration, error)
}

// NewSystemAnnouncementHandler shares the live codec with separate writer authority.
// NewSystemAnnouncementHandler 复用实时编解码，不复用玩家授权。
func NewSystemAnnouncementHandler(auth Authenticator, writer SystemAnnouncer, timeout time.Duration, recorder SendDiagnostics) (http.Handler, error) {
	if auth == nil || writer == nil || timeout <= 0 {
		return nil, ErrUnavailable
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		fail := func(err error) { recordSendResponse(recorder, writeFailure(w, err)) }
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
			recordSendResponse(recorder, http.StatusMethodNotAllowed)
			return
		}
		token, ok := bearer(r.Header.Values("Authorization"))
		if !ok {
			fail(ErrUnauthenticated)
			return
		}
		key, err := parseSystemRoute(r)
		if err != nil {
			fail(err)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		serveLiveBroadcast(ctx, w, r, token, key.Scope().Tenant(), auth, recorder, func(ctx context.Context, a Actor, body string) (message.ID, time.Duration, error) {
			return writer.AnnounceSystem(ctx, a, key, body)
		})
	}), nil
}

func parseSystemRoute(r *http.Request) (channel.RoutingKey, error) {
	path := r.URL.Path
	if len(path) > len("/v1/tenants//worlds//system-channels//announcements")+3*channel.MaxIDBytes ||
		path != r.URL.EscapedPath() {
		return channel.RoutingKey{}, ErrNotFound
	}
	p := strings.SplitN(path, "/", 10)
	if len(p) != 9 || p[0] != "" || p[1] != "v1" || p[2] != "tenants" || p[4] != "worlds" ||
		p[6] != "system-channels" || p[8] != "announcements" {
		return channel.RoutingKey{}, ErrNotFound
	}
	tenant, terr := channel.ParseTenantID(p[3])
	world, werr := channel.ParseWorldID(p[5])
	id, ierr := channel.ParseChannelID(p[7])
	scope, sok := channel.NewWorldScope(tenant, world)
	key, kok := channel.NewRoutingKey(channel.KindSystem, scope, id)
	if terr != nil || werr != nil || ierr != nil || !sok || !kok || r.URL.RawQuery != "" || r.URL.ForceQuery {
		return channel.RoutingKey{}, ErrInvalidRequest
	}
	return key, nil
}
