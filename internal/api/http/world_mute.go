package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/lqepoch/nexvox/internal/app/worldmute"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// WorldMutePath is the opt-in exact World moderator command.
// WorldMutePath 是可选启用的确切世界审核命令。
const WorldMutePath = "/v1/tenants/{tenantId}/worlds/{worldId}/channels/{channelId}/moderation/mute"

// WorldMuteAuthenticator resolves the independent scoped operator credential.
// WorldMuteAuthenticator 解析独立且有作用域的审核员凭据。
type WorldMuteAuthenticator interface {
	AuthenticateWorldModerator(context.Context, string) (worldmute.Operator, error)
}

// NewWorldMuteHandler mounts only the existing owner and explicit operator ingress.
// NewWorldMuteHandler 仅挂载现有权威与显式审核员入口。
func NewWorldMuteHandler(auth WorldMuteAuthenticator, owner *worldmute.Service, timeout time.Duration, diagnostics SendDiagnostics) (http.Handler, error) {
	if auth == nil || owner == nil || timeout <= 0 {
		return nil, ErrUnavailable
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		fail := func(err error) { recordSendResponse(diagnostics, writeFailure(w, err)) }
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeJSON(w, http.StatusMethodNotAllowed, publicError{"invalid_request", "no_retry"})
			recordSendResponse(diagnostics, http.StatusMethodNotAllowed)
			return
		}
		raw, ok := bearer(r.Header.Values("Authorization"))
		if !ok {
			fail(ErrUnauthenticated)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		operator, err := auth.AuthenticateWorldModerator(ctx, raw)
		if errors.Is(err, ErrUnauthenticated) {
			fail(ErrUnauthenticated)
			return
		}
		if err != nil || !worldMuteDeadline(ctx) {
			fail(ErrUnavailable)
			return
		}
		if r.URL.Path != r.URL.EscapedPath() {
			fail(ErrNotFound)
			return
		}
		path, ok := strings.CutSuffix(r.URL.Path, "/mute")
		if !ok {
			fail(ErrNotFound)
			return
		}
		cloned, p := *r, *r.URL
		p.Path, p.RawPath = path, ""
		cloned.URL = &p
		scope, err := parseWorldAction(&cloned, "moderation")
		if err != nil {
			fail(err)
			return
		}
		if operator.Route != scope {
			fail(ErrNotFound)
			return
		}
		key, ok := idempotencyKey(r.Header.Values("Idempotency-Key"))
		var body struct {
			Target   string  `json:"targetId"`
			Duration *uint64 `json:"durationSeconds"`
			Expected *uint64 `json:"expectedRevision"`
		}
		if !ok || readJSONBody(w, r, 1024, &body) != nil || body.Duration == nil ||
			*body.Duration < 1 || *body.Duration > 3600 || body.Expected == nil {
			fail(ErrInvalidRequest)
			return
		}
		target, err := message.ParseID(body.Target)
		id, _ := message.ParseID(key)
		if err != nil {
			fail(ErrInvalidRequest)
			return
		}
		result, err := owner.Apply(ctx, operator, worldmute.Command{
			Route: scope, Target: target, Key: id, Expected: *body.Expected, Duration: time.Duration(*body.Duration) * time.Second,
		})
		switch {
		case !worldMuteDeadline(ctx), !operator.ExpiresAt.After(time.Now()), errors.Is(err, worldmute.ErrUnavailable):
			fail(ErrUnavailable)
		case errors.Is(err, worldmute.ErrDenied):
			fail(ErrNotFound)
		case errors.Is(err, worldmute.ErrInvalid):
			fail(ErrInvalidRequest)
		case errors.Is(err, worldmute.ErrConflict):
			fail(ErrConflict)
		case err != nil || result.Revision == 0:
			fail(ErrUnavailable)
		default:
			writeJSON(w, http.StatusOK, result)
			recordSendResponse(diagnostics, http.StatusOK)
		}
	}), nil
}

func worldMuteDeadline(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	return ok && ctx.Err() == nil && time.Now().Before(deadline)
}
