package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type livePublish func(context.Context, Actor, string) (message.ID, time.Duration, error)

func serveLiveBroadcast(ctx context.Context, w http.ResponseWriter, r *http.Request, raw string, tenant channel.TenantID, auth Authenticator, recorder SendDiagnostics, publish livePublish) {
	fail := func(err error) { recordSendResponse(recorder, writeFailure(w, err)) }
	write := func(status int, record any) { writeJSON(w, status, record); recordSendResponse(recorder, status) }
	actor, err := auth.Authenticate(ctx, raw)
	if !authorizedLiveActor(ctx, w, err, actor, tenant, recorder) {
		return
	}
	// This live path has no idempotent replay promise and cannot accept a key.
	// 此实时路径不承诺幂等重放，因此不能接收幂等键。
	if len(r.Header.Values("Idempotency-Key")) != 0 {
		fail(ErrInvalidRequest)
		return
	}
	body, err := readBody(w, r)
	if err != nil {
		fail(err)
		return
	}
	if ctx.Err() != nil {
		fail(ErrUnavailable)
		return
	}
	id, wait, err := publish(ctx, actor, body)
	switch {
	case errors.Is(err, ErrPublicationUnconfirmed) || ctx.Err() != nil:
		// Never expose the old send handler's retry advice for an uncertain publish.
		// 对结果不明的发布，绝不使用旧发送接口的重试提示。
		write(http.StatusServiceUnavailable, publicError{"publication_unconfirmed", "no_retry"})
	case errors.Is(err, ErrRateLimited):
		if wait <= 0 || wait > time.Hour {
			write(http.StatusTooManyRequests, publicError{"resource_exhausted", "no_retry"})
			return
		}
		w.Header().Set("Retry-After", strconv.FormatInt(int64((wait+time.Second-1)/time.Second), 10))
		fail(ErrRateLimited)
	case err != nil:
		fail(err)
	case id.String() == "":
		write(http.StatusServiceUnavailable, publicError{"publication_unconfirmed", "no_retry"})
	default:
		write(http.StatusOK, struct {
			MessageID string `json:"message_id"`
			Status    string `json:"status"`
		}{id.String(), "published"})
	}
}

func authorizedLiveActor(ctx context.Context, w http.ResponseWriter, err error, actor Actor, tenant channel.TenantID, recorder SendDiagnostics) bool {
	switch {
	case ctx.Err() != nil:
		err = ErrUnavailable
	case errors.Is(err, ErrUnauthenticated), err == nil && (actor.Tenant.String() == "" || strings.TrimSpace(actor.Subject) == ""):
		err = ErrUnauthenticated
	case err != nil:
		err = ErrUnavailable
	case actor.Tenant != tenant:
		err = ErrNotFound
	default:
		return true
	}
	recordSendResponse(recorder, writeFailure(w, err))
	return false
}
