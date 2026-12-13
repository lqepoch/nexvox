package worldruntime

import (
	"context"
	"errors"
	"net/http"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/send"
)

// NewProtectedIngress composes v1 REST sending with a request-bound protected session.
// NewProtectedIngress 使用请求绑定的受保护会话组装 v1 REST 发送。
func NewProtectedIngress(sessions *identity.ProtectedSessions, policy send.ProtectedAuthorizer, store send.ProtectedAppender, cfg send.Config, httpTimeout time.Duration, diagnostics httpapi.SendDiagnostics) (http.Handler, error) {
	if sessions == nil {
		return nil, send.ErrInvalid
	}
	service, err := send.NewProtected(policy, store, cfg)
	if err != nil {
		return nil, err
	}
	return httpapi.NewBoundSendHandler(protectedBinder{sessions: sessions, service: service}, httpTimeout, diagnostics)
}

type protectedBinder struct {
	sessions *identity.ProtectedSessions
	service  *send.ProtectedService
}

func (p protectedBinder) BindSend(ctx context.Context, bearer string) (httpapi.Actor, httpapi.Sender, error) {
	ref, err := p.sessions.Bind(ctx, bearer)
	if errors.Is(err, identity.ErrUnauthenticated) {
		return httpapi.Actor{}, nil, httpapi.ErrUnauthenticated
	}
	if err != nil {
		return httpapi.Actor{}, nil, httpapi.ErrUnavailable
	}
	active, ok := ref.Initial()
	if !ok {
		return httpapi.Actor{}, nil, httpapi.ErrUnauthenticated
	}
	actor := httpapi.Actor{Tenant: active.Actor.Tenant, Subject: active.Actor.Account.String()}
	return actor, protectedRESTSender{service: p.service, session: ref, actor: actor}, nil
}

type protectedRESTSender struct {
	service *send.ProtectedService
	session identity.SessionReference
	actor   httpapi.Actor
}

func (s protectedRESTSender) SendMessage(ctx context.Context, req httpapi.SendCommand) (httpapi.SendReceipt, error) {
	if req.Actor != s.actor {
		return httpapi.SendReceipt{}, httpapi.ErrUnauthenticated
	}
	result, err := s.service.Send(ctx, s.session, send.Command{Route: req.Channel, IdempotencyKey: req.IdempotencyKey, Body: req.Body})
	return sendRESTReceipt(result, err)
}
