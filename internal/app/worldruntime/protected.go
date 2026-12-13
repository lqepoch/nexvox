package worldruntime

import (
	"context"
	"errors"
	"net/http"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/protectedchat"
	"github.com/lqepoch/nexvox/internal/app/send"
)

// NewProtectedIngress mounts the already assembled World command use case on v1 REST.
// NewProtectedIngress 将已组装的世界频道命令用例挂载到 v1 REST。
func NewProtectedIngress(app *protectedchat.Application, httpTimeout time.Duration, diagnostics httpapi.SendDiagnostics, allowReply bool) (http.Handler, error) {
	if !app.WorldSendEnabled() {
		return nil, send.ErrInvalid
	}
	return httpapi.NewBoundSendHandler(protectedBinder{application: app}, httpTimeout, diagnostics, allowReply)
}

type protectedBinder struct{ application *protectedchat.Application }

func (p protectedBinder) BindSend(ctx context.Context, bearer string) (httpapi.Actor, httpapi.Sender, error) {
	ref, err := p.application.Bind(ctx, bearer)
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
	return actor, protectedRESTSender{application: p.application, session: ref, actor: actor}, nil
}

type protectedRESTSender struct {
	application *protectedchat.Application
	session     identity.SessionReference
	actor       httpapi.Actor
}

func (s protectedRESTSender) SendMessage(ctx context.Context, req httpapi.SendCommand) (httpapi.SendReceipt, error) {
	if req.Actor != s.actor {
		return httpapi.SendReceipt{}, httpapi.ErrUnauthenticated
	}
	result, err := s.application.Send(ctx, s.session, send.Command{Route: req.Channel, IdempotencyKey: req.IdempotencyKey, Body: req.Body, ReplyTo: req.ReplyTo})
	if req.ReplyTo.String() != "" && errors.Is(err, send.ErrDenied) {
		return httpapi.SendReceipt{}, httpapi.ErrNotFound
	}
	return sendRESTReceipt(result, err)
}
