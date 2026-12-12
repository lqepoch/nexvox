package main

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/historyroute"
	"github.com/lqepoch/nexvox/internal/app/localchat"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/service/history"
)

type historyFixtureAuth func(context.Context, string) (httpapi.Actor, error)

func (f historyFixtureAuth) Authenticate(ctx context.Context, token string) (httpapi.Actor, error) {
	return f(ctx, token)
}

type historyFixturePolicy func(context.Context, history.Actor, channel.WorldChannelKey) error

func (f historyFixturePolicy) AuthorizeHistory(ctx context.Context, actor history.Actor, scope channel.WorldChannelKey) error {
	return f(ctx, actor, scope)
}

type historySeedPolicy func(context.Context, send.VerifiedActor, channel.WorldChannelKey) error

func (f historySeedPolicy) AuthorizeSend(ctx context.Context, actor send.VerifiedActor, scope channel.WorldChannelKey) error {
	return f(ctx, actor, scope)
}

func fixtureHistory(scope channel.WorldChannelKey, approved send.VerifiedActor,
	verify func(context.Context, string) (localchat.Identity, error), countUnavailable func(int),
) (http.Handler, error) {
	// Seed independent accepted history so no client races the existing send/dispatch proof.
	// 独立预置已接收的历史消息，避免客户端与现有发送及分发验证互相竞争。
	repo, err := memory.NewRepository(memory.Config{MaxRecords: 4, MaxAttempts: 2, Now: time.Now})
	if err != nil {
		return nil, err
	}
	appender, err := memory.NewSendAppender(repo)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	for i, item := range []struct{ id, body string }{{"history-older", "older 原文"}, {"history-newer", "newer 😀"}} {
		at := fixtureTime.Add(time.Duration(i) * time.Second)
		sender, err := send.New(historySeedPolicy(func(ctx context.Context, actor send.VerifiedActor, target channel.WorldChannelKey) error {
			if actor != approved || target != scope {
				return send.ErrDenied
			}
			return ctx.Err()
		}), appender, send.Config{Timeout: time.Second, Now: func() time.Time { return at }, NewID: func(context.Context) (message.ID, error) { return message.ParseID(item.id) }})
		if err != nil {
			return nil, err
		}
		if _, err = sender.Send(ctx, approved, send.Command{Route: scope, IdempotencyKey: item.id, Body: item.body}); err != nil {
			return nil, err
		}
	}
	key := make([]byte, 32)
	if _, err = rand.Read(key); err != nil {
		return nil, err
	}
	shared := []channel.WorldChannelKey{scope}
	unavailable := make(map[channel.WorldChannelKey]int, 3)
	for sdk, name := range []string{"history-unavailable-ts", "history-unavailable-cs", "history-unavailable-cpp"} {
		id, err := channel.ParseChannelID(name)
		if err != nil {
			return nil, err
		}
		route, err := channel.NewWorldChannelKey(scope.Tenant(), scope.World(), id)
		if err != nil {
			return nil, err
		}
		shared = append(shared, route)
		unavailable[route] = sdk
	}
	size := uint32(1)
	visible, err := historyroute.New(repo, historyFixturePolicy(func(ctx context.Context, actor history.Actor, target channel.WorldChannelKey) error {
		if actor.Tenant != approved.Tenant || actor.Subject != approved.Subject {
			return history.ErrDenied
		}
		if sdk, failed := unavailable[target]; failed {
			countUnavailable(sdk)
			// The real route adapter must hide this trusted dependency detail.
			// 真实路由适配器必须隐藏这条可信依赖诊断。
			return errors.New("synthetic private history authority diagnostic")
		}
		if target != scope {
			return history.ErrDenied
		}
		return ctx.Err()
	}), historyroute.Config{SharedRoutes: shared, History: history.Config{
		DefaultPageSize: size, MaxPageSize: 4, Timeout: time.Second, CursorTTL: time.Minute, CursorKey: key,
		Now: func() time.Time { return fixtureTime.Add(2 * time.Second) },
	}})
	if err != nil {
		return nil, err
	}
	return httpapi.NewHistoryHandler(historyFixtureAuth(func(ctx context.Context, token string) (httpapi.Actor, error) {
		identity, err := verify(ctx, token)
		if err != nil {
			return httpapi.Actor{}, err
		}
		return httpapi.Actor{Tenant: identity.Actor.Tenant, Subject: identity.Actor.Subject}, nil
	}), visible.REST(), httpapi.HistoryConfig{DefaultPageSize: size, MaxPageSize: 4, Timeout: time.Second})
}
