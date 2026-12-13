// Package protectedchat composes protected chat use cases without choosing providers or transports.
// protectedchat 组装受保护聊天用例，不选择提供方或传输。
package protectedchat

import (
	"context"
	"reflect"
	"time"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// SessionStore is the single authority for ordinary and sealed session operations.
// SessionStore 是普通和密封会话操作的统一权威。
type SessionStore interface {
	identity.ProtectedSessionStore
	identity.SealedSessionStore
}

// Config supplies already scoped providers and a subscription policy; it cannot select a fallback.
// Config 提供已限定作用域的提供方和订阅策略，不能选择回退路径。
type Config struct {
	Accounts  identity.CognitoAccount
	Store     SessionStore
	Session   identity.SessionConfig
	Subscribe func(context.Context, identity.ProtectedActor, channel.WorldChannelKey) error
	WorldSend *WorldSendConfig
}

// WorldSendConfig explicitly enables transactional World commands independent of subscription policy.
// WorldSendConfig 独立于订阅策略，显式启用事务式世界频道命令。
type WorldSendConfig struct {
	Authorize send.ProtectedAuthorizer
	Append    send.ProtectedAppender
	Settings  send.Config
}

// Application shares one session owner across exchange, subscription and send.
// Application 在交换、订阅及发送之间共享同一个会话所有者。
type Application struct {
	sessions  *identity.ProtectedSessions
	subscribe func(context.Context, identity.ProtectedActor, channel.WorldChannelKey) error
	send      *send.ProtectedService
}

// New validates the entire policy/store graph before any transport is started; it performs no I/O.
// New 在启动任何传输前验证完整的策略与存储依赖，不执行 I/O。
func New(c Config) (*Application, error) {
	if absent(c.Accounts) || absent(c.Store) || c.Subscribe == nil {
		return nil, identity.ErrInvalidConfig
	}
	sessions, err := identity.NewProtectedSessions(c.Accounts, c.Store, c.Session)
	if err != nil {
		return nil, err
	}
	app := &Application{sessions: sessions, subscribe: c.Subscribe}
	if world := c.WorldSend; world != nil {
		if absent(world.Append) {
			return nil, send.ErrInvalid
		}
		app.send, err = send.NewProtected(world.Authorize, world.Append, world.Settings)
		if err != nil {
			return nil, err
		}
	}
	return app, nil
}

// Exchange issues a session from the independently verified account and character binding.
// Exchange 根据独立验证的账号与角色关联签发会话。
func (a *Application) Exchange(ctx context.Context, credential string, character message.ID) (identity.SessionBearer, time.Time, error) {
	if a == nil || a.sessions == nil {
		return identity.SessionBearer{}, time.Time{}, identity.ErrUnavailable
	}
	return a.sessions.Exchange(ctx, credential, character)
}

// Bind uses the same authority that owns session exchange.
// Bind 使用与会话交换相同的权威。
func (a *Application) Bind(ctx context.Context, token string) (identity.SessionReference, error) {
	if a == nil || a.sessions == nil {
		return identity.SessionReference{}, identity.ErrUnavailable
	}
	return a.sessions.Bind(ctx, token)
}

// AuthorizeSubscription checks subscription policy, not permission to send.
// AuthorizeSubscription 检查订阅策略，不检查发送权限。
func (a *Application) AuthorizeSubscription(ctx context.Context, actor identity.ProtectedActor, route channel.WorldChannelKey) error {
	if a == nil || a.subscribe == nil {
		return identity.ErrUnavailable
	}
	return a.subscribe(ctx, actor, route)
}

// WorldSendEnabled reports whether a transactional send capability was configured.
// WorldSendEnabled 报告是否已配置事务式发送能力。
func (a *Application) WorldSendEnabled() bool { return a != nil && a.send != nil }

// Send uses the sealed reference and the independent transactional send policy.
// Send 使用密封会话引用及独立的事务发送策略。
func (a *Application) Send(ctx context.Context, session identity.SessionReference, cmd send.Command) (send.Result, error) {
	if !a.WorldSendEnabled() || !a.sessions.OwnsReference(session) {
		return send.Result{}, send.ErrDenied
	}
	return a.send.Send(ctx, session, cmd)
}

func absent(value any) bool {
	if value == nil {
		return true
	}
	switch v := reflect.ValueOf(value); v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}
