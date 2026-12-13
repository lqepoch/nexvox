package send

import (
	"context"
	"errors"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// ProtectedAuthorizer checks send-specific channel policy for the complete server-verified actor.
// ProtectedAuthorizer 对完整的已验证服务端主体执行频道发送策略。
type ProtectedAuthorizer func(context.Context, identity.ProtectedActor, channel.WorldChannelKey) error

// ProtectedAppender commits under the supplied session state in the same storage transaction.
// ProtectedAppender 在同一存储事务内校验所给会话状态并提交。
type ProtectedAppender interface {
	AppendProtected(context.Context, identity.WorldSendSession, channel.WorldChannelKey, string, message.Envelope) (CommitReceipt, error)
}

// ProtectedService reuses the World send use case without dropping protected session facts.
// ProtectedService 复用世界频道发送用例，不丢弃受保护会话事实。
type ProtectedService struct {
	policy ProtectedAuthorizer
	store  ProtectedAppender
	cfg    Config
}

// NewProtected requires both a send-specific policy and a transactional storage owner.
// NewProtected 要求独立发送策略和事务存储所有者。
func NewProtected(policy ProtectedAuthorizer, store ProtectedAppender, cfg Config) (*ProtectedService, error) {
	if policy == nil || store == nil || cfg.Now == nil || cfg.NewID == nil || cfg.Timeout <= 0 || cfg.Timeout > maxTimeout {
		return nil, ErrInvalid
	}
	return &ProtectedService{policy: policy, store: store, cfg: cfg}, nil
}

// Send checks the current sealed session, then reuses the scoped validation and encoding.
// Send 校验当前密封会话，再复用限定范围的校验及编码。
func (s *ProtectedService) Send(ctx context.Context, ref identity.SessionReference, cmd Command) (Result, error) {
	if ctx == nil || s == nil {
		return Result{}, ErrInvalid
	}
	bounded, cancel := context.WithTimeout(ctx, s.cfg.Timeout)
	defer cancel()
	session, err := ref.WorldSendFence(bounded, cmd.Route)
	if errors.Is(err, identity.ErrUnauthenticated) {
		return Result{}, ErrDenied
	}
	if err != nil {
		return Result{}, ErrUnavailable
	}
	_, row, deadline, valid := session.StorageSnapshot()
	if !valid {
		return Result{}, ErrDenied
	}
	active, stop := context.WithDeadline(bounded, deadline)
	defer stop()
	a := scopedProtectedSend{session: session, actor: row.Actor, policy: s.policy, store: s.store}
	shared := &Service{authorize: a, append: a, config: s.cfg, protected: true}
	return shared.Send(active, VerifiedActor{Tenant: row.Actor.Tenant, Subject: row.Actor.Account.String()}, cmd)
}

type scopedProtectedSend struct {
	session identity.WorldSendSession
	actor   identity.ProtectedActor
	policy  ProtectedAuthorizer
	store   ProtectedAppender
}

func (s scopedProtectedSend) AuthorizeSend(ctx context.Context, actor VerifiedActor, route channel.WorldChannelKey) error {
	if actor.Tenant != s.actor.Tenant || actor.Subject != s.actor.Account.String() || route.World() != s.actor.World {
		return ErrDenied
	}
	return s.policy(ctx, s.actor, route)
}

func (s scopedProtectedSend) Append(ctx context.Context, route channel.WorldChannelKey, actor, key string, envelope message.Envelope) (CommitReceipt, error) {
	if actor != s.actor.Account.String() || route.Tenant() != s.actor.Tenant || route.World() != s.actor.World {
		return CommitReceipt{}, ErrDenied
	}
	return s.store.AppendProtected(ctx, s.session, route, key, envelope)
}
