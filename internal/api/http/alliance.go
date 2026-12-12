package httpapi

import (
	"context"
	"net/http"
	"time"

	"github.com/lqepoch/nexvox/internal/app/alliance"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// AllianceMembershipPath is the service-only route for direct group membership.
// AllianceMembershipPath 是仅游戏服务可使用的直接联盟成员路由。
const AllianceMembershipPath = "/v1/tenants/{tenantId}/worlds/{worldId}/alliance-channels/{channelId}/membership"

// AllianceWriterAuthenticator resolves a verified game server and its assignment.
// AllianceWriterAuthenticator 解析经过验证的游戏服务器及其分配。
type AllianceWriterAuthenticator interface {
	AuthenticateAllianceWriter(context.Context, string) (alliance.Writer, error)
}

// AllianceMembershipApplier atomically applies membership as the verified writer.
// AllianceMembershipApplier 以核验过的写入方身份原子更新成员关系。
type AllianceMembershipApplier interface {
	Apply(context.Context, alliance.Writer, alliance.Delta) (uint64, error)
}

// NewAllianceMembershipHandler binds one writer authority to one membership owner.
// NewAllianceMembershipHandler 将一个写入方权威服务绑定到一个成员状态所有者。
func NewAllianceMembershipHandler(auth AllianceWriterAuthenticator, apply AllianceMembershipApplier, timeout time.Duration, recorder SendDiagnostics) (http.Handler, error) {
	if auth == nil || apply == nil {
		return nil, ErrUnavailable
	}
	bind := func(ctx context.Context, bearer string) (channel.ChannelScope, applyMembership, error) {
		writer, err := auth.AuthenticateAllianceWriter(ctx, bearer)
		if err != nil {
			return channel.ChannelScope{}, nil, err
		}
		return writer.Scope, func(ctx context.Context, key channel.RoutingKey, cmd membershipCommand) (uint64, error) {
			delta := alliance.Delta{
				Route: key, Group: writer.Group, CommandID: cmd.id, DefinitionRevision: cmd.definition,
				ExpectedMembershipRevision: cmd.expected, Changes: make([]alliance.Change, 0, len(cmd.changes)),
			}
			for _, item := range cmd.changes {
				character, err := alliance.ParseCharacterID(item.Character)
				if err != nil {
					return 0, ErrInvalidRequest
				}
				delta.Changes = append(delta.Changes, alliance.Change{Character: character, Present: *item.Present})
			}
			revision, err := apply.Apply(ctx, writer, delta)
			return revision, membershipError(err, alliance.ErrUnavailable, alliance.ErrDenied, alliance.ErrInvalid, alliance.ErrConflict)
		}, nil
	}
	return newMembershipHandler(channel.KindAlliance, "alliance-channels", bind, timeout, recorder)
}
