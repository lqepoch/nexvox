package httpapi

import (
	"context"
	"net/http"
	"time"

	"github.com/lqepoch/nexvox/internal/app/guild"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// GuildMembershipPath accepts membership changes only from a verified game writer.
// GuildMembershipPath 仅接受经过核验的游戏服务写入方提交成员变更。
const GuildMembershipPath = "/v1/tenants/{tenantId}/worlds/{worldId}/guild-channels/{channelId}/membership"

// GuildWriterAuthenticator verifies a service credential and exact Guild assignment.
// GuildWriterAuthenticator 核验服务凭据及确切的公会分配。
type GuildWriterAuthenticator interface {
	AuthenticateGuildWriter(context.Context, string) (guild.Writer, error)
}

// GuildMembershipApplier commits bounded direct membership as its verified writer.
// GuildMembershipApplier 以核验过的写入方身份提交有界的直接成员变更。
type GuildMembershipApplier interface {
	Apply(context.Context, guild.Writer, guild.Delta) (uint64, error)
}

// NewGuildMembershipHandler shares the bounded ingress codec, not Alliance authority.
// NewGuildMembershipHandler 复用有界的入口编解码，不复用联盟授权。
func NewGuildMembershipHandler(auth GuildWriterAuthenticator, apply GuildMembershipApplier, timeout time.Duration, recorder SendDiagnostics) (http.Handler, error) {
	if auth == nil || apply == nil {
		return nil, ErrUnavailable
	}
	bind := func(ctx context.Context, bearer string) (channel.ChannelScope, applyMembership, error) {
		writer, err := auth.AuthenticateGuildWriter(ctx, bearer)
		if err != nil {
			return channel.ChannelScope{}, nil, err
		}
		return writer.Scope, func(ctx context.Context, key channel.RoutingKey, cmd membershipCommand) (uint64, error) {
			delta := guild.Delta{
				Route: key, Group: writer.Group, CommandID: cmd.id, DefinitionRevision: cmd.definition,
				ExpectedMembershipRevision: cmd.expected, Changes: make([]guild.Change, 0, len(cmd.changes)),
			}
			for _, item := range cmd.changes {
				character, err := guild.ParseCharacterID(item.Character)
				if err != nil {
					return 0, ErrInvalidRequest
				}
				delta.Changes = append(delta.Changes, guild.Change{Character: character, Present: *item.Present})
			}
			revision, err := apply.Apply(ctx, writer, delta)
			return revision, membershipError(err, guild.ErrUnavailable, guild.ErrDenied, guild.ErrInvalid, guild.ErrConflict)
		}, nil
	}
	return newMembershipHandler(channel.KindGuild, "guild-channels", bind, timeout, recorder)
}
