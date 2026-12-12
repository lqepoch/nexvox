package httpapi

import (
	"context"
	"net/http"
	"time"

	"github.com/lqepoch/nexvox/internal/app/party"
	"github.com/lqepoch/nexvox/internal/app/raid"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

// PartyMembershipPath and RaidMembershipPath bind distinct exact membership scopes.
// PartyMembershipPath 与 RaidMembershipPath 绑定各自确切的成员关系作用域。
const (
	PartyMembershipPath = "/v1/tenants/{tenantId}/worlds/{worldId}/party-channels/{channelId}/membership"
	RaidMembershipPath  = "/v1/tenants/{tenantId}/worlds/{worldId}/raid-channels/{channelId}/membership"
)

type smallGroupApply func(context.Context, channel.RoutingKey, membershipCommand, []party.Change) (uint64, error)
type smallGroupBind func(context.Context, string) (channel.ChannelScope, smallGroupApply, error)

func newSmallGroupMembership(kind channel.ChannelKind, resource string, bind smallGroupBind, timeout time.Duration, log SendDiagnostics) (http.Handler, error) {
	return newMembershipHandler(kind, resource, func(ctx context.Context, token string) (channel.ChannelScope, applyMembership, error) {
		scope, apply, err := bind(ctx, token)
		if err != nil {
			return channel.ChannelScope{}, nil, err
		}
		if apply == nil {
			return channel.ChannelScope{}, nil, ErrUnavailable
		}
		return scope, func(ctx context.Context, key channel.RoutingKey, cmd membershipCommand) (uint64, error) {
			changes := make([]party.Change, 0, len(cmd.changes))
			for _, item := range cmd.changes {
				id, err := party.ParseCharacterID(item.Character)
				if err != nil {
					return 0, ErrInvalidRequest
				}
				changes = append(changes, party.Change{Character: id, Present: *item.Present})
			}
			return apply(ctx, key, cmd, changes)
		}, nil
	}, timeout, log)
}

// NewPartyMembershipHandler uses the shared codec with Party authority only.
// NewPartyMembershipHandler 复用编解码器但仅使用组队授权。
func NewPartyMembershipHandler(auth func(context.Context, string) (party.Writer, error), owner *party.Service, timeout time.Duration, log SendDiagnostics) (http.Handler, error) {
	if auth == nil || owner == nil {
		return nil, ErrUnavailable
	}
	return newSmallGroupMembership(channel.KindParty, "party-channels", func(ctx context.Context, token string) (channel.ChannelScope, smallGroupApply, error) {
		writer, err := auth(ctx, token)
		if err != nil {
			return channel.ChannelScope{}, nil, err
		}
		return writer.Scope, func(ctx context.Context, key channel.RoutingKey, cmd membershipCommand, changes []party.Change) (uint64, error) {
			n, err := owner.Apply(ctx, writer, party.Delta{
				Route: key, Group: writer.Group, CommandID: cmd.id, DefinitionRevision: cmd.definition,
				ExpectedMembershipRevision: cmd.expected, Changes: changes,
			})
			return n, membershipError(err, party.ErrUnavailable, party.ErrDenied, party.ErrInvalid, party.ErrConflict)
		}, nil
	}, timeout, log)
}

// NewRaidMembershipHandler uses the shared codec with Raid authority only.
// NewRaidMembershipHandler 复用编解码器但仅使用团队授权。
func NewRaidMembershipHandler(auth func(context.Context, string) (raid.Writer, error), owner *raid.Service, timeout time.Duration, log SendDiagnostics) (http.Handler, error) {
	if auth == nil || owner == nil {
		return nil, ErrUnavailable
	}
	return newSmallGroupMembership(channel.KindRaid, "raid-channels", func(ctx context.Context, token string) (channel.ChannelScope, smallGroupApply, error) {
		writer, err := auth(ctx, token)
		if err != nil {
			return channel.ChannelScope{}, nil, err
		}
		return writer.Scope, func(ctx context.Context, key channel.RoutingKey, cmd membershipCommand, changes []party.Change) (uint64, error) {
			n, err := owner.Apply(ctx, writer, raid.Delta{
				Route: key, Group: writer.Group, CommandID: cmd.id, DefinitionRevision: cmd.definition,
				ExpectedMembershipRevision: cmd.expected, Changes: changes,
			})
			return n, membershipError(err, raid.ErrUnavailable, raid.ErrDenied, raid.ErrInvalid, raid.ErrConflict)
		}, nil
	}, timeout, log)
}
