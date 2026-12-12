package devhost

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"net/http"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/localchat"
	"github.com/lqepoch/nexvox/internal/app/party"
	"github.com/lqepoch/nexvox/internal/app/raid"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

type smallGroupFixture struct {
	digest     [sha256.Size]byte
	server     string
	epoch      uint64
	definition channel.ChannelDefinition
	group      string
	character  party.CharacterID
}

func loadSmallGroups(doc fixtureJSON, world channel.WorldChannelKey) (p, r *smallGroupFixture, err error) {
	if doc.Party == nil && doc.Raid == nil {
		return nil, nil, nil
	}
	// New roles may not share any fixture bearer or authority identity.
	// 新角色不得复用其他任何测试角色的凭据或权威身份。
	type role struct{ bearer, actor string }
	roles := []role{{doc.Bearer, doc.Actor}}
	if x := doc.Trade; x != nil {
		roles = append(roles, role{x.ManagerBearer, x.ManagerActor})
	}
	if x := doc.Alliance; x != nil {
		roles = append(roles, role{x.WriterBearer, x.ServerID})
	}
	if x := doc.Guild; x != nil {
		roles = append(roles, role{x.WriterBearer, x.ServerID})
	}
	if x := doc.OwnBlocks; x != nil {
		roles = append(roles, role{x.PeerBearer, x.PeerID})
	}
	if x := doc.WorldMute; x != nil {
		roles = append(roles, role{x.OperatorBearer, x.OperatorActor})
	}
	load := func(kind channel.ChannelKind, x *allianceFixtureJSON) (*smallGroupFixture, error) {
		if x == nil {
			return nil, nil
		}
		digest, valid := localCredentialDigest(x.WriterBearer)
		_, serverErr := message.ParseID(x.ServerID)
		_, groupErr := message.ParseID(x.GroupID)
		character, characterErr := party.ParseCharacterID(x.CharacterID)
		scope, scopeOK := channel.NewWorldScope(world.Tenant(), world.World())
		key, keyOK := channel.NewRoutingKey(kind, scope, world.Channel())
		definition, defOK := channel.NewChannelDefinition(key, 1, channel.ChannelActive)
		if !valid || errors.Join(serverErr, groupErr, characterErr) != nil || x.WriterEpoch == 0 ||
			!scopeOK || !keyOK || !defOK || !doc.AllowSubscribe {
			return nil, errFixture
		}
		for _, other := range roles {
			if x.WriterBearer == other.bearer || x.ServerID == other.actor {
				return nil, errFixture
			}
		}
		roles = append(roles, role{x.WriterBearer, x.ServerID})
		return &smallGroupFixture{digest, x.ServerID, x.WriterEpoch, definition, x.GroupID, character}, nil
	}
	p, err = load(channel.KindParty, doc.Party)
	if err != nil {
		return nil, nil, err
	}
	r, err = load(channel.KindRaid, doc.Raid)
	if err != nil {
		return nil, nil, err
	}
	return p, r, nil
}

func (f smallGroupFixture) verify(ctx context.Context, raw string, expires time.Time) bool {
	digest := sha256.Sum256([]byte(raw))
	end, bounded := ctx.Deadline()
	return ctx.Err() == nil && bounded && expires.After(end) && subtle.ConstantTimeCompare(digest[:], f.digest[:]) == 1
}

func smallGroupSubscribe(scope channel.ChannelScope, check func(context.Context, party.Player, channel.RoutingKey, authorization.Action) error) centrifuge.AuthorizeTypedSubscribe {
	return func(ctx context.Context, subject centrifuge.Subject, key channel.RoutingKey) error {
		if subject.TenantID != scope.Tenant().String() {
			return authorization.ErrDenied
		}
		return check(ctx, party.Player{Scope: scope, Account: subject.UserID, ExpiresAt: subject.ExpiresAt}, key, authorization.Subscribe)
	}
}

func (f fixture) configureParty(cfg *localchat.Config, expires time.Time) (http.Handler, error) {
	x := f.party
	if x == nil {
		return nil, nil
	}
	group, err := party.ParseGroupID(x.group)
	if err != nil {
		return nil, err
	}
	owner, err := party.New(party.Config{
		Definition: x.definition, Group: group, WriterServerID: x.server, WriterEpoch: x.epoch,
		Account: f.actor.Subject, Character: x.character, AllowSubscribe: f.canSubscribe,
		MaxChanges: 32, MaxMembers: 128, MaxReceipts: 128, Timeout: cfg.Send.Timeout, Now: cfg.Send.Now,
	})
	if err != nil {
		return nil, err
	}
	scope := x.definition.Key().Scope()
	cfg.AuthorizePartySubscribe = smallGroupSubscribe(scope, owner.Authorize)
	return httpapi.NewPartyMembershipHandler(func(ctx context.Context, token string) (party.Writer, error) {
		if !x.verify(ctx, token, expires) {
			return party.Writer{}, httpapi.ErrUnauthenticated
		}
		return party.Writer{ServerID: x.server, Scope: scope, Group: group, Epoch: x.epoch, ExpiresAt: expires}, nil
	}, owner, cfg.Send.Timeout, cfg.Diagnostics)
}

func (f fixture) configureRaid(cfg *localchat.Config, expires time.Time) (http.Handler, error) {
	x := f.raid
	if x == nil {
		return nil, nil
	}
	group, err := raid.ParseGroupID(x.group)
	if err != nil {
		return nil, err
	}
	owner, err := raid.New(raid.Config{
		Definition: x.definition, Group: group, WriterServerID: x.server, WriterEpoch: x.epoch,
		Account: f.actor.Subject, Character: x.character, AllowSubscribe: f.canSubscribe,
		MaxChanges: 32, MaxMembers: 128, MaxReceipts: 128, Timeout: cfg.Send.Timeout, Now: cfg.Send.Now,
	})
	if err != nil {
		return nil, err
	}
	scope := x.definition.Key().Scope()
	cfg.AuthorizeRaidSubscribe = smallGroupSubscribe(scope, owner.Authorize)
	return httpapi.NewRaidMembershipHandler(func(ctx context.Context, token string) (raid.Writer, error) {
		if !x.verify(ctx, token, expires) {
			return raid.Writer{}, httpapi.ErrUnauthenticated
		}
		return raid.Writer{ServerID: x.server, Scope: scope, Group: group, Epoch: x.epoch, ExpiresAt: expires}, nil
	}, owner, cfg.Send.Timeout, cfg.Diagnostics)
}
