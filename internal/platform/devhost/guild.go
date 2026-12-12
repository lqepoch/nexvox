package devhost

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/guild"
	"github.com/lqepoch/nexvox/internal/app/localchat"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

// A distinct fixture role uses the same wire shape as the Alliance writer.
// 独立的公会测试角色使用与联盟写入方相同的输入格式。
type guildFixtureJSON allianceFixtureJSON

type guildFixture struct {
	digest     [sha256.Size]byte
	server     string
	epoch      uint64
	definition channel.ChannelDefinition
	group      guild.GroupID
	character  guild.CharacterID
}

func loadGuildFixture(doc fixtureJSON, world channel.WorldChannelKey) (*guildFixture, error) {
	x := doc.Guild
	if x == nil {
		return nil, nil
	}
	digest, valid := localCredentialDigest(x.WriterBearer)
	_, serr := message.ParseID(x.ServerID)
	group, gerr := guild.ParseGroupID(x.GroupID)
	character, cerr := guild.ParseCharacterID(x.CharacterID)
	scope, sok := channel.NewWorldScope(world.Tenant(), world.World())
	key, kok := channel.NewRoutingKey(channel.KindGuild, scope, world.Channel())
	def, dok := channel.NewChannelDefinition(key, 1, channel.ChannelActive)
	if !valid || serr != nil || gerr != nil || cerr != nil || !sok || !kok || !dok ||
		x.WriterBearer == doc.Bearer || x.ServerID == doc.Actor || x.WriterEpoch == 0 || !doc.AllowSubscribe ||
		doc.Trade != nil && (x.WriterBearer == doc.Trade.ManagerBearer || x.ServerID == doc.Trade.ManagerActor) ||
		doc.Alliance != nil && (x.WriterBearer == doc.Alliance.WriterBearer || x.ServerID == doc.Alliance.ServerID) {
		return nil, errFixture
	}
	return &guildFixture{digest, x.ServerID, x.WriterEpoch, def, group, character}, nil
}

type localGuildWriter struct {
	fixture *guildFixture
	expires time.Time
}

func (w localGuildWriter) AuthenticateGuildWriter(ctx context.Context, token string) (guild.Writer, error) {
	digest := sha256.Sum256([]byte(token))
	end, bounded := ctx.Deadline()
	f := w.fixture
	if f == nil || ctx.Err() != nil || !bounded || !w.expires.After(end) || subtle.ConstantTimeCompare(digest[:], f.digest[:]) != 1 {
		return guild.Writer{}, httpapi.ErrUnauthenticated
	}
	return guild.Writer{ServerID: f.server, Scope: f.definition.Key().Scope(), Group: f.group, Epoch: f.epoch, ExpiresAt: w.expires}, nil
}

func (f fixture) configureGuild(cfg *localchat.Config, expires time.Time) (http.Handler, error) {
	x := f.guild
	if x == nil {
		return nil, nil
	}
	owner, err := guild.New(guild.Config{
		Definition: x.definition, Group: x.group, WriterServerID: x.server, WriterEpoch: x.epoch,
		Account: f.actor.Subject, Character: x.character, AllowSubscribe: f.canSubscribe,
		MaxChanges: 32, MaxMembers: 128, MaxReceipts: 128, Timeout: cfg.Send.Timeout, Now: cfg.Send.Now,
	})
	if err != nil {
		return nil, err
	}
	scope := x.definition.Key().Scope()
	cfg.AuthorizeGuildSubscribe = func(ctx context.Context, subject centrifuge.Subject, key channel.RoutingKey) error {
		if subject.TenantID != scope.Tenant().String() {
			return authorization.ErrDenied
		}
		return owner.Authorize(ctx, guild.Player{Scope: scope, Account: subject.UserID, ExpiresAt: subject.ExpiresAt}, key, authorization.Subscribe)
	}
	return httpapi.NewGuildMembershipHandler(localGuildWriter{x, expires}, owner, cfg.Send.Timeout, cfg.Diagnostics)
}
