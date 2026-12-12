package devhost

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/alliance"
	"github.com/lqepoch/nexvox/internal/app/localchat"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

type allianceFixtureJSON struct {
	WriterBearer string `json:"writerBearer"`
	ServerID     string `json:"serverId"`
	WriterEpoch  uint64 `json:"writerEpoch"`
	GroupID      string `json:"groupId"`
	CharacterID  string `json:"characterId"`
}

type allianceFixture struct {
	digest     [sha256.Size]byte
	server     string
	epoch      uint64
	definition channel.ChannelDefinition
	group      alliance.GroupID
	character  alliance.CharacterID
}

func loadAllianceFixture(doc fixtureJSON, world channel.WorldChannelKey) (*allianceFixture, error) {
	x := doc.Alliance
	if x == nil {
		return nil, nil
	}
	digest, valid := localCredentialDigest(x.WriterBearer)
	_, serr := message.ParseID(x.ServerID)
	group, gerr := alliance.ParseGroupID(x.GroupID)
	character, cerr := alliance.ParseCharacterID(x.CharacterID)
	scope, sok := channel.NewWorldScope(world.Tenant(), world.World())
	key, kok := channel.NewRoutingKey(channel.KindAlliance, scope, world.Channel())
	def, dok := channel.NewChannelDefinition(key, 1, channel.ChannelActive)
	if !valid || serr != nil || gerr != nil || cerr != nil || !sok || !kok || !dok ||
		x.WriterBearer == doc.Bearer || x.ServerID == doc.Actor || x.WriterEpoch == 0 || !doc.AllowSubscribe ||
		doc.Trade != nil && (x.WriterBearer == doc.Trade.ManagerBearer || x.ServerID == doc.Trade.ManagerActor) {
		return nil, errFixture
	}
	return &allianceFixture{digest, x.ServerID, x.WriterEpoch, def, group, character}, nil
}

type localAllianceWriter struct {
	fixture *allianceFixture
	expires time.Time
}

func (w localAllianceWriter) AuthenticateAllianceWriter(ctx context.Context, token string) (alliance.Writer, error) {
	digest := sha256.Sum256([]byte(token))
	end, bounded := ctx.Deadline()
	f := w.fixture
	if f == nil || ctx.Err() != nil || !bounded || !w.expires.After(end) || subtle.ConstantTimeCompare(digest[:], f.digest[:]) != 1 {
		return alliance.Writer{}, httpapi.ErrUnauthenticated
	}
	return alliance.Writer{ServerID: f.server, Scope: f.definition.Key().Scope(), Group: f.group, Epoch: f.epoch, ExpiresAt: w.expires}, nil
}

func (f fixture) configureAlliance(cfg *localchat.Config, expires time.Time) (http.Handler, error) {
	x := f.alliance
	if x == nil {
		return nil, nil
	}
	owner, err := alliance.New(alliance.Config{
		Definition: x.definition, Group: x.group, WriterServerID: x.server, WriterEpoch: x.epoch,
		Account: f.actor.Subject, Character: x.character, AllowSubscribe: f.canSubscribe,
		MaxChanges: 32, MaxMembers: 128, MaxReceipts: 128, Timeout: cfg.Send.Timeout, Now: cfg.Send.Now,
	})
	if err != nil {
		return nil, err
	}
	scope := x.definition.Key().Scope()
	cfg.AuthorizeAllianceSubscribe = func(ctx context.Context, subject centrifuge.Subject, key channel.RoutingKey) error {
		if subject.TenantID != scope.Tenant().String() {
			return authorization.ErrDenied
		}
		return owner.Authorize(ctx, alliance.Player{Scope: scope, Account: subject.UserID, ExpiresAt: subject.ExpiresAt}, key, authorization.Subscribe)
	}
	return httpapi.NewAllianceMembershipHandler(localAllianceWriter{x, expires}, owner, cfg.Send.Timeout, cfg.Diagnostics)
}
