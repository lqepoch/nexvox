package devhost

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/localchat"
	"github.com/lqepoch/nexvox/internal/app/send"
	"github.com/lqepoch/nexvox/internal/app/worldmute"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

type worldMuteFixtureJSON struct {
	OperatorBearer string `json:"operatorBearer"`
	OperatorActor  string `json:"operatorActor"`
}

type worldMuteFixture struct {
	digest [32]byte
	actor  message.ID
}

func loadWorldMuteFixture(doc fixtureJSON) (*worldMuteFixture, error) {
	x := doc.WorldMute
	if x == nil {
		return nil, nil
	}
	digest, ok := localCredentialDigest(x.OperatorBearer)
	id, err := message.ParseID(x.OperatorActor)
	if !ok || err != nil || !doc.AllowSend || x.OperatorBearer == doc.Bearer || x.OperatorActor == doc.Actor ||
		doc.Trade != nil && (x.OperatorBearer == doc.Trade.ManagerBearer || x.OperatorActor == doc.Trade.ManagerActor) ||
		doc.Alliance != nil && (x.OperatorBearer == doc.Alliance.WriterBearer || x.OperatorActor == doc.Alliance.ServerID) ||
		doc.Guild != nil && (x.OperatorBearer == doc.Guild.WriterBearer || x.OperatorActor == doc.Guild.ServerID) ||
		doc.OwnBlocks != nil && (x.OperatorBearer == doc.OwnBlocks.PeerBearer || x.OperatorActor == doc.OwnBlocks.PeerID) {
		return nil, errFixture
	}
	return &worldMuteFixture{digest, id}, nil
}

type localWorldModerator struct {
	digest   [32]byte
	operator worldmute.Operator
}

func (a localWorldModerator) AuthenticateWorldModerator(ctx context.Context, raw string) (worldmute.Operator, error) {
	presented := sha256.Sum256([]byte(raw))
	deadline, ok := ctx.Deadline()
	if !ok || ctx.Err() != nil || !a.operator.ExpiresAt.After(deadline) || subtle.ConstantTimeCompare(a.digest[:], presented[:]) != 1 {
		return worldmute.Operator{}, httpapi.ErrUnauthenticated
	}
	return a.operator, nil
}

func (f fixture) configureWorldMute(cfg *localchat.Config, expires time.Time) (http.Handler, error) {
	if f.worldMute == nil {
		return nil, nil
	}
	target, err := message.ParseID(f.actor.Subject)
	if err != nil {
		return nil, err
	}
	owner, err := worldmute.New(worldmute.Config{
		Route: f.scope, Target: target, Operator: f.worldMute.actor, Timeout: cfg.Send.Timeout, Now: cfg.Send.Now,
	})
	if err != nil {
		return nil, err
	}
	// Install before both application paths capture the same existing check.
	// 在两个应用路径捕获现有检查函数之前安装该检查。
	base := cfg.Check
	cfg.Check = func(ctx context.Context, actor send.VerifiedActor, route channel.WorldChannelKey, action authorization.Action) error {
		if err := base(ctx, actor, route, action); err != nil {
			return err
		}
		if action != authorization.Publish || actor != f.actor || route != f.scope {
			return nil
		}
		if err := owner.CheckPublish(ctx, route, target); err != nil {
			if err == worldmute.ErrDenied {
				return authorization.ErrDenied
			}
			return authorization.ErrUnavailable
		}
		return nil
	}
	return httpapi.NewWorldMuteHandler(localWorldModerator{f.worldMute.digest, worldmute.Operator{
		Route: f.scope, ID: f.worldMute.actor, ExpiresAt: expires,
	}}, owner, cfg.Send.Timeout, cfg.Diagnostics)
}
