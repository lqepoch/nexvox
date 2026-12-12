package devhost

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/localchat"
	"github.com/lqepoch/nexvox/internal/app/locationassignment"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/realtime/centrifuge"
	"github.com/lqepoch/nexvox/internal/service/authorization"
)

type locationFixtureJSON struct {
	WriterBearer   string   `json:"writerBearer"`
	ServerID       string   `json:"serverId"`
	WriterEpoch    uint64   `json:"writerEpoch"`
	CharacterID    string   `json:"characterId"`
	DestinationIDs []string `json:"destinationIds"`
}

type locationFixtureWriter struct {
	digest    [sha256.Size]byte
	authority locationassignment.Authority
}

type locationFixture struct {
	scope           channel.ChannelScope
	character       message.ID
	mapWriter       *locationFixtureWriter
	proximityWriter *locationFixtureWriter
}

func loadLocationFixture(doc fixtureJSON, world channel.WorldChannelKey) (*locationFixture, error) {
	if doc.Map == nil && doc.Proximity == nil {
		return nil, nil
	}
	if !doc.AllowSubscribe {
		return nil, errFixture
	}
	scope, ok := channel.NewWorldScope(world.Tenant(), world.World())
	if !ok {
		return nil, errFixture
	}
	// Location authorities cannot reuse a credential or identity from another role.
	// 位置权威不得复用其他角色的凭据或身份。
	type role struct{ bearer, id string }
	seen := []role{{doc.Bearer, doc.Actor}}
	if x := doc.Trade; x != nil {
		seen = append(seen, role{x.ManagerBearer, x.ManagerActor})
	}
	if x := doc.Alliance; x != nil {
		seen = append(seen, role{x.WriterBearer, x.ServerID})
	}
	if x := doc.Guild; x != nil {
		seen = append(seen, role{x.WriterBearer, x.ServerID})
	}
	if x := doc.Party; x != nil {
		seen = append(seen, role{x.WriterBearer, x.ServerID})
	}
	if x := doc.Raid; x != nil {
		seen = append(seen, role{x.WriterBearer, x.ServerID})
	}
	if x := doc.OwnBlocks; x != nil {
		seen = append(seen, role{x.PeerBearer, x.PeerID})
	}
	if x := doc.WorldMute; x != nil {
		seen = append(seen, role{x.OperatorBearer, x.OperatorActor})
	}
	out := &locationFixture{scope: scope}
	for _, set := range []struct {
		kind channel.ChannelKind
		json *locationFixtureJSON
		dest **locationFixtureWriter
	}{
		{channel.KindMap, doc.Map, &out.mapWriter},
		{channel.KindProximity, doc.Proximity, &out.proximityWriter},
	} {
		x := set.json
		if x == nil {
			continue
		}
		digest, valid := localCredentialDigest(x.WriterBearer)
		_, writerErr := message.ParseID(x.ServerID)
		character, charErr := message.ParseID(x.CharacterID)
		if !valid || writerErr != nil || charErr != nil || x.WriterEpoch == 0 ||
			len(x.DestinationIDs) < 1 || len(x.DestinationIDs) > 64 ||
			(out.character != (message.ID{}) && out.character != character) {
			return nil, errFixture
		}
		for _, other := range seen {
			if x.WriterBearer == other.bearer || x.ServerID == other.id {
				return nil, errFixture
			}
		}
		seen = append(seen, role{x.WriterBearer, x.ServerID})
		routes := make([]channel.RoutingKey, 0, len(x.DestinationIDs))
		unique := make(map[channel.RoutingKey]struct{})
		for _, raw := range x.DestinationIDs {
			id, err := channel.ParseChannelID(raw)
			key, ok := channel.NewRoutingKey(set.kind, scope, id)
			if _, dup := unique[key]; err != nil || !ok || dup {
				return nil, errFixture
			}
			unique[key] = struct{}{}
			routes = append(routes, key)
		}
		*set.dest = &locationFixtureWriter{digest, locationassignment.Authority{
			ServerID: x.ServerID, Epoch: x.WriterEpoch, Destinations: routes,
		}}
		out.character = character
	}
	return out, nil
}

func (f fixture) configureLocation(cfg *localchat.Config, expires time.Time) (http.Handler, http.Handler, error) {
	x := f.location
	if x == nil {
		return nil, nil, nil
	}
	authorityConfig := locationassignment.Config{
		Scope: x.scope, Account: f.actor.Subject, Character: x.character,
		MaxReceipts: 128, Timeout: cfg.Send.Timeout, Now: cfg.Send.Now,
	}
	if x.mapWriter != nil {
		authorityConfig.Map = x.mapWriter.authority
	}
	if x.proximityWriter != nil {
		authorityConfig.Proximity = x.proximityWriter.authority
	}
	owner, err := locationassignment.New(authorityConfig)
	if err != nil {
		return nil, nil, err
	}
	subscribe := func(ctx context.Context, subject centrifuge.Subject, key channel.RoutingKey) error {
		if subject.TenantID != x.scope.Tenant().String() {
			return authorization.ErrDenied
		}
		return owner.AuthorizeSubscribe(ctx, locationassignment.Player{Scope: x.scope, Account: subject.UserID, ExpiresAt: subject.ExpiresAt}, key)
	}
	newHandler := func(kind channel.ChannelKind, verifier *locationFixtureWriter) (http.Handler, error) {
		authenticate := func(ctx context.Context, raw string) (locationassignment.Writer, error) {
			digest := sha256.Sum256([]byte(raw))
			deadline, bounded := ctx.Deadline()
			if ctx.Err() != nil || !bounded || !expires.After(deadline) || subtle.ConstantTimeCompare(digest[:], verifier.digest[:]) != 1 {
				return locationassignment.Writer{}, httpapi.ErrUnauthenticated
			}
			return locationassignment.Writer{Kind: kind, ServerID: verifier.authority.ServerID, Scope: x.scope,
				Epoch: verifier.authority.Epoch, ExpiresAt: expires}, nil
		}
		return httpapi.NewLocationAssignmentHandler(kind, authenticate, owner, cfg.Send.Timeout, cfg.Diagnostics)
	}
	var mapHTTP, proximityHTTP http.Handler
	if x.mapWriter != nil {
		cfg.AuthorizeMapSubscribe = subscribe
		mapHTTP, err = newHandler(channel.KindMap, x.mapWriter)
		if err != nil {
			return nil, nil, err
		}
	}
	if x.proximityWriter != nil {
		cfg.AuthorizeProximitySubscribe = subscribe
		proximityHTTP, err = newHandler(channel.KindProximity, x.proximityWriter)
	}
	return mapHTTP, proximityHTTP, err
}
