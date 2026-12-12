package devhost

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"time"

	httpapi "github.com/lqepoch/nexvox/internal/api/http"
	"github.com/lqepoch/nexvox/internal/app/localchat"
	"github.com/lqepoch/nexvox/internal/app/sessionregistry"
	"github.com/lqepoch/nexvox/internal/domain/session"
	"github.com/lqepoch/nexvox/internal/infrastructure/memory"
	"github.com/lqepoch/nexvox/internal/service/moderation"
)

type ownBlocksFixtureJSON struct {
	PeerBearer string `json:"peerBearer"`
	PeerID     string `json:"peerId"`
}

type ownBlocksFixture struct {
	peerDigest [sha256.Size]byte
	peerID     moderation.SubjectID
}

func loadOwnBlocksFixture(doc fixtureJSON) (*ownBlocksFixture, error) {
	x := doc.OwnBlocks
	if x == nil {
		return nil, nil
	}
	digest, valid := localCredentialDigest(x.PeerBearer)
	id, err := moderation.ParseSubjectID(x.PeerID)
	if !valid || err != nil || x.PeerBearer == doc.Bearer || x.PeerID == doc.Actor ||
		doc.Trade != nil && (x.PeerBearer == doc.Trade.ManagerBearer || x.PeerID == doc.Trade.ManagerActor) ||
		doc.Alliance != nil && (x.PeerBearer == doc.Alliance.WriterBearer || x.PeerID == doc.Alliance.ServerID) ||
		doc.Guild != nil && (x.PeerBearer == doc.Guild.WriterBearer || x.PeerID == doc.Guild.ServerID) {
		return nil, errFixture
	}
	return &ownBlocksFixture{digest, id}, nil
}

type localBlockSettings struct {
	owner    *memory.LocalOwnBlocks[sessionregistry.Principal]
	accounts [2]moderation.Principal
	digests  [2][sha256.Size]byte
	expires  time.Time
}

func (f fixture) configureOwnBlocks(ctx context.Context, cfg localchat.Config, expires time.Time) (http.Handler, error) {
	x := f.ownBlocks
	if x == nil {
		return nil, nil
	}
	tenant := f.actor.Tenant
	first, firstErr := sessionregistry.NewPrincipal(tenant, f.actor.Subject)
	second, secondErr := sessionregistry.NewPrincipal(tenant, x.peerID.String())
	firstID, idErr := moderation.ParseSubjectID(f.actor.Subject)
	if firstErr != nil || secondErr != nil || idErr != nil {
		return nil, errFixture
	}
	var auditKey [32]byte
	if _, err := rand.Read(auditKey[:]); err != nil {
		return nil, errRuntime
	}
	owner, err := memory.NewAuditedModeration[sessionregistry.Principal](128, moderation.AuditConfig{
		Key: auditKey, Timeout: cfg.Send.Timeout, MaxMute: time.Minute,
	})
	if err != nil {
		return nil, errRuntime
	}
	init, cancel := context.WithTimeout(ctx, cfg.Send.Timeout)
	defer cancel()
	settings, err := owner.EnableLocalOwnBlocks(init, [2]memory.LocalBlockAccount[sessionregistry.Principal]{{Principal: first}, {Principal: second}})
	if err != nil {
		return nil, errRuntime
	}
	edge := localBlockSettings{
		owner: settings, digests: [2][sha256.Size]byte{f.digest, x.peerDigest}, expires: expires,
		accounts: [2]moderation.Principal{{Tenant: tenant, Subject: firstID}, {Tenant: tenant, Subject: x.peerID}},
	}
	return httpapi.NewOwnBlocksHandler(edge, edge, cfg.Send.Timeout, cfg.Diagnostics)
}

func (h localBlockSettings) AuthenticateOwnBlocks(ctx context.Context, token string) (httpapi.OwnBlocksActor, error) {
	end, bounded := ctx.Deadline()
	if ctx.Err() != nil || !bounded || !h.expires.After(end) {
		return httpapi.OwnBlocksActor{}, httpapi.ErrUnauthenticated
	}
	digest := sha256.Sum256([]byte(token))
	left := subtle.ConstantTimeCompare(digest[:], h.digests[0][:])
	right := subtle.ConstantTimeCompare(digest[:], h.digests[1][:])
	if left+right != 1 {
		return httpapi.OwnBlocksActor{}, httpapi.ErrUnauthenticated
	}
	// Generation is fixed when these local credentials are provisioned.
	// 这些本地凭据配置时固定会话代次。
	return httpapi.OwnBlocksActor{Principal: h.accounts[right], Generation: 1, ExpiresAt: h.expires}, nil
}

func (h localBlockSettings) ListOwnBlocks(ctx context.Context, actor httpapi.OwnBlocksActor) ([]httpapi.OwnBlock, error) {
	list, err := h.owner.List(ctx, blockOwnerCredential(actor))
	if err != nil {
		return nil, err
	}
	out := make([]httpapi.OwnBlock, 0, len(list))
	for _, item := range list {
		out = append(out, httpapi.OwnBlock{PeerID: item.Peer.String(), Revision: item.Revision})
	}
	return out, nil
}

func (h localBlockSettings) ApplyOwnBlock(ctx context.Context, actor httpapi.OwnBlocksActor, peer moderation.Principal, cmd moderation.AuditedCommand) (uint64, error) {
	return h.owner.Apply(ctx, blockOwnerCredential(actor), peer, cmd)
}

func blockOwnerCredential(a httpapi.OwnBlocksActor) memory.LocalBlockCredential {
	return memory.LocalBlockCredential{Actor: a.Principal, Generation: session.Generation(a.Generation), ExpiresAt: a.ExpiresAt}
}
