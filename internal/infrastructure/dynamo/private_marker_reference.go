package dynamo

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"strconv"
	"time"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/privatepolicy"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

const (
	privateMarkerMaxAge = 10 * time.Second
	privateMarkerBytes  = 24 + 32
	privateMarkerAAD    = "nexvox-owned-private-marker-v1"
)

// OwnedPrivateMarkerReferences gives one owned runtime short-lived, opaque self-read references.
// OwnedPrivateMarkerReferences 为单个自有运行时提供短时、不透明的个人阅读引用。
type OwnedPrivateMarkerReferences struct {
	route  *AuthoritativePrivateRoute
	cipher cipher.AEAD
}

// NewOwnedPrivateMarkerReferences creates a fresh nonpersistent key scoped to this runtime.
// NewOwnedPrivateMarkerReferences 为此运行时生成新的非持久化专用密钥。
func NewOwnedPrivateMarkerReferences(route *AuthoritativePrivateRoute) (*OwnedPrivateMarkerReferences, error) {
	if route == nil {
		return nil, privatemessage.ErrInvalid
	}
	var key [32]byte
	rand.Read(key[:])
	block, err := aes.NewCipher(key[:])
	clear(key[:])
	if err != nil {
		return nil, privatemessage.ErrUnconfirmed
	}
	envelope, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, privatemessage.ErrUnconfirmed
	}
	return &OwnedPrivateMarkerReferences{route: route, cipher: envelope}, nil
}

func privateReadReferenceDigest(p privateVerifiedHistory, body string) []byte {
	facts, seen := p.facts, p.mostRecent
	first, second := p.request.pair.Participants()
	number := func(x uint64) string { return strconv.FormatUint(x, 10) }
	sum := hash(privateMarkerAAD, string(p.request.digest[:]), p.request.issued.Issuer.String(), p.request.issued.Audience.String(),
		p.request.pair.Tenant().String(), p.request.viewer.Account(), first.Account(), second.Account(),
		facts.epoch.first.String(), facts.epoch.second.String(), p.request.peerRef.String(), facts.peer.alias.incarnation.String(),
		number(facts.peer.alias.revision), number(facts.peer.account.revision), number(facts.viewer.revision),
		facts.anchor.tag.String(), number(facts.anchor.revision), p.request.issued.Actor.Character.String(),
		p.request.issued.Actor.World.String(), p.request.issued.ExpiresAt.UTC().Format(time.RFC3339Nano),
		number(uint64(p.request.issued.Actor.Generation)), number(p.request.issued.Actor.Revision),
		number(facts.grantRevision), number(seen.blocks[0]), number(seen.blocks[1]), facts.locator.String(),
		seen.pointer.messageID.String(), seen.pointer.messageKey, number(seen.pointer.ordinal), body)
	result, _ := hex.DecodeString(sum)
	return result
}

// ReadRecent issues one opaque reference for the latest item of a freshly authorized window.
// ReadRecent 为新近通过授权的窗口中最新一项签发一个不透明引用。
func (r *OwnedPrivateMarkerReferences) ReadRecent(ctx context.Context, ref identity.SessionReference, peer privatepolicy.PeerReference, limit int) ([]PrivateHistoryResult, string, error) {
	if r == nil || r.route == nil || r.cipher == nil || ctx == nil || limit < 1 || limit > privatemessage.MaxRecent {
		return nil, "", privatemessage.ErrDenied
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	h := r.route.history
	selected, err := h.authority.discoverPrivateRoute(ctx, ref, h.tenant, peer)
	if err != nil {
		return nil, "", err
	}
	items, proof, err := h.readWindowProof(ctx, ref, selected.scope.Pair, selected.scope.Actor, peer, 0, limit, selected.epoch, selected.alias)
	if err != nil || len(items) == 0 {
		return nil, "", privatemessage.ErrDenied
	}
	now := time.Now()
	until := minPrivateTime(now.Add(privateMarkerMaxAge), proof.request.deadline)
	if ctx.Err() != nil || !now.Before(until) || now.UnixNano() < 1 {
		return nil, "", privatemessage.ErrDenied
	}
	var data [privateMarkerBytes]byte
	binary.BigEndian.PutUint64(data[0:8], uint64(now.UnixNano()))
	binary.BigEndian.PutUint64(data[8:16], uint64(until.UnixNano()))
	binary.BigEndian.PutUint64(data[16:24], items[0].Ordinal)
	copy(data[24:], privateReadReferenceDigest(proof, items[0].Body))
	wire := r.cipher.Seal(nil, nil, data[:], []byte(privateMarkerAAD))
	clear(data[:])
	return items, base64.RawURLEncoding.EncodeToString(wire), nil
}

// Acknowledge resolves an exact opaque reference against current private authority before writing.
// Acknowledge 在写入前对照当前私有权威解析确切的不透明引用。
func (r *OwnedPrivateMarkerReferences) Acknowledge(ctx context.Context, ref identity.SessionReference, peer privatepolicy.PeerReference, token string) error {
	if r == nil || r.route == nil || r.cipher == nil || ctx == nil || len(token) != base64.RawURLEncoding.EncodedLen(privateMarkerBytes+r.cipher.Overhead()) {
		return privatemessage.ErrDenied
	}
	wire, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || base64.RawURLEncoding.EncodeToString(wire) != token {
		return privatemessage.ErrDenied
	}
	data, err := r.cipher.Open(nil, nil, wire, []byte(privateMarkerAAD))
	if err != nil || len(data) != privateMarkerBytes {
		return privatemessage.ErrDenied
	}
	defer clear(data)
	issued := time.Unix(0, int64(binary.BigEndian.Uint64(data[0:8])))
	until := time.Unix(0, int64(binary.BigEndian.Uint64(data[8:16])))
	ordinal := binary.BigEndian.Uint64(data[16:24])
	now := time.Now()
	if ordinal == 0 || now.Before(issued) || !now.Before(until) || until.Sub(issued) > privateMarkerMaxAge {
		return privatemessage.ErrDenied
	}
	ctx, stop := context.WithDeadline(ctx, minPrivateTime(until, now.Add(requestBudget)))
	defer stop()
	h := r.route.history
	selected, err := h.authority.discoverPrivateRoute(ctx, ref, h.tenant, peer)
	if err != nil {
		return err
	}
	items, proof, err := h.readWindowProof(ctx, ref, selected.scope.Pair, selected.scope.Actor, peer, ordinal, 1, selected.epoch, selected.alias)
	if err != nil || len(items) != 1 || subtle.ConstantTimeCompare(data[24:], privateReadReferenceDigest(proof, items[0].Body)) != 1 ||
		!privateHistoryLive(ctx, until) {
		return privatemessage.ErrDenied
	}
	return h.advancePrivateMarker(ctx, proof, items[0])
}
