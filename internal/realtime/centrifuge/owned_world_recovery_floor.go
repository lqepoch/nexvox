package centrifuge

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"sync"
	"time"

	upstream "github.com/centrifugal/centrifuge"

	"github.com/lqepoch/nexvox/internal/app/identity"
	"github.com/lqepoch/nexvox/internal/app/worldruntime"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const (
	maxWorldRecoveryFloors = 256
	worldRecoveryFloorTTL  = 15 * time.Second
	maxWorldRecoveryEpoch  = 128
	worldRecoveryTokenSize = 16
)

var errWorldRecoveryFloor = errors.New("protected World recovery floor unavailable")

// An owned recovery floor is a local witness only; it never replaces fresh session authorization.
// 自有恢复下界仅为进程内见证，绝不代替新鲜的会话授权。
type ownedRecoveryFloor struct {
	session    identity.SessionReference
	audience   worldruntime.AudienceContinuity
	topic      string
	position   upstream.StreamPosition
	expiration time.Time
}

func (f ownedRecoveryFloor) permits(ref identity.SessionReference, topic string, pos upstream.StreamPosition, now time.Time) bool {
	initial, sealed := ref.Initial()
	return sealed && !now.IsZero() && now.Before(initial.ExpiresAt) && now.Before(f.expiration) &&
		f.audience.Current() && f.session.SameIssuedSession(ref) && f.topic == topic &&
		pos.Epoch == f.position.Epoch && pos.Offset >= f.position.Offset
}

// The bounded local registry stores only token digests; none of the scope crosses the wire.
// 有界本地登记表只保存令牌摘要，作用域不会被发送到网络。
type ownedWorldRecoveryFloors struct {
	owner *worldruntime.AudienceOwner
	route channel.WorldChannelKey
	mu    sync.Mutex
	items map[[32]byte]ownedRecoveryFloor
}

func newOwnedWorldRecoveryFloors(owner *worldruntime.AudienceOwner, route channel.WorldChannelKey) (*ownedWorldRecoveryFloors, error) {
	if !owner.MatchesRoute(route) {
		return nil, errWorldRecoveryFloor
	}
	return &ownedWorldRecoveryFloors{owner: owner, route: route, items: make(map[[32]byte]ownedRecoveryFloor)}, nil
}

// mint records an already established server position and its exact audience witness.
// mint 记录已由服务器建立的恢复位置及其确切接收方见证。
// The caller owns both the authority check and the body-free broker position read.
// 调用方负责权威复核以及不读取消息正文的中间件位置查询。
func (r *ownedWorldRecoveryFloors) mint(ref identity.SessionReference, observed worldruntime.AudienceContinuity, floor upstream.StreamPosition, now time.Time) (string, error) {
	if r == nil || now.IsZero() || len(floor.Epoch) == 0 || len(floor.Epoch) > maxWorldRecoveryEpoch {
		return "", errWorldRecoveryFloor
	}
	initial, sealed := ref.Initial()
	revision := observed.Revision()
	topic, err := worldruntime.AudienceTopic(r.route, revision)
	if !sealed || err != nil || !now.Before(initial.ExpiresAt) || r.owner.Continuity(r.route) != observed ||
		initial.Actor.Tenant != r.route.Tenant() || initial.Actor.World != r.route.World() {
		return "", errWorldRecoveryFloor
	}
	expiration := initial.ExpiresAt
	if upper := now.Add(worldRecoveryFloorTTL); upper.Before(expiration) {
		expiration = upper
	}
	var entropy [worldRecoveryTokenSize]byte
	_, _ = rand.Read(entropy[:])
	token := base64.RawURLEncoding.EncodeToString(entropy[:])
	key := sha256.Sum256([]byte(token))
	r.mu.Lock()
	defer r.mu.Unlock()
	for id, saved := range r.items {
		if !now.Before(saved.expiration) || !saved.audience.Current() {
			delete(r.items, id)
		}
	}
	if len(r.items) >= maxWorldRecoveryFloors || !observed.Current() {
		return "", errWorldRecoveryFloor
	}
	if _, collision := r.items[key]; collision {
		return "", errWorldRecoveryFloor
	}
	r.items[key] = ownedRecoveryFloor{session: ref, audience: observed, topic: topic, position: floor, expiration: expiration}
	return token, nil
}

func (r *ownedWorldRecoveryFloors) inspect(token string, ref identity.SessionReference, topic string, pos upstream.StreamPosition, now time.Time) (ownedRecoveryFloor, error) {
	if r == nil || len(token) != base64.RawURLEncoding.EncodedLen(worldRecoveryTokenSize) || len(pos.Epoch) == 0 || len(pos.Epoch) > maxWorldRecoveryEpoch {
		return ownedRecoveryFloor{}, errWorldRecoveryFloor
	}
	key := sha256.Sum256([]byte(token))
	r.mu.Lock()
	floor, ok := r.items[key]
	r.mu.Unlock()
	if !ok || !floor.permits(ref, topic, pos, now) {
		return ownedRecoveryFloor{}, errWorldRecoveryFloor
	}
	return floor, nil
}
