package memory

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/privatemessage"
)

const maxPrivateMemoryRows = 4096
const privateMemoryGrantTTL = time.Second

// ErrPrivateMemoryFull means the proof store cannot accept more state without eviction.
// ErrPrivateMemoryFull 表示验证存储无法在不淘汰记录的情况下接收更多状态。
var ErrPrivateMemoryFull = errors.New("memory private message capacity exhausted")

type privateRule struct {
	revision uint64
	allow    bool
}

type privateRow struct {
	record  privatemessage.Record
	receipt privatemessage.Receipt
}

// PrivateMessageFixture is an explicitly provisioned, non-durable local authority and append proof.
// PrivateMessageFixture 是显式配置、非持久化的本地权威和写入验证实现。
// It is not backed by the application moderation coordinator and has no dispatcher or live routes.
// 它不接入应用审核协调器，不提供分发器或线上路由。
type PrivateMessageFixture struct {
	gate                chan struct{}
	rules               map[privatemessage.Scope]privateRule
	messages            map[[32]byte]privateRow
	ruleCap, messageCap int
	now                 func() time.Time
}

var (
	_ privatemessage.Policy   = (*PrivateMessageFixture)(nil)
	_ privatemessage.Appender = (*PrivateMessageFixture)(nil)
)

// NewPrivateMessageFixture creates bounded maps; authority and message rows never evict.
// NewPrivateMessageFixture 创建有界映射；权威记录和消息记录均不会被淘汰。
func NewPrivateMessageFixture(ruleCap, messageCap int, now func() time.Time) (*PrivateMessageFixture, error) {
	if ruleCap < 1 || ruleCap > maxPrivateMemoryRows || messageCap < 1 || messageCap > maxPrivateMemoryRows || now == nil {
		return nil, privatemessage.ErrInvalid
	}
	return &PrivateMessageFixture{make(chan struct{}, 1), make(map[privatemessage.Scope]privateRule), make(map[[32]byte]privateRow), ruleCap, messageCap, now}, nil
}

// SetRule is a trusted fixture-only CAS for one exact directional private-send rule.
// SetRule 仅供可信验证环境对一个确切方向的私信发送规则执行比较并交换。
// Expected zero explicitly provisions a missing scope; every change advances the fence.
// 期望版本为零时显式配置缺失范围；每次变更都会推进栅栏。
func (f *PrivateMessageFixture) SetRule(ctx context.Context, scope privatemessage.Scope, expected uint64, allow bool) (uint64, error) {
	if !privateMemoryScope(scope) || expected == math.MaxUint64 {
		return 0, privatemessage.ErrInvalid
	}
	if err := f.lockPrivate(ctx); err != nil {
		return 0, err
	}
	defer f.unlockPrivate()
	prior := f.rules[scope]
	if prior.revision != expected {
		return 0, privatemessage.ErrConflict
	}
	if prior.revision == 0 && len(f.rules) >= f.ruleCap {
		return 0, ErrPrivateMemoryFull
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	f.rules[clonePrivateMemoryScope(scope)] = privateRule{expected + 1, allow}
	return expected + 1, nil
}

// CheckSend evaluates the current rule under the same lock used for final acceptance.
// CheckSend 在最终接收使用的同一把锁内核验当前规则。
func (f *PrivateMessageFixture) CheckSend(ctx context.Context, scope privatemessage.Scope) (privatemessage.Grant, error) {
	if !privateMemoryScope(scope) {
		return privatemessage.Grant{}, privatemessage.ErrDenied
	}
	if err := f.lockPrivate(ctx); err != nil {
		return privatemessage.Grant{}, err
	}
	defer f.unlockPrivate()
	state := f.rules[scope]
	now := f.now()
	if !state.allow || now.IsZero() || ctx.Err() != nil {
		return privatemessage.Grant{}, privatemessage.ErrDenied
	}
	return privatemessage.Grant{Scope: scope, Allowed: true, ObservedAt: now, ValidUntil: now.Add(privateMemoryGrantTTL), Fence: privateMemoryFence(scope, state.revision)}, nil
}

// AppendPrivate atomically rechecks the fence, deduplicates and records message plus pending intent.
// AppendPrivate 原子复查栅栏、去重，并记录消息及待分发意图。
// A retained row represents both locally; no external delivery or durability is claimed.
// 一条保留记录在本地表示二者；不保证外部分发或持久化。
func (f *PrivateMessageFixture) AppendPrivate(ctx context.Context, record privatemessage.Record) (privatemessage.Receipt, error) {
	req, grant := record.Request, record.Grant
	if !privateMemoryScope(req.Scope) || req.RetryKey.String() == "" || len(req.Body) < 1 || len(req.Body) > privatemessage.MaxBodyBytes ||
		!utf8.ValidString(req.Body) || strings.TrimSpace(req.Body) == "" || grant.Scope != req.Scope || !grant.Allowed {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	key := privateMemoryDigest("nexvox/private-send/key/v1", req.Scope.Actor.Tenant().String(), req.Scope.Actor.Account(), req.Scope.Peer.Account(), req.RetryKey.String())
	content := privateMemoryDigest("nexvox/private-send/content/v1", string(key[:]), req.Body)
	if record.Key != key || record.ContentHash != content {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	if err := f.lockPrivate(ctx); err != nil {
		return privatemessage.Receipt{}, err
	}
	defer f.unlockPrivate()
	state := f.rules[req.Scope]
	now := f.now()
	if !state.allow || now.IsZero() || grant.Fence != privateMemoryFence(req.Scope, state.revision) || grant.ObservedAt.IsZero() ||
		now.Before(grant.ObservedAt) || !now.Before(grant.ValidUntil) || !grant.ObservedAt.Add(privateMemoryGrantTTL).Equal(grant.ValidUntil) {
		return privatemessage.Receipt{}, privatemessage.ErrDenied
	}
	if err := ctx.Err(); err != nil {
		return privatemessage.Receipt{}, err
	}
	if prior, ok := f.messages[key]; ok {
		if prior.record.Request != req || prior.receipt.ContentHash != content {
			return privatemessage.Receipt{}, privatemessage.ErrConflict
		}
		return prior.receipt, nil
	}
	if len(f.messages) >= f.messageCap {
		return privatemessage.Receipt{}, ErrPrivateMemoryFull
	}
	id, err := message.ParseID("pm_" + strconv.Itoa(len(f.messages)+1))
	if err != nil {
		return privatemessage.Receipt{}, err
	}
	receipt := privatemessage.Receipt{Key: key, ContentHash: content, ID: id}
	record.Request.Body = strings.Clone(req.Body)
	record.Request.Scope = clonePrivateMemoryScope(req.Scope)
	record.Request.RetryKey, _ = message.ParseID(strings.Clone(req.RetryKey.String()))
	// Store the accepted request, not the now-expendable authority ticket.
	// 仅存储已接收的请求，不保留已用完的授权凭据。
	record.Grant = privatemessage.Grant{}
	f.messages[key] = privateRow{record, receipt}
	return receipt, nil
}

func privateMemoryScope(scope privatemessage.Scope) bool {
	peer, ok := scope.Pair.Other(scope.Actor)
	return ok && peer == scope.Peer
}

func clonePrivateMemoryScope(scope privatemessage.Scope) privatemessage.Scope {
	// All identities have been validated; clone strings to avoid retaining caller backing buffers.
	// 所有标识均已校验；复制字符串以避免保留调用方的底层缓冲区。
	tenant, _ := channel.ParseTenantID(strings.Clone(scope.Actor.Tenant().String()))
	actor, _ := channel.NewPrivateParticipant(tenant, strings.Clone(scope.Actor.Account()))
	peer, _ := channel.NewPrivateParticipant(tenant, strings.Clone(scope.Peer.Account()))
	pair, _ := channel.NewPrivatePair(actor, peer)
	return privatemessage.Scope{Actor: actor, Peer: peer, Pair: pair}
}

func privateMemoryFence(scope privatemessage.Scope, revision uint64) message.ID {
	hash := privateMemoryDigest("nexvox/local-private-fixture/fence/v1", scope.Actor.Tenant().String(), scope.Actor.Account(), scope.Peer.Account(), strconv.FormatUint(revision, 10))
	id, _ := message.ParseID(hex.EncodeToString(hash[:]))
	return id
}

// The service's v1 digest domains are deliberately checked at this consumer boundary.
// 在此消费边界显式校验服务的 v1 摘要域。
func privateMemoryDigest(namespace string, fields ...string) [32]byte {
	h := sha256.New()
	var size [4]byte
	for _, field := range append([]string{namespace}, fields...) {
		binary.BigEndian.PutUint32(size[:], uint32(len(field)))
		h.Write(size[:])
		h.Write([]byte(field))
	}
	var result [32]byte
	copy(result[:], h.Sum(nil))
	return result
}

func (f *PrivateMessageFixture) lockPrivate(ctx context.Context) error {
	if f == nil || f.gate == nil || ctx == nil {
		return privatemessage.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case f.gate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			f.unlockPrivate()
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *PrivateMessageFixture) unlockPrivate() { <-f.gate }
