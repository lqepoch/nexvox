// Package memory implements a process-local transactional message outbox.
// memory 包实现进程内事务型消息发件箱。
package memory

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

var (
	// ErrInvalid reports a malformed request, clock, or configuration.
	// ErrInvalid 表示请求、时钟或配置无效。
	ErrInvalid = errors.New("invalid memory outbox request")
	// ErrConflict reports an idempotency mismatch or a previously allocated message ID.
	// ErrConflict 表示幂等请求不匹配或消息标识已分配。
	ErrConflict = errors.New("memory outbox conflict")
	// ErrFull reports exhausted process capacity; records are never silently evicted.
	// ErrFull 表示进程容量耗尽；不会静默淘汰记录。
	ErrFull = errors.New("memory outbox full")
	// ErrLeaseLost reports that the claim no longer authorizes a transition.
	// ErrLeaseLost 表示认领凭证已失效，不能再改变状态。
	ErrLeaseLost = errors.New("memory outbox lease lost")
)

const (
	maxRecords    = 4096
	maxBodyBytes  = 16 * 1024
	maxBatch      = 64
	maxLease      = time.Minute
	maxRetryDelay = 5 * time.Minute
	maxAttempts   = 20
)

// Config bounds the memory adapter and provides a clock. Now must be fast and
// must not re-enter Repository methods.
// Config 限制内存适配器容量并提供时钟。Now 必须快速返回，不得重入 Repository。
type Config struct {
	MaxRecords      int
	MaxAttempts     int
	Now             func() time.Time
	AcceptanceQuota *AcceptanceQuota
}

// State is the outbox publication state, not a delivery receipt.
// State 表示发件箱发布状态，不代表送达回执。
type State uint8

const (
	// Pending is queued, possibly delayed until a retry is due.
	// Pending 表示等待处理，重试可能尚未到期。
	Pending State = iota + 1
	// Leased is claimed for a limited time.
	// Leased 表示已被限时认领。
	Leased
	// Published records the worker's notification that the broker acknowledged it.
	// Published 表示工作进程已报告消息代理确认发布。
	Published
	// Exhausted stops automatic retries and retains the record.
	// Exhausted 停止自动重试并保留记录。
	Exhausted
)

// AppendResult is the original local commit receipt, not a publication or durability claim.
// AppendResult 是原始本地提交回执，不代表已发布或具有持久性。
type AppendResult struct {
	Route    channel.WorldChannelKey
	Envelope message.Envelope
}

// Entry is an immutable snapshot of a committed local message and its outbox state.
// Entry 是本地已提交消息及其发件箱状态的不可变快照。
type Entry struct {
	Route    channel.WorldChannelKey
	Envelope message.Envelope
	State    State
	Attempts int
}

// Claim carries an opaque lease fence alongside a publication snapshot.
// Claim 提供发布快照及不透明的租约凭证。
type Claim struct {
	Entry     Entry
	ExpiresAt time.Time
	repo      *Repository
	key       recordKey
	owner     string
	attempt   int
	snapshot  Entry
	expiry    time.Time
}

// MatchesPublication checks that the copy of the publication snapshot still
// matches its issuing lease and expected owner, including the exact expiry
// representation used for deadlines. A genuine claim for the same tenant and
// worker may belong to another job or earlier lease generation. This check is
// not proof of current liveness; settlement checks the repository independently.
// Acknowledgment confirms publication, not delivery to any peer.
// MatchesPublication 检查发布快照副本是否匹配签发租约、预期所有者和计算时限用的确切到期值。
// 同一租户和工作进程的真实认领仍可属于其他任务或较旧租约代次；此检查不证明当前有效，
// 结算由仓库独立校验。确认代表发布而非对等端送达。
func (c Claim) MatchesPublication(tenant channel.TenantID, owner string) bool {
	return c.repo != nil && tenant == c.key.tenant && owner == c.owner &&
		c.Entry == c.snapshot && !c.expiry.IsZero() && c.ExpiresAt == c.expiry
}

type recordKey struct {
	tenant channel.TenantID
	id     message.ID
}

type idemKey struct {
	// This repository has exactly one operation: append a message.
	// 此仓库仅处理一种操作：追加消息。
	tenant channel.TenantID
	actor  string
	key    string
}

type record struct {
	// Route and Envelope are immutable after publishing this record into order.
	// Leases may update only the disjoint State and Attempts fields of entry.
	// 记录加入 order 后，Route 与 Envelope 保持不可变；租约只能修改独立的 State 与 Attempts 字段。
	entry     Entry
	author    string       // Immutable verified append principal. 不可变的已验证追加主体。
	ordinal   uint64       // Immutable, nonzero only for the opted-in route. 仅启用的路由拥有非零且不可变的序号。
	hidden    bool         // Access only while Repository.mu is held. 仅持有仓储锁时访问。
	edit      *historyEdit // Only while Repository.mu is held. 仅持有仓储锁时访问。
	digest    [sha256.Size]byte
	owner     string
	due       time.Time
	expiresAt time.Time
}

// Repository commits the message, idempotency entry, and outbox under one lock.
// It is volatile and never claims persistence across process exits.
// Repository 在同一把锁内提交消息、幂等记录和发件箱。
// 它存于内存中，不保证进程退出后的持久性。
type Repository struct {
	mu                    sync.Mutex
	cfg                   Config
	lastNow               time.Time
	quotaSeen, quotaStart time.Time
	quotaUsed, quotaBytes int
	byID                  map[recordKey]*record
	byRequest             map[idemKey]*record
	// History may retain a prefix of each slice after unlocking. Append only;
	// never replace, compact or reuse an index already published to a reader.
	// 历史读取解锁后可保留切片前缀；仅允许追加，不得替换、压缩或重用已发布的下标。
	order       map[channel.TenantID][]*record
	bookmark    *WorldBookmark
	historyHide bool
	historyEdit bool
}

// NewRepository creates a bounded, empty in-memory adapter.
// NewRepository 创建容量受限的空内存适配器。
func NewRepository(cfg Config) (*Repository, error) {
	if cfg.MaxRecords <= 0 || cfg.MaxRecords > maxRecords ||
		cfg.MaxAttempts <= 0 || cfg.MaxAttempts > maxAttempts || cfg.Now == nil {
		return nil, ErrInvalid
	}
	if q := cfg.AcceptanceQuota; q != nil {
		if !q.valid() {
			return nil, ErrInvalid
		}
		immutable := *q
		cfg.AcceptanceQuota = &immutable
	}
	return &Repository{
		cfg: cfg, byID: make(map[recordKey]*record), byRequest: make(map[idemKey]*record),
		order: make(map[channel.TenantID][]*record),
	}, nil
}

// Append commits a local message and its outbox record. A matching replay
// returns the original envelope, even if the caller generated a new ID/time.
// Append 提交本地消息及其发件箱记录。匹配的重放返回原始信封，
// 即使调用方重新分配了标识和时间。
func (r *Repository) Append(ctx context.Context, route channel.WorldChannelKey, actor, idempotencyKey string, envelope message.Envelope) (AppendResult, error) {
	// Preserve the same text and time acceptance rules as the durable adapter.
	// 与持久化适配器使用一致的正文与时间接收规则。
	_, timeErr := envelope.AcceptedAt().MarshalText()
	if timeErr != nil || !route.Valid() || !validOpaque(actor) || !validOpaque(idempotencyKey) ||
		envelope.ID().String() == "" || envelope.AcceptedAt().IsZero() || len(envelope.Body()) > maxBodyBytes || !utf8.ValidString(envelope.Body()) {
		return AppendResult{}, ErrInvalid
	}
	id := recordKey{tenant: route.Tenant(), id: envelope.ID()}
	request := idemKey{tenant: id.tenant, actor: actor, key: idempotencyKey}
	digest := payloadDigest(route, envelope.Body())
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return AppendResult{}, err
	}
	if prior := r.byRequest[request]; prior != nil {
		if prior.digest != digest {
			return AppendResult{}, ErrConflict
		}
		return AppendResult{Route: prior.entry.Route, Envelope: prior.entry.Envelope}, nil
	}
	if r.byID[id] != nil {
		return AppendResult{}, ErrConflict
	}
	if len(r.byID) >= r.cfg.MaxRecords {
		return AppendResult{}, ErrFull
	}
	// The exact route position is assigned only to a new acceptance under this lock.
	// 仅在此锁内为指定路由的新接收记录分配位置。
	owner := r.bookmark
	ordered := owner != nil && owner.grant.CommitOrder && owner.grant.Route == route
	if ordered && owner.lastOrdinal == ^uint64(0) {
		return AppendResult{}, ErrFull
	}
	if err := r.chargeAcceptance(ctx, route, actor, len(envelope.Body())); err != nil {
		return AppendResult{}, err
	}
	rec := &record{entry: Entry{Route: route, Envelope: envelope, State: Pending}, digest: digest, author: actor}
	if ordered {
		owner.lastOrdinal++
		rec.ordinal = owner.lastOrdinal
	}
	r.byID[id] = rec
	r.byRequest[request] = rec
	r.order[id.tenant] = append(r.order[id.tenant], rec)
	return AppendResult{Route: route, Envelope: envelope}, nil
}

// Lookup retrieves a local message only in the specified tenant. Expired leases
// remain visible as stored until a claim scan revisits them.
// Lookup 只在指定租户内读取本地消息。过期租约保留原记录状态，直到认领扫描更新。
func (r *Repository) Lookup(ctx context.Context, tenant channel.TenantID, id message.ID) (Entry, bool, error) {
	if tenant.String() == "" || id.String() == "" {
		return Entry{}, false, ErrInvalid
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Entry{}, false, err
	}
	if rec := r.byID[recordKey{tenant: tenant, id: id}]; rec != nil {
		return rec.entry, true, nil
	}
	return Entry{}, false, nil
}

// ClaimDue leases up to limit jobs in tenant insertion order. Expired leases
// may be claimed again with a higher fence, up to the configured attempt limit.
// ClaimDue 按租户内插入顺序限量认领到期任务。租约过期后可用更高代次
// 重新认领，但不得超过配置的尝试次数。
func (r *Repository) ClaimDue(ctx context.Context, tenant channel.TenantID, owner string, limit int, lease time.Duration) ([]Claim, error) {
	if tenant.String() == "" || !validOpaque(owner) || limit <= 0 || limit > maxBatch || lease <= 0 || lease > maxLease {
		return nil, ErrInvalid
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now, err := r.now()
	if err != nil {
		return nil, err
	}
	var claims []Claim
	for _, rec := range r.order[tenant] {
		switch rec.entry.State {
		case Pending:
			if now.Before(rec.due) {
				continue
			}
		case Leased:
			if now.Before(rec.expiresAt) {
				continue
			}
			if rec.entry.Attempts >= r.cfg.MaxAttempts {
				rec.entry.State = Exhausted
				continue
			}
		default:
			continue
		}
		rec.entry.State = Leased
		rec.entry.Attempts++
		rec.owner = owner
		rec.expiresAt = now.Add(lease)
		claims = append(claims, Claim{
			Entry: rec.entry, ExpiresAt: rec.expiresAt, repo: r,
			snapshot: rec.entry, expiry: rec.expiresAt,
			key: recordKey{tenant: tenant, id: rec.entry.Envelope.ID()}, owner: owner, attempt: rec.entry.Attempts,
		})
		if len(claims) == limit {
			break
		}
	}
	return claims, nil
}

// Acknowledge records broker publication, not client delivery. A repeated
// acknowledgment of the same successful claim is a no-op.
// Acknowledge 记录消息代理确认发布，不代表客户端收到。同一成功认领的重复确认无影响。
func (r *Repository) Acknowledge(ctx context.Context, claim Claim) error {
	return r.finish(ctx, claim, 0)
}

// Retry defers the job or marks it exhausted at the attempt limit.
// Retry 延迟重试；若已达到尝试上限，则标记为耗尽。
func (r *Repository) Retry(ctx context.Context, claim Claim, delay time.Duration) error {
	if delay <= 0 || delay > maxRetryDelay {
		return ErrInvalid
	}
	return r.finish(ctx, claim, delay)
}

func (r *Repository) finish(ctx context.Context, claim Claim, retryDelay time.Duration) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	rec := r.byID[claim.key]
	if claim.repo != r || rec == nil || rec.owner != claim.owner || rec.entry.Attempts != claim.attempt {
		return ErrLeaseLost
	}
	if rec.entry.State == Published && retryDelay == 0 {
		return nil
	}
	if rec.entry.State != Leased {
		return ErrLeaseLost
	}
	now, err := r.now()
	if err != nil {
		return err
	}
	if !now.Before(rec.expiresAt) {
		return ErrLeaseLost
	}
	switch {
	case retryDelay == 0:
		rec.entry.State = Published
	case rec.entry.Attempts >= r.cfg.MaxAttempts:
		rec.entry.State = Exhausted
	default:
		rec.entry.State = Pending
		rec.due = now.Add(retryDelay)
	}
	return nil
}

func (r *Repository) now() (time.Time, error) {
	now := r.cfg.Now().UTC()
	if now.IsZero() {
		return time.Time{}, ErrInvalid
	}
	// A regressing clock must not revive leases already observed as expired.
	// 时钟回拨不得使已被观察为过期的租约重新有效。
	if now.Before(r.lastNow) {
		return r.lastNow, nil
	}
	r.lastNow = now
	return now, nil
}

func validOpaque(raw string) bool {
	_, err := message.ParseID(raw)
	return err == nil
}

func payloadDigest(route channel.WorldChannelKey, body string) [sha256.Size]byte {
	h := sha256.New()
	// Length prefixes disambiguate adjacent key components and the raw body.
	// 长度前缀区分相邻键组件和原始正文，防止拼接歧义。
	var size [8]byte
	for _, part := range []string{route.Tenant().String(), route.World().String(), route.Channel().String(), body} {
		binary.BigEndian.PutUint64(size[:], uint64(len(part)))
		_, _ = h.Write(size[:])
		_, _ = h.Write([]byte(part))
	}
	var out [sha256.Size]byte
	h.Sum(out[:0])
	return out
}
