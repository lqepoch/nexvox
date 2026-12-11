// Package history serves bounded, reauthorized windows of world-local message history.
// Package history 提供有界且每次重新授权的世界内消息历史窗口。
package history

import (
	"context"
	"encoding/binary"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

var (
	// ErrInvalid denotes malformed query data or an invalid or expired cursor.
	// ErrInvalid 表示查询格式错误，或游标无效或已到期。
	ErrInvalid = errors.New("invalid history query")
	// ErrNotFound covers absent and deliberately concealed routes identically.
	// ErrNotFound 同样表示路由不存在或被故意隐藏。
	ErrNotFound = errors.New("history not found")
	// ErrDenied denotes a refusal the authority permits disclosing.
	// ErrDenied 表示权威来源允许公开的权限拒绝。
	ErrDenied = errors.New("history permission denied")
	// ErrUnavailable denotes a missing dependency, budget, or invalid reader result.
	// ErrUnavailable 表示依赖缺失、超时或读取结果无效。
	ErrUnavailable = errors.New("history unavailable")
)

const (
	maxPageSize  = 1000
	maxBodyBytes = 16 * 1024
	maxTimeout   = 5 * time.Second
	maxCursorTTL = 24 * time.Hour
)

// Actor is the verified local caller supplied by the transport after authentication.
// Actor 是传输层认证后提供的已验证本地调用主体。
type Actor struct {
	Tenant  channel.TenantID
	Subject string
}

// Authorizer rechecks current route permission, including on every cursor reuse.
// Authorizer 对每次请求重新核验当前路由权限，包括任何游标重用。
// It returns ErrNotFound for both absence and concealment, or ErrDenied when refusal is disclosable.
// 对于不存在或被隐藏的资源均返回 ErrNotFound；可公开拒绝时返回 ErrDenied。
type Authorizer interface {
	AuthorizeHistory(context.Context, Actor, channel.WorldChannelKey) error
}

// Filter is an optional inclusive time range. Zero bounds are omitted.
// Filter 是可选的闭区间；零值表示省略该边界。
type Filter struct {
	From    time.Time
	Through time.Time
}

// Anchor identifies the exclusive continuation boundary in descending (accepted time, ID) order.
// Anchor 按接收时间和标识均降序，指定续页的排他边界。
type Anchor struct {
	AcceptedAt time.Time
	ID         message.ID
}

// ReadQuery describes one authorized, bounded lookup with one extra lookahead item.
// ReadQuery 描述一次获准的有界查询，包含一条额外的预读记录。
// The window freezes a time ceiling, not a snapshot of concurrent storage updates.
// 此窗口固定时间上限，不代表并发存储更新的快照。
type ReadQuery struct {
	Actor  Actor
	Route  channel.WorldChannelKey
	Window Filter
	After  Anchor
	Limit  int
}

// Reader returns only messages currently visible to the actor from the specified route.
// Reader 仅返回指定路由中当前主体可见的消息。
// It applies the inclusive window, exclusive anchor, and limit, ordered by time then ID descending.
// 读取必须应用闭时间窗口、排他锚点和条数上限，并按时间及标识降序排列。
// Reader must honor cancellation and return immutable result values.
// 读取必须响应取消并返回不可变结果值。
type Reader interface {
	ReadHistory(context.Context, ReadQuery) ([]message.Envelope, error)
}

// Config bounds each call and token; CursorKey must be an independently managed 32-byte AES key.
// Config 限制每次调用与游标；CursorKey 必须是独立管理的 32 字节 AES 密钥。
// Keep it secret and rotate before the aggregate AES-GCM nonce limit across all instances.
// 密钥须保密，并在所有实例的 AES-GCM nonce 总量达到上限前轮换。
type Config struct {
	DefaultPageSize uint32
	MaxPageSize     uint32
	Timeout         time.Duration
	CursorTTL       time.Duration
	CursorKey       []byte
	Now             func() time.Time
}

// Query names a route, requested page size, optional filter, and a continuation cursor.
// Query 包含路由、请求分页大小、可选过滤条件和续页游标。
type Query struct {
	Route    channel.WorldChannelKey
	PageSize uint32
	Filter   Filter
	Cursor   string
}

// Page contains only approved messages and an optional opaque continuation.
// Page 只包含获准的消息以及可选的不透明续页游标。
type Page struct {
	Messages   []message.Envelope
	NextCursor string
}

// Service enforces authorization, window, ordering and cursor invariants before returning a page.
// Service 在返回分页前执行授权、窗口、顺序和游标约束。
type Service struct {
	authorize Authorizer
	reader    Reader
	durable   DurableReader
	lookback  time.Duration
	cursor    *cursorCodec
	config    Config
}

// New constructs an explicit bounded history service; it opens no storage or listener.
// New 构造具有明确边界的历史服务，不开启存储或监听器。
func New(authorize Authorizer, reader Reader, config Config) (*Service, error) {
	if reader == nil {
		return nil, ErrUnavailable
	}
	s, err := newService(authorize, config)
	if err != nil {
		return nil, err
	}
	s.reader = reader
	return s, nil
}

func newService(authorize Authorizer, config Config) (*Service, error) {
	if authorize == nil || config.Now == nil ||
		config.DefaultPageSize == 0 || config.DefaultPageSize > config.MaxPageSize || config.MaxPageSize > maxPageSize ||
		config.Timeout <= 0 || config.Timeout > maxTimeout || config.CursorTTL <= 0 || config.CursorTTL > maxCursorTTL {
		return nil, ErrUnavailable
	}
	cursor, err := newCursorCodec(config.CursorKey)
	if err != nil {
		return nil, ErrUnavailable
	}
	// The crypto primitive owns the initialized key; never retain the caller's key slice.
	// 密码原语持有初始化后的密钥，不保留调用方的密钥切片。
	config.CursorKey = nil
	return &Service{authorize: authorize, cursor: cursor, config: config}, nil
}

// List reauthorizes the caller before handling cursor contents or reading a page.
// List 在处理游标内容或读取分页前重新授权当前主体。
func (s *Service) List(ctx context.Context, actor Actor, query Query) (Page, error) {
	if ctx == nil || s == nil || s.authorize == nil || (s.reader == nil && s.durable == nil) || s.cursor == nil {
		return Page{}, ErrUnavailable
	}
	if !query.Route.Valid() {
		return Page{}, ErrInvalid
	}
	if _, err := message.ParseID(actor.Subject); err != nil || actor.Tenant != query.Route.Tenant() {
		return Page{}, ErrNotFound
	}
	ctx, cancel := context.WithTimeout(ctx, s.config.Timeout)
	defer cancel()
	if ctx.Err() != nil {
		return Page{}, ErrUnavailable
	}
	authErr := s.authorize.AuthorizeHistory(ctx, actor, query.Route)
	switch {
	case ctx.Err() != nil:
		return Page{}, ErrUnavailable
	case errors.Is(authErr, ErrNotFound):
		return Page{}, ErrNotFound
	case errors.Is(authErr, ErrDenied):
		return Page{}, ErrDenied
	case authErr != nil:
		return Page{}, ErrUnavailable
	}

	size := query.PageSize
	if size == 0 {
		size = s.config.DefaultPageSize
	}
	filter, valid := normalFilter(query.Filter)
	if size > s.config.MaxPageSize || !valid {
		return Page{}, ErrInvalid
	}
	now := s.config.Now().UTC()
	if !validTime(now) {
		return Page{}, ErrUnavailable
	}
	durable := s.durable != nil
	bind := binding(actor, query.Route, filter, size)
	if durable {
		bind = append(bind, "nexvox-durable-history"...)
		bind = binary.BigEndian.AppendUint64(bind, uint64(s.lookback))
	}
	token := cursorState{issued: now, expires: now.Add(s.config.CursorTTL)}
	if query.Cursor != "" {
		token, valid = s.cursor.open(query.Cursor, bind, now, s.config.CursorTTL, durable)
		if !valid {
			return Page{}, ErrInvalid
		}
	}
	window := filter
	if window.Through.IsZero() || window.Through.After(token.issued) {
		window.Through = token.issued
	}
	if durable {
		if window.From.IsZero() {
			window.From = window.Through.Add(-s.lookback)
		}
		if !validTime(window.From) || window.Through.Sub(window.From) > 7*24*time.Hour {
			return Page{}, ErrInvalid
		}
	}
	if !window.From.IsZero() && window.From.After(window.Through) {
		return Page{Messages: []message.Envelope{}}, nil
	}
	if token.after.ID.String() != "" && !inWindow(token.after.AcceptedAt, window) {
		return Page{}, ErrInvalid
	}
	read := ReadQuery{Actor: actor, Route: query.Route, Window: window, After: token.after, Limit: int(size) + 1}
	var rows []message.Envelope
	var more bool
	if durable {
		result, err := s.durableRead(ctx, read, token.authority, size)
		if err != nil {
			return Page{}, err
		}
		rows, more = result.Messages, result.Next.valid()
		token.authority = result.Next
	} else {
		var err error
		rows, err = s.reader.ReadHistory(ctx, read)
		if err != nil {
			return Page{}, ErrUnavailable
		}
		more = len(rows) > int(size)
	}
	if ctx.Err() != nil || len(rows) > read.Limit || !validRows(rows, window, token.after) {
		return Page{}, ErrUnavailable
	}
	if query.Cursor != "" || more {
		// Do not release a continuation result after expiry or issue an already expired token.
		// 游标到期后不公开续页结果，也不签发已经到期的新游标。
		completedAt := s.config.Now().UTC()
		if !validTime(completedAt) || completedAt.Before(now) {
			return Page{}, ErrUnavailable
		}
		if !completedAt.Before(token.expires) {
			if query.Cursor != "" {
				return Page{}, ErrInvalid
			}
			return Page{}, ErrUnavailable
		}
	}
	page := Page{Messages: make([]message.Envelope, min(len(rows), int(size)))}
	copy(page.Messages, rows)
	if more {
		last := page.Messages[len(page.Messages)-1]
		token.after = Anchor{AcceptedAt: last.AcceptedAt(), ID: last.ID()}
		next, ok := s.cursor.seal(token, bind)
		if !ok {
			return Page{}, ErrUnavailable
		}
		page.NextCursor = next
	}
	return page, nil
}

func normalFilter(f Filter) (Filter, bool) {
	f = Filter{From: f.From.UTC(), Through: f.Through.UTC()}
	if (!f.From.IsZero() && !validTime(f.From)) || (!f.Through.IsZero() && !validTime(f.Through)) ||
		(!f.From.IsZero() && !f.Through.IsZero() && f.From.After(f.Through)) {
		return Filter{}, false
	}
	return f, true
}

func validTime(t time.Time) bool { return !t.IsZero() && t.Year() >= 1 && t.Year() <= 9999 }

func inWindow(at time.Time, window Filter) bool {
	return validTime(at) && !at.After(window.Through) && (window.From.IsZero() || !at.Before(window.From))
}

func validRows(rows []message.Envelope, window Filter, after Anchor) bool {
	seen := make(map[message.ID]struct{}, len(rows)+1)
	prior := after
	if after.ID.String() != "" {
		seen[after.ID] = struct{}{}
	}
	for _, row := range rows {
		id, at, body := row.ID(), row.AcceptedAt(), row.Body()
		if id.String() == "" || !inWindow(at, window) || len(body) > maxBodyBytes || !utf8.ValidString(body) {
			return false
		}
		if _, exists := seen[id]; exists {
			return false
		}
		seen[id] = struct{}{}
		if prior.ID.String() != "" && (at.After(prior.AcceptedAt) ||
			(at.Equal(prior.AcceptedAt) && id.String() >= prior.ID.String())) {
			return false
		}
		prior = Anchor{AcceptedAt: at, ID: id}
	}
	return true
}
