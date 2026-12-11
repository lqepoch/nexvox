// Package durablehistory composes a dormant, fenced durable history read.
// Package durablehistory 组装默认不启用且带权限栅栏的持久历史读取。
package durablehistory

import (
	"context"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
)

const (
	maxSharedRoutes = 64
	maxPage         = 50
	maxWindow       = 7 * 24 * time.Hour
	maxBody         = 16 * 1024
	readBudget      = 3 * time.Second
)

// Binding carries the authority vector revision and the immutable storage layout epoch.
// Binding 保存权限向量版本及不可变存储布局代次。
type Binding struct {
	Revision uint64
	Epoch    uint32
}

// Scope is an authoritative grant for an explicitly eligible route and its
// covered inclusive retention window. Revision must cover all relevant policy reads.
// Scope 是明确合格路由及其已覆盖保留闭区间的权威许可，版本必须覆盖所有相关策略读。
type Scope struct {
	Route    channel.WorldChannelKey
	Binding  Binding
	Retained history.Filter
}

// Candidate is an immutable pointer identity and contains no body.
// Candidate 为不可变指针标识，不含正文。
type Candidate struct {
	ID         message.ID
	AcceptedAt time.Time
}

// Authority supplies current eligibility, retention and explicit per-record visibility.
// Authority 提供当前资格、保留范围和明确的逐条记录可见性。
// Recheck must observe authority and visibility together, fail closed on any unknown
// candidate, and return ErrNotFound for concealed or revoked access.
// Recheck 必须同时读取权限和可见性，对未知候选拒绝，对隐藏或撤销访问返回 ErrNotFound。
type Authority interface {
	Authorize(context.Context, history.Actor, channel.WorldChannelKey) (Scope, error)
	Recheck(context.Context, history.Actor, Scope, []Candidate) (Scope, error)
}

// PointerReader and BodyReader are bounded storage ports only.
// PointerReader 与 BodyReader 仅为有界存储接口。
type PointerReader interface {
	Candidates(context.Context, Scope, history.Filter, history.Anchor, uint32) ([]Candidate, error)
}

// BodyReader reads exactly the requested candidate identities in order.
// BodyReader 按顺序读取确切的候选标识。
type BodyReader interface {
	Hydrate(context.Context, channel.WorldChannelKey, []Candidate) ([]message.Envelope, error)
}

// Request is trusted composition input. Continuations require an upstream validated,
// actor/route/window/page-size bound cursor, whose revision and epoch are supplied here.
// Request 是可信组装输入。续页要求上游已经验证绑定主体、路由、窗口和页大小的游标，
// 此处传入该游标的版本及代次。
type Request struct {
	Actor        history.Actor
	Route        channel.WorldChannelKey
	Window       history.Filter
	After        history.Anchor
	PageSize     uint32
	Continuation Binding
}

// Page provides approved messages and continuation inputs, not a public cursor.
// Page 提供检查通过的消息和续页输入，不生成公开游标。
type Page struct {
	Messages []message.Envelope
	Next     history.Anchor
	Binding  Binding
}

// Reader holds only explicit shared routes and injected ports; there is no fallback.
// Reader 仅持有显式共享路由和注入接口，不退回其他数据来源。
type Reader struct {
	allowed   map[channel.WorldChannelKey]struct{}
	authority Authority
	pointers  PointerReader
	bodies    BodyReader
	now       func() time.Time
}

// New constructs the bounded reader without mounting an endpoint.
// New 构造有界读取器，不挂载端点。
func New(routes []channel.WorldChannelKey, authority Authority, pointers PointerReader, bodies BodyReader, now func() time.Time) (*Reader, error) {
	if len(routes) == 0 || len(routes) > maxSharedRoutes || authority == nil || pointers == nil || bodies == nil || now == nil {
		return nil, history.ErrUnavailable
	}
	allow := make(map[channel.WorldChannelKey]struct{}, len(routes))
	for _, route := range routes {
		if _, dup := allow[route]; !route.Valid() || dup {
			return nil, history.ErrInvalid
		}
		allow[route] = struct{}{}
	}
	return &Reader{allow, authority, pointers, bodies, now}, nil
}

// Read authorizes, queries and validates, then fences visibility before
// release. Revocation after the final fence may race response dispatch.
// Read 依次授权、查询、验证，并在返回前再次以可见性栅栏校验；
// 栅栏检查之后的撤销可能与响应发送并发。
func (r *Reader) Read(parent context.Context, q Request) (Page, error) {
	if parent == nil || r == nil || r.authority == nil {
		return Page{}, history.ErrUnavailable
	}
	if _, err := message.ParseID(q.Actor.Subject); err != nil || !q.Route.Valid() || q.Actor.Tenant != q.Route.Tenant() {
		return Page{}, history.ErrNotFound
	}
	if _, ok := r.allowed[q.Route]; !ok {
		return Page{}, history.ErrNotFound
	}
	ctx, cancel := context.WithTimeout(parent, readBudget)
	defer cancel()
	if ctx.Err() != nil {
		return Page{}, history.ErrUnavailable
	}
	scope, err := r.authority.Authorize(ctx, q.Actor, q.Route)
	if ctx.Err() != nil {
		return Page{}, history.ErrUnavailable
	}
	if err != nil {
		return Page{}, authorityFailure(err)
	}
	if !scopeValid(scope, q.Route) {
		return Page{}, history.ErrUnavailable
	}
	if !wellFormed(q, r.now()) {
		return Page{}, history.ErrInvalid
	}
	if q.After.ID.String() != "" && q.Continuation != scope.Binding {
		return Page{}, history.ErrInvalid
	}
	if !covers(scope.Retained, q.Window) {
		return Page{}, history.ErrUnavailable
	}
	candidates, err := r.pointers.Candidates(ctx, scope, q.Window, q.After, q.PageSize)
	if ctx.Err() != nil || err != nil || !validCandidates(q, candidates) {
		return Page{}, history.ErrUnavailable
	}
	var bodies []message.Envelope
	if len(candidates) > 0 {
		// Ports receive a copy so a mutable adapter cannot change the checked identity baseline.
		// 向接口传入副本，避免可变适配器改写已经验证的身份基线。
		bodies, err = r.bodies.Hydrate(ctx, q.Route, append([]Candidate(nil), candidates...))
		if ctx.Err() != nil || err != nil || !matches(bodies, candidates) {
			return Page{}, history.ErrUnavailable
		}
	}
	final, err := r.authority.Recheck(ctx, q.Actor, scope, append([]Candidate(nil), candidates...))
	if ctx.Err() != nil {
		return Page{}, history.ErrUnavailable
	}
	if err != nil {
		return Page{}, authorityFailure(err)
	}
	if !scopeValid(final, q.Route) || final.Binding != scope.Binding ||
		!final.Retained.From.Equal(scope.Retained.From) || !final.Retained.Through.Equal(scope.Retained.Through) ||
		!wellFormed(q, r.now()) {
		return Page{}, history.ErrUnavailable
	}
	result := Page{Messages: append([]message.Envelope{}, bodies[:min(len(bodies), int(q.PageSize))]...)}
	if len(bodies) > int(q.PageSize) {
		last := result.Messages[len(result.Messages)-1]
		result.Next = history.Anchor{AcceptedAt: last.AcceptedAt(), ID: last.ID()}
		result.Binding = scope.Binding
	}
	return result, nil
}

func authorityFailure(err error) error {
	if errors.Is(err, history.ErrNotFound) || errors.Is(err, history.ErrDenied) {
		return history.ErrNotFound
	}
	return history.ErrUnavailable
}

func scopeValid(s Scope, route channel.WorldChannelKey) bool {
	return s.Route == route && s.Binding.Revision != 0 && s.Binding.Epoch != 0 && validWindow(s.Retained)
}
func validWindow(w history.Filter) bool {
	return !w.From.IsZero() && !w.Through.IsZero() && w.From.UTC().Year() >= 1 && w.Through.UTC().Year() <= 9999 && !w.Through.Before(w.From)
}
func covers(outer, inner history.Filter) bool {
	return !inner.From.Before(outer.From) && !inner.Through.After(outer.Through)
}
func wellFormed(q Request, now time.Time) bool {
	if q.PageSize == 0 || q.PageSize > maxPage || now.IsZero() || !validWindow(q.Window) ||
		q.Window.Through.After(now) || q.Window.Through.Sub(q.Window.From) > maxWindow {
		return false
	}
	if q.After.ID.String() == "" {
		return q.After.AcceptedAt.IsZero() && q.Continuation == (Binding{})
	}
	return !q.After.AcceptedAt.IsZero() && covers(q.Window, history.Filter{From: q.After.AcceptedAt, Through: q.After.AcceptedAt}) &&
		q.Continuation.Revision != 0 && q.Continuation.Epoch != 0
}
func before(id message.ID, at time.Time, anchor history.Anchor) bool {
	return at.Before(anchor.AcceptedAt) || (at.Equal(anchor.AcceptedAt) && id.String() < anchor.ID.String())
}
func validCandidates(q Request, rows []Candidate) bool {
	if len(rows) > int(q.PageSize)+1 {
		return false
	}
	seen := make(map[message.ID]bool, len(rows))
	prev := q.After
	for _, c := range rows {
		if c.ID.String() == "" || c.AcceptedAt.IsZero() || seen[c.ID] || c.ID == q.After.ID ||
			!covers(q.Window, history.Filter{From: c.AcceptedAt, Through: c.AcceptedAt}) ||
			(prev.ID.String() != "" && !before(c.ID, c.AcceptedAt, prev)) {
			return false
		}
		seen[c.ID] = true
		prev = history.Anchor{ID: c.ID, AcceptedAt: c.AcceptedAt}
	}
	return true
}
func matches(rows []message.Envelope, expected []Candidate) bool {
	if len(rows) != len(expected) {
		return false
	}
	for i, row := range rows {
		if row.ID() != expected[i].ID || !row.AcceptedAt().Equal(expected[i].AcceptedAt) ||
			len(row.Body()) > maxBody || !utf8.ValidString(row.Body()) {
			return false
		}
	}
	return true
}
