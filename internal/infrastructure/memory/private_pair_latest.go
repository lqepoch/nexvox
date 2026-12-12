package memory

import (
	"context"
	"strings"

	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/moderation"
)

// MaxPrivateLatest caps one local private history response; no cursor is issued.
// MaxPrivateLatest 限制单次本地私信历史响应；不签发游标。
const MaxPrivateLatest = 8

// PrivateMessageDirection is relative to the authenticated reader.
// PrivateMessageDirection 相对于已认证的读取者。
type PrivateMessageDirection uint8

const (
	// PrivateSent represents a message accepted from this reader.
	// PrivateSent 表示从当前读取者接收的消息。
	PrivateSent PrivateMessageDirection = iota + 1
	// PrivateReceived represents a message accepted for this reader.
	// PrivateReceived 表示为当前读取者接收的消息。
	PrivateReceived
)

// PrivateMessageView is a local body projection, not a release or delivery receipt.
// PrivateMessageView 是本地正文视图，不代表发布或送达回执。
type PrivateMessageView struct {
	ID        message.ID
	Body      string
	Direction PrivateMessageDirection
}

func (PrivateMessageView) String() string   { return "private message view" }
func (PrivateMessageView) GoString() string { return "private message view" }

// LatestPrivate returns a bounded newest-first page from the current visibility epoch.
// LatestPrivate 从当前可见范围返回有限的最新优先页面。
// It rechecks the exact independent read decision before releasing any rows.
// 返回任何记录前重新核验独立读取授权。
func (p *PrivatePairAuthority[P]) LatestPrivate(ctx context.Context, credential LocalBlockCredential, expected PrivatePairReadEvidence, limit int) ([]PrivateMessageView, error) {
	if limit < 1 || limit > MaxPrivateLatest {
		return nil, moderation.ErrInvalid
	}
	op, unlock, err := p.lock(ctx)
	if err != nil {
		return nil, err
	}
	defer unlock()
	if expected.state != p.state || expected.locator == (message.ID{}) {
		return nil, moderation.ErrAuditDenied
	}
	if actual, err := p.snapshot(op, credential); err != nil || actual != expected {
		if err != nil {
			return nil, err
		}
		return nil, moderation.ErrAuditDenied
	}
	s := p.owner.privateSend
	if s == nil || s.profile != p.state.blocks || len(s.order) != len(s.rows) || len(s.order) > s.limit ||
		s.hiddenThrough < 0 || s.hiddenThrough > len(s.order) {
		return nil, moderation.ErrUnavailable
	}
	page := make([]PrivateMessageView, 0, min(limit, len(s.order)-s.hiddenThrough))
	for index := len(s.order) - 1; index >= s.hiddenThrough && len(page) < limit; index-- {
		key := s.order[index]
		row, ok := s.rows[key]
		if !ok || row.receipt.Key != key || row.receipt.ID == (message.ID{}) ||
			row.intent.messageID != row.receipt.ID || row.intent.recipient != row.request.Scope.Peer {
			return nil, moderation.ErrUnavailable
		}
		actor, peer := row.request.Scope.Actor, row.request.Scope.Peer
		if actor.Tenant() != credential.Actor.Tenant || peer.Tenant() != credential.Actor.Tenant {
			return nil, moderation.ErrUnavailable
		}
		var direction PrivateMessageDirection
		reader, counterpart := credential.Actor.Subject.String(), expected.peer.Subject.String()
		switch {
		case actor.Account() == reader && peer.Account() == counterpart:
			direction = PrivateSent
		case actor.Account() == counterpart && peer.Account() == reader:
			direction = PrivateReceived
		default:
			return nil, moderation.ErrUnavailable
		}
		page = append(page, PrivateMessageView{ID: row.receipt.ID, Body: strings.Clone(row.request.Body), Direction: direction})
	}
	// The final in-gate decision is the body-release linearization point.
	// 锁内最终决策是正文发布的线性化点。
	if actual, err := p.snapshot(op, credential); err != nil || actual != expected {
		if err != nil {
			return nil, err
		}
		return nil, moderation.ErrAuditDenied
	}
	return page, nil
}
