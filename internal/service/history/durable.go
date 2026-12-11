package history

import (
	"context"
	"errors"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/message"
)

// AuthorityBinding identifies the previously checked policy and immutable layout.
// AuthorityBinding 标识先前校验的权限策略及不可变布局。
type AuthorityBinding struct {
	Revision uint64
	Epoch    uint32
}

func (b AuthorityBinding) valid() bool { return b.Revision != 0 && b.Epoch != 0 }

// DurableQuery contains a bounded lookup and the binding authenticated from the cursor.
// DurableQuery 包含有界查询及从游标认证得到的权限绑定。
type DurableQuery struct {
	ReadQuery
	Prior AuthorityBinding
}

// DurablePage contains fenced rows without lookahead. A nonzero Next binding
// implies a full page with a continuation; a zero Next is terminal.
// DurablePage 包含通过权限栅栏的记录，不含预读项。非零 Next 表示满页且可续页；零值表示末页。
type DurablePage struct {
	Messages []message.Envelope
	Next     AuthorityBinding
}

// DurableReader must reject a nonzero stale Prior before accessing storage,
// return only fenced rows, and conceal revocation using ErrNotFound.
// DurableReader 必须在访问存储前拒绝过期的非零 Prior，只返回通过栅栏的记录，并用 ErrNotFound 隐藏撤销。
type DurableReader interface {
	ReadDurableHistory(context.Context, DurableQuery) (DurablePage, error)
}

// NewDurable opts into a separate cursor format and finite default lookback.
// It installs no storage, authorizer, or transport automatically.
// NewDurable 显式启用独立游标格式及有限回看窗口，不自动启用存储、授权器或传输。
func NewDurable(authorize Authorizer, reader DurableReader, config Config, lookback time.Duration) (*Service, error) {
	if reader == nil || lookback <= 0 || lookback > 7*24*time.Hour || config.MaxPageSize > 50 {
		return nil, ErrUnavailable
	}
	s, err := newService(authorize, config)
	if err != nil {
		return nil, err
	}
	s.durable = reader
	s.lookback = lookback
	return s, nil
}

func (s *Service) durableRead(ctx context.Context, q ReadQuery, prior AuthorityBinding, size uint32) (DurablePage, error) {
	p, err := s.durable.ReadDurableHistory(ctx, DurableQuery{ReadQuery: q, Prior: prior})
	switch {
	case ctx.Err() != nil:
		return DurablePage{}, ErrUnavailable
	case errors.Is(err, ErrNotFound), errors.Is(err, ErrDenied):
		return DurablePage{}, ErrNotFound
	case errors.Is(err, ErrInvalid):
		return DurablePage{}, ErrInvalid
	case err != nil:
		return DurablePage{}, ErrUnavailable
	}
	if len(p.Messages) > int(size) || (p.Next != (AuthorityBinding{}) &&
		(!p.Next.valid() || len(p.Messages) != int(size) || (prior.valid() && p.Next != prior))) {
		return DurablePage{}, ErrUnavailable
	}
	return p, nil
}
