package memory

import (
	"context"
	"time"

	"github.com/lqepoch/nexvox/internal/app/outbox"
	"github.com/lqepoch/nexvox/internal/domain/channel"
)

type dispatchOutbox struct{ repo *Repository }

// DispatchOutbox exposes this repository through the application dispatch port.
// DispatchOutbox 通过应用分发端口暴露此仓库。
func (r *Repository) DispatchOutbox() outbox.Store {
	if r == nil {
		return nil
	}
	return dispatchOutbox{repo: r}
}

func (a dispatchOutbox) ClaimDue(ctx context.Context, tenant channel.TenantID, owner string, limit int, lease time.Duration) ([]outbox.Claim, error) {
	claims, err := a.repo.ClaimDue(ctx, tenant, owner, limit, lease)
	if err != nil || len(claims) == 0 {
		return nil, err
	}
	result := make([]outbox.Claim, len(claims))
	for i, c := range claims {
		result[i] = c
	}
	return result, nil
}

// PublicationFor projects an exact bound snapshot, without asserting lease currency.
// PublicationFor 投影精确绑定的快照，不断言租约当前有效。
func (c Claim) PublicationFor(tenant channel.TenantID, owner string) (outbox.Publication, bool) {
	if !c.MatchesPublication(tenant, owner) || !c.Entry.Route.Valid() ||
		c.Entry.Route.Tenant() != tenant || c.Entry.State != Leased || c.Entry.Attempts <= 0 {
		return outbox.Publication{}, false
	}
	return outbox.Publication{Route: c.Entry.Route, Envelope: c.Entry.Envelope, ExpiresAt: c.ExpiresAt}, true
}

func (a dispatchOutbox) Acknowledge(ctx context.Context, handle outbox.Claim) error {
	claim, ok := handle.(Claim)
	if !ok {
		return ErrLeaseLost
	}
	return a.repo.Acknowledge(ctx, claim)
}

func (a dispatchOutbox) Retry(ctx context.Context, handle outbox.Claim, delay time.Duration) error {
	claim, ok := handle.(Claim)
	if !ok {
		return ErrLeaseLost
	}
	return a.repo.Retry(ctx, claim, delay)
}
