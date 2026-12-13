package sessionregistry

import (
	"context"
	"time"
)

// FreshnessLease reports the optional local lease duration.
// FreshnessLease 返回可选本地租约的时长。
func (r *Registry) FreshnessLease() time.Duration {
	if r == nil {
		return 0
	}
	return r.cfg.FreshnessLease
}

func (r *Registry) leaseSample(ctx context.Context) time.Time {
	if r.cfg.FreshnessLease == 0 || ctx.Err() != nil {
		return time.Time{}
	}
	return r.leaseNow()
}

func (r *Registry) expireLocked(e *entry, now time.Time) bool {
	if e.provisional || e.released || e.fenced {
		return e.fenced
	}
	if !now.IsZero() && !now.Before(e.freshUntil) {
		e.fenced = true
	}
	return e.fenced
}

func (r *Registry) renewLocked(e *entry, started, now time.Time) bool {
	if !e.provisional && r.expireLocked(e, now) {
		return false
	}
	until := started.Add(r.cfg.FreshnessLease)
	if started.IsZero() || now.Before(started) || !now.Before(until) {
		return false
	}
	if until.After(e.freshUntil) {
		e.freshUntil = until
	}
	return true
}

// LocallyFresh checks the optional lease without contacting authority.
// LocallyFresh 无须访问权威来源即可检查可选租约。
// A disabled lease adds no restriction. This cannot authorize durable operations or recall in-flight frames.
// 禁用租约时不增加限制；此检查不授予持久化操作权限，也不能撤回已在途的帧。
func (h *Registration) LocallyFresh() bool {
	if h == nil || h.r == nil || h.e == nil {
		return false
	}
	r, e := h.r, h.e
	if r.cfg.FreshnessLease == 0 {
		return true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	g := r.users[e.principal]
	return g != nil && g.items[e.id] == e && !e.provisional && !e.released && !r.expireLocked(e, r.leaseNow())
}

func (r *Registry) recheckExpired(ctx context.Context, p Principal) (Reconciliation, error) {
	now := r.sampleTime(ctx)
	if now.IsZero() || ctx.Err() != nil {
		return Reconciliation{}, ErrUnavailable
	}
	r.mu.Lock()
	g := r.users[p]
	if g == nil {
		r.mu.Unlock()
		return Reconciliation{}, nil
	}
	leaseSample := r.leaseNow()
	var candidates []*entry
	for _, e := range g.items {
		if r.expireLocked(e, leaseSample) && !e.provisional && !e.released {
			candidates = append(candidates, e)
		}
	}
	r.mu.Unlock()
	return r.notifyFenced(ctx, p, g, candidates, now)
}
