package wakeup

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

func scope(t *testing.T, tenant, route, user string) Scope {
	t.Helper()
	tn, e1 := channel.ParseTenantID(tenant)
	w, e2 := channel.ParseWorldID("world")
	c, e3 := channel.ParseChannelID(route)
	k, e4 := channel.NewWorldChannelKey(tn, w, c)
	if err := errors.Join(e1, e2, e3, e4); err != nil {
		t.Fatal(err)
	}
	return Scope{k, user}
}
func queue(t *testing.T, cap int) *Queue {
	t.Helper()
	q, err := New(cap, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return q
}
func reg(t *testing.T, q *Queue, s Scope) *Lease {
	t.Helper()
	l, err := q.Register(s)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestBoundedCoalescingAndExactExpiration(t *testing.T) {
	q := queue(t, 1)
	l := reg(t, q, scope(t, "tenant", "room", "user"))
	now := time.Unix(100, 0)
	if q.Offer(l, now) != Queued || q.Offer(l, now.Add(time.Millisecond)) != Coalesced ||
		q.Take(l, now.Add(time.Second)) != Expired || q.Take(l, now.Add(time.Second)) != Empty {
		t.Fatal("coalescing extended expiry or expired result was not discarded")
	}
	if q.Offer(l, now.Add(time.Second)) != Queued ||
		q.Offer(l, now.Add(2*time.Second)) != ReplacedExpired ||
		q.Take(l, now.Add(2*time.Second)) != Ready || q.Take(l, now.Add(2*time.Second)) != Empty {
		t.Fatal("new hint after expiration was not signaled and consumed exactly once")
	}
}

func TestCapacityIsolationAndExactInvalidation(t *testing.T) {
	q := queue(t, 3)
	key := scope(t, "tenant-a", "room", "user")
	a := reg(t, q, key)
	b := reg(t, q, scope(t, "tenant-b", "room", "user"))
	c := reg(t, q, scope(t, "tenant-a", "room", "other"))
	if _, err := q.Register(scope(t, "tenant-a", "other", "user")); err != ErrCapacity {
		t.Fatalf("overflow: %v", err)
	}
	if _, err := q.Register(key); err != ErrScope {
		t.Fatalf("duplicate overwrote registration: %v", err)
	}
	now := time.Unix(100, 0)
	if q.Offer(a, now) != Queued || q.Take(b, now) != Empty || q.Take(c, now) != Empty ||
		!q.Invalidate(a) || q.Take(a, now) != Invalidated {
		t.Fatal("scope was not isolated or invalidation failed")
	}
	replacement := reg(t, q, key)
	if q.Offer(a, now) != Invalidated || q.Invalidate(a) || q.Take(replacement, now) != Empty {
		t.Fatal("stale lease altered or reopened replacement")
	}
	otherQueue := queue(t, 1)
	foreign := reg(t, otherQueue, key)
	if q.Offer(foreign, now) != Invalidated || q.Take(nil, now) != Invalidated || q.Offer(replacement, now) != Queued {
		t.Fatal("foreign or absent lease affected slot")
	}
}

func TestClockReversalDropsPendingHint(t *testing.T) {
	q := queue(t, 1)
	l := reg(t, q, scope(t, "tenant", "room", "user"))
	now := time.Unix(100, 0)
	if q.Offer(l, now) != Queued || q.Take(l, now.Add(-time.Second)) != ClockLoss ||
		q.Offer(l, now.Add(-time.Second)) != ClockLoss || q.Take(l, now) != Empty {
		t.Fatal("reversed clock allowed a lost hint to become live again")
	}
}

func TestConcurrentOffersRetainOneSignal(t *testing.T) {
	q := queue(t, 1)
	l := reg(t, q, scope(t, "tenant", "room", "user"))
	now := time.Unix(100, 0)
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			v := q.Offer(l, now)
			if v != Queued && v != Coalesced {
				t.Errorf("unexpected offer: %d", v)
			}
		})
	}
	wg.Wait()
	if q.Take(l, now) != Ready || q.Take(l, now) != Empty {
		t.Fatal("more than one signal queued")
	}
}
