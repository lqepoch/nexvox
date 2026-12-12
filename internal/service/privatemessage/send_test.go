package privatemessage

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type policy func(context.Context, Scope) (Grant, error)

func (p policy) CheckSend(ctx context.Context, s Scope) (Grant, error) { return p(ctx, s) }

type appendFunc func(context.Context, Record) (Receipt, error)

func (f appendFunc) AppendPrivate(ctx context.Context, r Record) (Receipt, error) { return f(ctx, r) }

func id(t testing.TB, s string) message.ID {
	t.Helper()
	v, err := message.ParseID(s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func request(t testing.TB, tenantName, first, second string) Request {
	t.Helper()
	tenant, err := channel.ParseTenantID(tenantName)
	if err != nil {
		t.Fatal(err)
	}
	a, err := channel.NewPrivateParticipant(tenant, first)
	if err != nil {
		t.Fatal(err)
	}
	b, err := channel.NewPrivateParticipant(tenant, second)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := channel.NewPrivatePair(a, b)
	if err != nil {
		t.Fatal(err)
	}
	return Request{Scope{a, b, pair}, id(t, "retry"), "hello"}
}

func TestRequiresCurrentExactPolicy(t *testing.T) {
	now := time.Now()
	req := request(t, "tenant", "alice", "bob")
	foreign := request(t, "foreign", "alice", "bob")
	fixture := Grant{req.Scope, true, now, now.Add(time.Second), id(t, "g1")}
	for _, tc := range []struct {
		name      string
		alter     func(*Request, *Grant)
		policyErr error
		want      error
	}{
		{"wrong tenant", func(r *Request, g *Grant) { r.Scope.Peer = foreign.Scope.Peer }, nil, ErrInvalid},
		{"wrong actor", func(r *Request, g *Grant) { r.Scope.Actor = foreign.Scope.Actor }, nil, ErrInvalid},
		{"counterpart mismatch", func(r *Request, g *Grant) { r.Scope.Peer = r.Scope.Actor }, nil, ErrInvalid},
		{"oversized", func(r *Request, g *Grant) { r.Body = strings.Repeat("a", MaxBodyBytes+1) }, nil, ErrInvalid},
		{"invalid UTF-8", func(r *Request, g *Grant) { r.Body = "\xff" }, nil, ErrInvalid},
		{"missing grant", func(r *Request, g *Grant) { *g = Grant{} }, nil, ErrDenied},
		{"blocked", func(r *Request, g *Grant) { g.Allowed = false }, nil, ErrDenied},
		{"policy unavailable", nil, errors.New("private policy detail"), ErrDenied},
		{"expired", func(r *Request, g *Grant) { g.ValidUntil = now }, nil, ErrDenied},
		{"wrong scope", func(r *Request, g *Grant) { g.Scope = foreign.Scope }, nil, ErrDenied},
		{"missing fence", func(r *Request, g *Grant) { g.Fence = message.ID{} }, nil, ErrDenied},
		{"stale", func(r *Request, g *Grant) { g.ObservedAt = now.Add(-2 * time.Minute) }, nil, ErrDenied},
		{"future", func(r *Request, g *Grant) { g.ObservedAt = now.Add(time.Nanosecond) }, nil, ErrDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, g := req, fixture
			if tc.alter != nil {
				tc.alter(&r, &g)
			}
			svc, err := New(policy(func(context.Context, Scope) (Grant, error) {
				if tc.want == ErrInvalid {
					t.Fatal("policy called for invalid request")
				}
				return g, tc.policyErr
			}), appendFunc(func(context.Context, Record) (Receipt, error) {
				t.Fatal("append called on rejection")
				return Receipt{}, nil
			}), func() time.Time { return now }, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := svc.Send(context.Background(), r); err != tc.want {
				t.Fatalf("error = %v", err)
			}
		})
	}
}

func TestConcurrentRetryIsolationAndFence(t *testing.T) {
	now := time.Now()
	req := request(t, "tenant", "alice", "bob")
	reverse := request(t, "tenant", "bob", "alice")
	foreign := request(t, "foreign", "alice", "bob")
	other := request(t, "tenant", "alice", "other")
	accepted := make(map[[32]byte]Receipt)
	var mu sync.Mutex
	fence, stale := id(t, "g1"), id(t, "g0")
	result := id(t, "msg")
	svc, err := New(policy(func(_ context.Context, s Scope) (Grant, error) {
		mu.Lock()
		defer mu.Unlock()
		f := fence
		if s == other.Scope {
			f = stale
		}
		return Grant{s, true, now, now.Add(time.Second), f}, nil
	}), appendFunc(func(_ context.Context, r Record) (Receipt, error) {
		mu.Lock()
		defer mu.Unlock()
		if r.Grant.Fence != fence {
			return Receipt{}, ErrDenied
		}
		if stored, ok := accepted[r.Key]; ok {
			if stored.ContentHash != r.ContentHash {
				return Receipt{}, ErrConflict
			}
			return stored, nil
		}
		receipt := Receipt{r.Key, r.ContentHash, result}
		accepted[r.Key] = receipt
		return receipt, nil
	}), func() time.Time { return now }, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	first, err := svc.Send(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Go(func() {
			receipt, err := svc.Send(context.Background(), req)
			if receipt != first || err != nil {
				t.Errorf("unexpected retry: %v", err)
			}
		})
	}
	wg.Wait()
	changed := req
	changed.Body += " "
	if _, err := svc.Send(context.Background(), changed); err != ErrConflict {
		t.Fatal(err)
	}
	if _, err := svc.Send(context.Background(), other); err != ErrDenied {
		t.Fatal(err)
	}
	for _, scoped := range []Request{reverse, foreign} {
		receipt, err := svc.Send(context.Background(), scoped)
		if err != nil || receipt.Key == first.Key {
			t.Fatalf("scope was not isolated: %v", err)
		}
	}
	if len(accepted) != 3 {
		t.Fatalf("accepted %d writes", len(accepted))
	}
}

func TestCanceledAppendIsUnconfirmed(t *testing.T) {
	now := time.Now()
	req := request(t, "tenant", "alice", "bob")
	fence := id(t, "g1")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc, err := New(policy(func(_ context.Context, s Scope) (Grant, error) {
		return Grant{s, true, now, now.Add(time.Second), fence}, nil
	}), appendFunc(func(context.Context, Record) (Receipt, error) { cancel(); return Receipt{}, context.Canceled }), func() time.Time { return now }, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Send(ctx, req); err != ErrUnconfirmed {
		t.Fatal(err)
	}
}

func TestSendWithholdsResultAfterAuthorityExpiresOrRegresses(t *testing.T) {
	initial := time.Date(2025, time.January, 1, 0, 0, 0, 0, time.UTC)
	expires := initial.Add(time.Second)
	for _, tc := range []struct {
		name      string
		finished  time.Time
		appendErr error
		wantErr   error
	}{
		{"timely receipt", expires.Add(-time.Nanosecond), nil, nil},
		{"timely conflict", expires.Add(-time.Nanosecond), ErrConflict, ErrConflict},
		{"receipt at expiry", expires, nil, ErrUnconfirmed},
		{"conflict at expiry", expires, ErrConflict, ErrUnconfirmed},
		{"receipt after expiry", expires.Add(time.Nanosecond), nil, ErrUnconfirmed},
		{"clock regressed", initial.Add(-time.Nanosecond), nil, ErrUnconfirmed},
		{"clock unavailable", time.Time{}, ErrConflict, ErrUnconfirmed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := initial
			req := request(t, "tenant", "alice", "bob")
			fence, msg := id(t, "fence"), id(t, "accepted")
			var committed Receipt
			calls := 0
			svc, err := New(policy(func(_ context.Context, scope Scope) (Grant, error) {
				return Grant{scope, true, initial, expires, fence}, nil
			}), appendFunc(func(_ context.Context, record Record) (Receipt, error) {
				calls++
				if tc.appendErr == nil {
					committed = Receipt{record.Key, record.ContentHash, msg}
				}
				now = tc.finished
				return committed, tc.appendErr
			}), func() time.Time { return now }, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			got, err := svc.Send(context.Background(), req)
			want := Receipt{}
			if tc.wantErr == nil {
				want = committed
			}
			if err != tc.wantErr || got != want || calls != 1 {
				t.Fatalf("sent receipt=%t, error=%v, append calls=%d", got != (Receipt{}), err, calls)
			}
			if tc.appendErr == nil && committed.ID != msg {
				t.Fatal("fixture did not preserve the committed receipt")
			}
		})
	}
}

func FuzzDigestFraming(f *testing.F) {
	f.Add("ab", "c")
	f.Add("", "中国")
	f.Fuzz(func(t *testing.T, a, b string) {
		if len(a)+len(b) > 8192 {
			t.Skip()
		}
		if digest("private", a, b) != digest("private", a, b) {
			t.Fatal("unstable digest")
		}
		if digest("private", a, b) == digest("world", a, b) || digest("private", a, b) == digest("private", a+b) {
			t.Fatal("domain or tuple framing lost")
		}
	})
}
