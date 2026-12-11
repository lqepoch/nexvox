package channel

import (
	"errors"
	"regexp"
	"strings"
	"testing"
)

func fixturePrivateParticipant(t *testing.T, tenant, account string) PrivateParticipant {
	t.Helper()
	id, err := ParseTenantID(tenant)
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewPrivateParticipant(id, account)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func fixturePrivatePair(t *testing.T, tenant, a, b string) PrivatePair {
	t.Helper()
	p, err := NewPrivatePair(fixturePrivateParticipant(t, tenant, a), fixturePrivateParticipant(t, tenant, b))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestPrivatePairCanonicalIdentityAndDirection(t *testing.T) {
	a := fixturePrivateParticipant(t, "tenant-a", "A-Z")
	b := fixturePrivateParticipant(t, "tenant-a", "a-Z")
	p, err := NewPrivatePair(b, a)
	if err != nil || !p.Valid() || p.Tenant() != a.Tenant() {
		t.Fatalf("pair=%+v, err=%v", p, err)
	}
	reverse, err := NewPrivatePair(a, b)
	if err != nil || p != reverse {
		t.Fatalf("swapped pair did not canonicalize: %v", err)
	}
	first, second := p.Participants()
	if first != a || second != b || first.Account() != "A-Z" || second.Account() != "a-Z" {
		t.Fatalf("wrong canonical order or normalized IDs: %v, %v", first, second)
	}
	for actor, other := range map[PrivateParticipant]PrivateParticipant{a: b, b: a} {
		got, ok := p.Other(actor)
		if !ok || got != other {
			t.Fatalf("wrong counterpart for %v: %v, %v", actor, got, ok)
		}
	}
	for _, stranger := range []PrivateParticipant{
		{}, fixturePrivateParticipant(t, "tenant-b", a.Account()), fixturePrivateParticipant(t, "tenant-a", "other"),
	} {
		if other, ok := p.Other(stranger); ok || other != (PrivateParticipant{}) {
			t.Errorf("nonmember %v resolved to %v", stranger, other)
		}
	}
	var zero PrivatePair
	if zero.Valid() || zero.Tenant() != (TenantID{}) {
		t.Fatal("zero pair incorrectly initialized")
	}
	if _, ok := zero.Other(a); ok {
		t.Fatal("zero pair resolved a counterpart")
	}
}

func TestPrivatePairRejectsInvalidTenantAccountsAndSameUser(t *testing.T) {
	tenant, err := ParseTenantID("tenant_1")
	if err != nil {
		t.Fatal(err)
	}
	if p, err := NewPrivateParticipant(TenantID{}, "valid"); !errors.Is(err, ErrInvalidID) || p != (PrivateParticipant{}) {
		t.Fatalf("uninitialized tenant accepted: %v %v", p, err)
	}
	for _, raw := range []string{"", " a", "a ", "a/b", "a:b", "a#b", "a.b", "a\x00b", "名字", strings.Repeat("a", MaxIDBytes+1)} {
		if p, err := NewPrivateParticipant(tenant, raw); !errors.Is(err, ErrInvalidID) || p != (PrivateParticipant{}) {
			t.Errorf("invalid account %q accepted: %v %v", raw, p, err)
		}
	}
	a := fixturePrivateParticipant(t, "tenant_1", strings.Repeat("x", MaxIDBytes))
	other := fixturePrivateParticipant(t, "tenant_2", a.Account())
	for _, tc := range []struct {
		a, b PrivateParticipant
		want error
	}{{a, a, ErrPrivateSelfPair}, {a, other, ErrPrivateCrossTenant}, {other, a, ErrPrivateCrossTenant}, {a, PrivateParticipant{}, ErrInvalidID}} {
		pair, err := NewPrivatePair(tc.a, tc.b)
		if pair.Valid() || pair != (PrivatePair{}) || !errors.Is(err, tc.want) {
			t.Fatalf("wrong rejected pair result: %v, %v; want %v", pair, err, tc.want)
		}
	}
}

func TestPrivatePairDoesNotConcatenateIdentityComponents(t *testing.T) {
	pairs := []PrivatePair{
		fixturePrivatePair(t, "tenant-a", "ab", "c"),
		fixturePrivatePair(t, "tenant-a", "a", "bc"),
		fixturePrivatePair(t, "tenant-b", "ab", "c"),
		fixturePrivatePair(t, "tenant-a", "AB", "c"),
		fixturePrivatePair(t, "tenant-a", "a_b", "c"),
		fixturePrivatePair(t, "tenant-a", "a", "b_c"),
	}
	seen := make(map[PrivatePair]bool, len(pairs))
	for _, p := range pairs {
		if seen[p] {
			t.Fatalf("independent tuple collided: %v", p)
		}
		seen[p] = true
	}
}

var validPrivateSyntax = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

func FuzzPrivatePairCanonicalization(f *testing.F) {
	f.Add("tenant-a", "Alice", "tenant-a", "bob")
	f.Add("tenant-a", "Alice", "tenant-b", "Alice")
	f.Add("tenant-a", "Alice", "tenant-a", "Alice")
	f.Add("tenant-a", "a/b", "tenant-a", "bob")
	f.Add("tenant-a", strings.Repeat("a", MaxIDBytes), "tenant-a", strings.Repeat("a", MaxIDBytes+1))
	f.Fuzz(func(t *testing.T, t1, a, t2, b string) {
		tenant1, _ := ParseTenantID(t1)
		tenant2, _ := ParseTenantID(t2)
		first, e1 := NewPrivateParticipant(tenant1, a)
		second, e2 := NewPrivateParticipant(tenant2, b)
		if (e1 == nil) != (validPrivateSyntax.MatchString(t1) && validPrivateSyntax.MatchString(a)) ||
			(e2 == nil) != (validPrivateSyntax.MatchString(t2) && validPrivateSyntax.MatchString(b)) {
			t.Fatalf("participant validation mismatch: %v, %v", e1, e2)
		}
		p, gotErr := NewPrivatePair(first, second)
		want := error(nil)
		switch {
		case e1 != nil || e2 != nil:
			want = ErrInvalidID
		case t1 != t2:
			want = ErrPrivateCrossTenant
		case a == b:
			want = ErrPrivateSelfPair
		}
		if want != nil {
			if !errors.Is(gotErr, want) || p != (PrivatePair{}) {
				t.Fatalf("invalid pair admitted: %v, %v; want %v", p, gotErr, want)
			}
			return
		}
		swapped, err := NewPrivatePair(second, first)
		lo, hi := p.Participants()
		if gotErr != nil || err != nil || !p.Valid() || p != swapped ||
			p.Tenant().String() != t1 || lo.Account() != min(a, b) || hi.Account() != max(a, b) {
			t.Fatalf("canonical tuple differs: %v != %v (%v, %v)", p, swapped, gotErr, err)
		}
		counterpart, ok := p.Other(first)
		if !ok || counterpart != second {
			t.Fatalf("counterpart mismatch: %v != %v", counterpart, second)
		}
	})
}

func FuzzPrivatePairDistinctTuplesDoNotAlias(f *testing.F) {
	f.Add("t", "ab", "c", "t", "a", "bc")
	f.Add("t", "a", "bc", "t", "bc", "a")
	f.Add("t1", "a", "b", "t2", "a", "b")
	f.Fuzz(func(t *testing.T, t1, a1, b1, t2, a2, b2 string) {
		for _, raw := range []string{t1, a1, b1, t2, a2, b2} {
			if !validPrivateSyntax.MatchString(raw) {
				t.Skip()
			}
		}
		if a1 == b1 || a2 == b2 {
			t.Skip()
		}
		left := fixturePrivatePair(t, t1, a1, b1)
		right := fixturePrivatePair(t, t2, a2, b2)
		want := t1 == t2 && ((a1 == a2 && b1 == b2) || (a1 == b2 && b1 == a2))
		if (left == right) != want {
			t.Fatalf("comparison aliases or separates the wrong tuples: %v, %v", left, right)
		}
	})
}
