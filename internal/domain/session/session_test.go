package session

import (
	"errors"
	"testing"
	"time"
)

func TestNew(t *testing.T) {
	expiry := time.Date(2026, 12, 12, 0, 0, 0, 45, time.FixedZone("UTC+8", 8*60*60))
	for _, tc := range []struct {
		name       string
		expiry     time.Time
		generation Generation
		want       error
	}{
		{"valid", expiry, 1, nil},
		{"missing expiry", time.Time{}, 1, ErrInvalidExpiry},
		{"missing generation", expiry, 0, ErrInvalidGeneration},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := New(tc.expiry, tc.generation)
			if !errors.Is(err, tc.want) {
				t.Fatalf("New error = %v; want %v", err, tc.want)
			}
			if tc.want != nil {
				if got != (Session{}) {
					t.Fatal("failed constructor returned a populated session")
				}
				return
			}
			// UTC normalization preserves the instant and generation.
			// 转为 UTC 后，到期时刻和撤销代次均保持不变。
			if got.ExpiresAt() != expiry.UTC() || got.Generation() != tc.generation {
				t.Fatalf("got expiry %v, generation %d", got.ExpiresAt(), got.Generation())
			}
		})
	}
}

func TestCheck(t *testing.T) {
	expiry := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	active, err := New(expiry, 7)
	if err != nil {
		t.Fatal(err)
	}
	// Both stale authority and revoked sessions must fail closed on mismatch.
	// 代次不一致时，无论是权威状态过旧还是会话已撤销，都必须拒绝。
	for _, tc := range []struct {
		name    string
		session Session
		now     time.Time
		current Generation
		want    error
	}{
		{"one ns before expiry", active, expiry.Add(-time.Nanosecond), 7, nil},
		{"at expiry", active, expiry, 7, ErrExpired},
		{"same instant in another zone", active, expiry.In(time.FixedZone("UTC+8", 8*60*60)), 7, ErrExpired},
		{"one ns after expiry", active, expiry.Add(time.Nanosecond), 7, ErrExpired},
		{"revoked", active, expiry.Add(-time.Second), 8, ErrGenerationMismatch},
		{"authority stale", active, expiry.Add(-time.Second), 6, ErrGenerationMismatch},
		{"authority unavailable", active, expiry.Add(-time.Second), 0, ErrInvalidGeneration},
		{"clock unavailable", active, time.Time{}, 7, ErrInvalidClock},
		{"empty session", Session{}, expiry.Add(-time.Second), 7, ErrInvalidExpiry},
		{"uninitialized session generation", Session{expiresAt: expiry}, expiry.Add(-time.Second), 7, ErrInvalidGeneration},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.session.Check(tc.now, tc.current); !errors.Is(err, tc.want) {
				t.Fatalf("Check error = %v; want %v", err, tc.want)
			}
		})
	}
}
