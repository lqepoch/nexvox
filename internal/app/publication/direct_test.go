package publication

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/lqepoch/nexvox/internal/domain/message"
)

func TestDirectRunnerDeniesBeforeInvokeOrWithholdsUnconfirmedResult(t *testing.T) {
	denied := errors.New("preflight decision")
	for _, tc := range []struct {
		name      string
		body      string
		change    func(*DirectConfig, *DirectHooks, context.CancelFunc)
		want      error
		wantCalls int
	}{
		{"confirmed", "hello", nil, nil, 1},
		{"missing hook", "hello", func(_ *DirectConfig, h *DirectHooks, _ context.CancelFunc) { h.Admit = nil }, ErrDirectUnavailable, 0},
		{"invalid body", "", nil, ErrDirectInvalid, 0},
		{"invalid encoded bound", strings.Repeat("<", 4096), nil, ErrDirectInvalid, 0},
		{"preflight denied", "hello", func(_ *DirectConfig, h *DirectHooks, _ context.CancelFunc) {
			h.Preflight = func(context.Context) (time.Time, error) { return time.Time{}, denied }
		}, denied, 0},
		{"content unavailable", "hello", func(_ *DirectConfig, h *DirectHooks, _ context.CancelFunc) {
			h.CheckContent = func(context.Context) error { return denied }
		}, denied, 0},
		{"content canceled", "hello", func(_ *DirectConfig, h *DirectHooks, cancel context.CancelFunc) {
			h.CheckContent = func(context.Context) error { cancel(); return nil }
		}, ErrDirectUnavailable, 0},
		{"allocator error", "hello", func(c *DirectConfig, _ *DirectHooks, _ context.CancelFunc) {
			c.NewID = func(context.Context) (message.ID, error) { return message.ID{}, denied }
		}, ErrDirectUnavailable, 0},
		{"allocator blank", "hello", func(c *DirectConfig, _ *DirectHooks, _ context.CancelFunc) {
			c.NewID = func(context.Context) (message.ID, error) { return message.ID{}, nil }
		}, ErrDirectUnavailable, 0},
		{"clock reversed", "hello", func(c *DirectConfig, _ *DirectHooks, _ context.CancelFunc) {
			c.Now = func() time.Time { return time.Unix(2999, 0) }
		}, ErrDirectUnavailable, 0},
		{"admission denied", "hello", func(_ *DirectConfig, h *DirectHooks, _ context.CancelFunc) {
			h.Admit = func(context.Context, time.Time) error { return denied }
		}, denied, 0},
		{"admission canceled", "hello", func(_ *DirectConfig, h *DirectHooks, cancel context.CancelFunc) {
			h.Admit = func(context.Context, time.Time) error { cancel(); return nil }
		}, ErrDirectUnavailable, 0},
		{"broker ambiguous", "hello", func(_ *DirectConfig, h *DirectHooks, _ context.CancelFunc) {
			h.Publish = func(context.Context, []byte) error { return denied }
		}, ErrDirectUnconfirmed, 1},
		{"late broker acknowledgment", "hello", func(_ *DirectConfig, h *DirectHooks, cancel context.CancelFunc) {
			h.Publish = func(context.Context, []byte) error { cancel(); return nil }
		}, ErrDirectUnconfirmed, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pctx, stop := context.WithCancel(t.Context())
			defer stop()
			at := time.Unix(3000, 0)
			cfg := DirectConfig{time.Second, func() time.Time { return at }, func(context.Context) (message.ID, error) { return message.ParseID("exact") }}
			hooks := DirectHooks{
				Preflight:    func(context.Context) (time.Time, error) { return at, nil },
				CheckContent: func(context.Context) error { return nil },
				Admit:        func(context.Context, time.Time) error { return nil },
				Publish:      func(context.Context, []byte) error { return nil },
			}
			if tc.change != nil {
				tc.change(&cfg, &hooks, stop)
			}
			call := hooks.Publish
			calls := 0
			hooks.Publish = func(ctx context.Context, p []byte) error { calls++; return call(ctx, p) }
			id, err := RunDirect(pctx, tc.body, cfg, hooks)
			if !errors.Is(err, tc.want) || (err == nil && id.String() != "exact") ||
				(err != nil && id.String() != "") || calls != tc.wantCalls {
				t.Fatalf("want error %v and %d calls, got %q %v and %d calls", tc.want, tc.wantCalls, id.String(), err, calls)
			}
		})
	}
}
