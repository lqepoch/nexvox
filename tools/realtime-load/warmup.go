package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

const (
	warmupAttempts = 5
	warmupBudget   = 2 * time.Second
	warmupRetry    = 125 * time.Millisecond
)

var errWarmupIncomplete = errors.New("not every loopback peer witnessed warmup")

type warmupState struct {
	key      string
	ready    chan struct{}
	expected int64
	seen     atomic.Int64
	rooms    []warmupRoom
}

type warmupRoom struct {
	issued    atomic.Int32
	witnessed atomic.Int64
}

func newWarmupState(rooms, expected int) (*warmupState, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	return &warmupState{key: hex.EncodeToString(nonce[:]), ready: make(chan struct{}), expected: int64(expected), rooms: make([]warmupRoom, rooms)}, nil
}

func (w *warmupState) mark(room int, p publication, once *sync.Once) bool {
	if p.Room != room || p.Warmup != w.key || p.Attempt < 1 ||
		p.Attempt > int(w.rooms[room].issued.Load()) || p.End || p.Sequence != 0 || p.Scheduled != 0 || p.Sent != 0 {
		return false
	}
	// Previously issued markers remain identifiable after measurement starts.
	// 测量开始后仍能识别已经发出的预热标记。
	once.Do(func() {
		w.rooms[room].witnessed.Add(1)
		if w.seen.Add(1) == w.expected {
			close(w.ready)
		}
	})
	return true
}

type warmupReport struct {
	Witnessed int64   `json:"witnessed_peers"`
	Publishes int     `json:"successful_publications"`
	ElapsedMS float64 `json:"elapsed_ms"`
}

func (w *warmupState) await(parent context.Context, rooms []roomPlan, clientErr <-chan error,
	publish func(context.Context, int, publication) error,
) (out warmupReport, err error) {
	started := time.Now()
	defer func() { out.Witnessed = w.seen.Load(); out.ElapsedMS = milliseconds(time.Since(started)) }()
	ctx, cancel := context.WithTimeout(parent, warmupBudget)
	defer cancel()
	incomplete := func() error { return fmt.Errorf("%w: witnessed %d/%d", errWarmupIncomplete, w.seen.Load(), w.expected) }
	for round := 1; round <= warmupAttempts; round++ {
		select {
		case <-w.ready:
			return out, firstError(clientErr)
		default:
		}
		for idx, r := range rooms {
			if err := ctx.Err(); err != nil {
				return out, errors.Join(incomplete(), err)
			}
			if err := firstError(clientErr); err != nil {
				return out, err
			}
			if w.rooms[idx].witnessed.Load() == int64(r.peers) {
				continue
			}
			w.rooms[idx].issued.Store(int32(round))
			if err := publish(ctx, idx, publication{Room: idx, Warmup: w.key, Attempt: round}); err != nil {
				return out, err
			}
			out.Publishes++
		}
		timer := time.NewTimer(warmupRetry)
		select {
		case <-w.ready:
			timer.Stop()
			return out, firstError(clientErr)
		case err := <-clientErr:
			timer.Stop()
			return out, err
		case <-ctx.Done():
			timer.Stop()
			return out, errors.Join(incomplete(), ctx.Err())
		case <-timer.C:
		}
	}
	select {
	case <-w.ready:
		return out, firstError(clientErr)
	default:
		return out, incomplete()
	}
}
