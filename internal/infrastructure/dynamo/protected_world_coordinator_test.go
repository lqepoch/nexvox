package dynamo

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

func TestOwnedTopologyRunsIndependentRootsAndWaitsForParent(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	topo := protectedStreamTopology{
		"trimmed-root": {},
		"parent":       {end: "10"},
		"child":        {parent: "parent"},
	}
	var durableParent atomic.Bool
	var running atomic.Int32
	started := make(chan string, ownedWorldTopologyLimit*2)
	endParent := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- runOwnedTopology(ctx, topo, func(context.Context) (protectedStreamTopology, error) {
			return topo, nil
		}, 5*time.Millisecond, func(_ context.Context, t protectedStreamTopology, id string) (bool, error) {
			return t[id].parent == "" || durableParent.Load(), nil
		}, func(life context.Context, id string) error {
			running.Add(1)
			defer running.Add(-1)
			started <- id
			switch id {
			case "trimmed-root":
				return ErrProtectedShardHistoryTrimmed
			case "parent":
				select {
				case <-life.Done():
					return life.Err()
				case <-endParent:
					durableParent.Store(true)
					return ErrProtectedShardClosed
				}
			default:
				<-life.Done()
				return life.Err()
			}
		})
	}()
	next := func() string {
		t.Helper()
		select {
		case id := <-started:
			return id
		case <-ctx.Done():
			t.Fatal("expected owned shard task did not start")
			return ""
		}
	}
	roots := map[string]bool{next(): true, next(): true}
	if len(roots) != 2 || !roots["trimmed-root"] || !roots["parent"] {
		t.Fatalf("child started early or a root was not independent: %v", roots)
	}
	close(endParent)
	if id := next(); id != "child" {
		t.Fatalf("terminal or trimmed worker was restarted instead of releasing child: %s", id)
	}
	stop()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || running.Load() != 0 {
			t.Fatalf("owned worker drain incomplete: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("runtime did not join its workers")
	}
}

func TestOwnedTopologyRejectsPartialAssignmentOverLimit(t *testing.T) {
	topology := make(protectedStreamTopology)
	for i := range ownedWorldTopologyLimit + 1 {
		topology[fmt.Sprintf("shard-%02d", i)] = protectedStreamShard{}
	}
	err := runOwnedTopology(t.Context(), topology, func(context.Context) (protectedStreamTopology, error) {
		t.Fatal("oversized initial topology began another discovery")
		return nil, nil
	}, time.Second, func(context.Context, protectedStreamTopology, string) (bool, error) {
		t.Fatal("oversized initial topology began partial admission")
		return false, nil
	}, func(context.Context, string) error {
		t.Fatal("oversized initial topology started a worker")
		return nil
	})
	if !errors.Is(err, errOwnedTopologyLimit) {
		t.Fatalf("oversized source did not refuse assignment: %v", err)
	}
}
