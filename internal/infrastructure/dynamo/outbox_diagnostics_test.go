package dynamo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/observability/logging"
)

func TestAppendDiagnosticsDoNotMisclassifyUnknownWrites(t *testing.T) {
	var sink bytes.Buffer
	log, err := logging.New(logging.Config{Level: logging.Full}, &sink)
	if err != nil {
		t.Fatal(err)
	}
	pump, err := logging.NewPump(log, 16)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := pump.Shutdown(stop); err != nil {
			t.Errorf("diagnostic shutdown: %v", err)
		}
	})
	_, fake := fixture(t)
	repo, err := NewRepositoryWithDiagnostics(fake, "private_table", OutboxLayoutV1, pump)
	if err != nil {
		t.Fatal(err)
	}
	route := topicRoute(t, "private-tenant", "private-world", "private-route")
	base := msg(t, "private-first", "private-body", 0)
	const actor = "private-actor"
	const key = "private-key"

	fake.loseReply = true
	receipt, err := repo.Append(ctx, route, actor, key, base)
	if err != nil || receipt.Route != route || receipt.Envelope.ID() != base.ID() {
		t.Fatalf("lost reply was not reconciled: %v", err)
	}
	fake.loseReply = false
	conflict := msg(t, "private-second", "private-changed-body", 1)
	if _, err := repo.Append(ctx, route, actor, key, conflict); err != ErrConflict {
		t.Fatalf("changed payload was not a definite conflict: %v", err)
	}
	fake.writeErr = errors.New("private-provider-error")
	fake.readErr = errors.New("private-reconciliation-error")
	if _, err := repo.Append(ctx, route, actor, "private-unknown", conflict); err != ErrUnknown {
		t.Fatalf("ambiguous write returned %v", err)
	}
	fake.readErr = nil
	for rowKey, row := range fake.rows {
		if rowKey[1] == receiptSK {
			row["body_hash"] = &types.AttributeValueMemberS{Value: "invalid"}
		}
	}
	if _, err := repo.Append(ctx, route, actor, key, base); err != ErrCorrupt {
		t.Fatalf("corrupt receipt returned %v", err)
	}
	fake.writeErr = canceled("ThrottlingError")
	if _, err := repo.Append(ctx, route, actor, "private-deferred", conflict); err != ErrDeferred {
		t.Fatalf("deferred write returned %v", err)
	}
	if _, err := repo.Append(ctx, route, actor, key, message.Envelope{}); err != ErrInvalid {
		t.Fatalf("invalid preflight returned %v", err)
	}
	fake.writeErr = nil
	// No extra provider work is introduced by optional diagnostics.
	// 可选的诊断不会产生额外的服务商操作。
	if fake.writes != 5 || fake.reads != 5 {
		t.Fatalf("unexpected SDK work: writes %d, reads %d", fake.writes, fake.reads)
	}
	if err := pump.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	logged := strings.TrimSuffix(sink.String(), "\n")
	if strings.Contains(logged, "private-") || strings.Contains(logged, "private_table") {
		t.Fatal("diagnostic leaked provider, resource, or user data")
	}
	lines := strings.Split(logged, "\n")
	if len(lines) != 2 {
		t.Fatalf("expected confirmed+conflict only: %q", logged)
	}
	for i, expected := range [][2]string{{"work_completed", ""}, {"request_rejected", "conflict"}} {
		var decoded map[string]string
		if err := json.Unmarshal([]byte(lines[i]), &decoded); err != nil ||
			decoded["component"] != "storage" || decoded["event"] != expected[0] || decoded["reason"] != expected[1] {
			t.Fatalf("unexpected event %d: %#v, %v", i, decoded, err)
		}
	}
}

type panicReadClient struct{ *fakeClient }

func (p panicReadClient) GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	panic("synthetic receipt lookup panic")
}

func TestAppendDiagnosticsDoNotRecordPanickingReconciliation(t *testing.T) {
	var sink bytes.Buffer
	log, err := logging.New(logging.Config{Level: logging.Full}, &sink)
	if err != nil {
		t.Fatal(err)
	}
	pump, err := logging.NewPump(log, 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	defer func() {
		if err := pump.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	}()
	_, fake := fixture(t)
	fake.writeErr = errors.New("synthetic ambiguous write")
	repo, err := NewRepositoryWithDiagnostics(panicReadClient{fake}, "fixture_table", OutboxLayoutV1, pump)
	if err != nil {
		t.Fatal(err)
	}
	route := topicRoute(t, "tenant", "world", "room")
	msg := msg(t, "message", "synthetic body", 0)
	func() {
		defer func() {
			if got := recover(); got != "synthetic receipt lookup panic" {
				t.Errorf("panic was not propagated: %v", got)
			}
		}()
		_, _ = repo.Append(ctx, route, "actor", "key", msg)
	}()
	if err := pump.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if fake.writes != 1 || sink.Len() != 0 {
		t.Fatal("a panic produced a diagnostic or extra SDK work")
	}
}
