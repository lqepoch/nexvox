package dynamo

import (
	"context"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/lqepoch/nexvox/internal/app/durablehistory"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/service/history"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

// One exact, synthetic scope exercises the application's real final fence.
// It is not a protected session authority or an endpoint.
// 一个确切合成作用域用于验证应用的真实最终栅栏；不是受保护会话权威或端点。
type fixtureHistoryAuthority struct {
	actor           history.Actor
	scope           durablehistory.Scope
	visible         map[durablehistory.Candidate]bool
	revoked         bool
	reads, rechecks int
}

func (a *fixtureHistoryAuthority) Authorize(ctx context.Context, actor history.Actor, route channel.WorldChannelKey) (durablehistory.Scope, error) {
	a.reads++
	if err := ctx.Err(); err != nil {
		return durablehistory.Scope{}, err
	}
	if actor != a.actor || route != a.scope.Route || a.revoked {
		return durablehistory.Scope{}, history.ErrNotFound
	}
	return a.scope, nil
}

func (a *fixtureHistoryAuthority) Recheck(ctx context.Context, actor history.Actor, before durablehistory.Scope, items []durablehistory.Candidate) (durablehistory.Scope, error) {
	a.rechecks++
	if err := ctx.Err(); err != nil {
		return durablehistory.Scope{}, err
	}
	if actor != a.actor || before.Route != a.scope.Route || before.Binding.Epoch != a.scope.Binding.Epoch ||
		before.Retained != a.scope.Retained || a.revoked {
		return durablehistory.Scope{}, history.ErrNotFound
	}
	for _, item := range items {
		if !a.visible[item] {
			return durablehistory.Scope{}, history.ErrNotFound
		}
	}
	return a.scope, nil
}

// These narrow fixture bindings call actual DynamoDB readers; the app still
// owns authorization, result validation, ordering, and continuation release.
// 这些测试绑定调用真实 DynamoDB 读取器。权限、结果校验、排序及续页仍由应用负责。
type fixtureHistoryPorts struct {
	layout   HistoryLayout
	reader   *HistoryReader
	hydrator *HistoryHydrator
}

func (p fixtureHistoryPorts) Candidates(ctx context.Context, scope durablehistory.Scope, window history.Filter, after history.Anchor, size uint32) ([]durablehistory.Candidate, error) {
	if scope.Route != p.layout.Route || scope.Binding.Epoch != p.layout.Epoch {
		return nil, history.ErrUnavailable
	}
	rows, err := p.reader.Candidates(ctx, p.layout, HistoryWindow{window.From, window.Through}, HistoryAnchor{after.AcceptedAt, after.ID}, size)
	if err != nil {
		return nil, err
	}
	result := make([]durablehistory.Candidate, len(rows))
	for i, row := range rows {
		result[i] = durablehistory.Candidate{ID: row.ID, AcceptedAt: row.AcceptedAt}
	}
	return result, nil
}

func (p fixtureHistoryPorts) Hydrate(ctx context.Context, route channel.WorldChannelKey, rows []durablehistory.Candidate) ([]message.Envelope, error) {
	if route != p.layout.Route {
		return nil, history.ErrUnavailable
	}
	target := make([]HistoryCandidate, len(rows))
	for i, row := range rows {
		target[i] = HistoryCandidate{row.ID, row.AcceptedAt}
	}
	return p.hydrator.Hydrate(ctx, route, target)
}

type historyBatchCutover struct {
	*historyReadWitness
	afterRead func()
}

func (b *historyBatchCutover) BatchGetItem(ctx context.Context, req *dynamodb.BatchGetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.BatchGetItemOutput, error) {
	out, err := b.historyReadWitness.BatchGetItem(ctx, req, opts...)
	if err == nil && out != nil && b.afterRead != nil {
		b.afterRead()
	}
	return out, err
}

func TestDynamoDBLocalWorldHistoryFinalVisibility(t *testing.T) {
	if os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("requires the pinned DynamoDB Local launcher")
	}
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Second)
	defer cancel()
	table := localfixture.Table(t, ctx, client)
	route := topicRoute(t, "tenant", "world", "history")
	layout := HistoryLayout{Route: route, Epoch: 2, Shards: 1}
	writer := &historyAppendWitness{Client: client, t: t, table: table, layout: layout}
	repo, err := NewRepository(writer, table)
	if err != nil {
		t.Fatal(err)
	}
	old, newest := msg(t, "old", "first synthetic body", 100), msg(t, "newest", "second synthetic body", 101)
	for i, row := range []message.Envelope{old, newest} {
		writer.next = row
		cmd := []string{"first", "second"}[i]
		if receipt, err := repo.Append(ctx, route, "actor", cmd, row); err != nil || receipt.Envelope != row {
			t.Fatalf("seed versioned message and pointer: %v", err)
		}
	}
	k, err := layout.Key(newest.AcceptedAt(), newest.ID())
	if err != nil {
		t.Fatal(err)
	}
	realRead := &historyReadWitness{Client: client, t: t, table: table, partition: k.PartitionKey, messageKeys: map[string]bool{
		messagePartitionKey(route.Tenant(), old.ID()): true, messagePartitionKey(route.Tenant(), newest.ID()): true,
	}}
	query, err := NewHistoryReader(realRead, table)
	if err != nil {
		t.Fatal(err)
	}
	observe := &historyBatchCutover{historyReadWitness: realRead}
	hydrate, err := NewHistoryHydrator(observe, table)
	if err != nil {
		t.Fatal(err)
	}
	window := history.Filter{From: old.AcceptedAt(), Through: newest.AcceptedAt().Add(time.Second)}
	actor := history.Actor{Tenant: route.Tenant(), Subject: "reader"}
	authority := &fixtureHistoryAuthority{actor: actor, scope: durablehistory.Scope{
		Route: route, Binding: durablehistory.Binding{Revision: 7, Epoch: 2}, Retained: window,
	}, visible: map[durablehistory.Candidate]bool{
		{ID: old.ID(), AcceptedAt: old.AcceptedAt()}: true, {ID: newest.ID(), AcceptedAt: newest.AcceptedAt()}: true,
	}}
	ports := fixtureHistoryPorts{layout, query, hydrate}
	app, err := durablehistory.New([]channel.WorldChannelKey{route}, authority, ports, ports, func() time.Time { return window.Through })
	if err != nil {
		t.Fatal(err)
	}
	req := durablehistory.Request{Actor: actor, Route: route, Window: window, PageSize: 1}

	page, err := app.Read(ctx, req)
	if err != nil || !reflect.DeepEqual(page.Messages, []message.Envelope{newest}) ||
		page.Next != (history.Anchor{ID: newest.ID(), AcceptedAt: newest.AcceptedAt()}) || page.Binding != authority.scope.Binding {
		t.Fatalf("approved page did not return exact envelope and continuation input: %v", err)
	}
	if realRead.queryCount != 1 || realRead.hydrateCount != 1 || authority.reads != 1 || authority.rechecks != 1 {
		t.Fatal("approved request did not cross all expected boundaries")
	}

	// Advance authority after the real batch response but before hydration
	// returns to the app. The principal remains permitted under the new revision.
	// 在真实批量响应之后、应用收到载荷之前推进权威版本；该主体在新版本仍有权限。
	observe.afterRead = func() { authority.scope.Binding.Revision++ }
	page, err = app.Read(ctx, req)
	if !errors.Is(err, history.ErrUnavailable) || page.Messages != nil || page.Next != (history.Anchor{}) || page.Binding != (durablehistory.Binding{}) {
		t.Fatalf("stale authorization returned a body or continuation: %v", err)
	}
	if realRead.queryCount != 2 || realRead.hydrateCount != 2 || authority.reads != 2 || authority.rechecks != 2 {
		t.Fatal("revision race did not span a real query/hydration and final fence")
	}

	observe.afterRead = func() { authority.revoked = true }
	page, err = app.Read(ctx, req)
	if !errors.Is(err, history.ErrNotFound) || page.Messages != nil || page.Next != (history.Anchor{}) || page.Binding != (durablehistory.Binding{}) {
		t.Fatalf("revoked authority returned a body or continuation: %v", err)
	}
	if realRead.queryCount != 3 || realRead.hydrateCount != 3 || authority.reads != 3 || authority.rechecks != 3 {
		t.Fatal("revocation did not span a real query/hydration and final fence")
	}
	if _, err := app.Read(ctx, req); !errors.Is(err, history.ErrNotFound) || realRead.queryCount != 3 || realRead.hydrateCount != 3 {
		t.Fatal("request already revoked should not touch history storage")
	}
}
