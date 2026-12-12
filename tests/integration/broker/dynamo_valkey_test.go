package broker_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/app/dispatch"
	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
	"github.com/lqepoch/nexvox/internal/infrastructure/dynamo"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

// knownLocalV2Once owns one explicit known-key attempt. No receipt, reread,
// or ambiguous result can reach the witness, and the lease is not returned.
// knownLocalV2Once 管理一次确切键尝试；回执、重读或不明确结果无法触发见证，租约不返回。
func knownLocalV2Once(
	ctx context.Context, leases *dynamo.LeaseRepository, route channel.WorldChannelKey, id message.ID, owner string,
	hydrate func(context.Context, channel.WorldChannelKey, []dynamo.HistoryCandidate) ([]message.Envelope, error),
	witness func(context.Context, channel.WorldChannelKey, []byte) error,
) error {
	claimCtx, cancelClaim := context.WithTimeout(ctx, time.Second)
	claimDeadline, _ := claimCtx.Deadline()
	lease, err := leases.Claim(claimCtx, route.Tenant(), id, owner, 5*time.Second)
	expired := claimCtx.Err() != nil || !time.Now().Before(claimDeadline)
	cancelClaim()
	if err != nil {
		return err
	}
	if expired || lease.Route() != route || lease.MessageID() != id || lease.AcceptedAt().IsZero() || lease.Generation() != 1 {
		return errors.New("unconfirmed first known-key lease")
	}
	// Preserve the received exclusive expiry. Do not rebase it on I/O time.
	// 保留已取得的排他到期时刻，不按网络请求时间重新计算。
	actionCtx, cancelAction := context.WithDeadline(ctx, lease.ExpiresAt().Add(-250*time.Millisecond))
	defer cancelAction()
	deadline, _ := actionCtx.Deadline()
	fresh := func() bool { return actionCtx.Err() == nil && time.Now().Before(deadline) }
	if !fresh() {
		return errors.New("no lease budget for body read")
	}
	bodies, err := hydrate(actionCtx, route, []dynamo.HistoryCandidate{{ID: id, AcceptedAt: lease.AcceptedAt()}})
	if err != nil {
		return err
	}
	if len(bodies) != 1 || bodies[0].ID() != id || !bodies[0].AcceptedAt().Equal(lease.AcceptedAt()) {
		return errors.New("body did not match confirmed lease")
	}
	payload, err := dispatch.EncodePublication(bodies[0])
	if err != nil {
		return err
	}
	if !fresh() {
		return errors.New("no lease budget for publication")
	}
	if err := witness(actionCtx, route, payload); err != nil {
		return err
	}
	if !fresh() {
		return errors.New("unconfirmed publication before settlement")
	}
	settleCtx, cancelSettle := context.WithDeadline(ctx, lease.ExpiresAt())
	defer cancelSettle()
	settleDeadline, _ := settleCtx.Deadline()
	if settleCtx.Err() != nil || !time.Now().Before(settleDeadline) {
		return errors.New("no lease budget for settlement")
	}
	if err := leases.Acknowledge(settleCtx, lease); err != nil {
		return err
	}
	if settleCtx.Err() != nil || !time.Now().Before(settleDeadline) {
		return errors.New("unconfirmed settlement")
	}
	return nil
}

type droppedClaimResponse struct {
	*dynamodb.Client
	calls   int
	applied bool
}

func (d *droppedClaimResponse) UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	d.calls++
	out, err := d.Client.UpdateItem(ctx, in, opts...)
	if err != nil {
		return nil, err
	}
	d.applied = out != nil && len(out.Attributes) > 0
	return nil, errors.New("fixture lost the successful emulator response")
}

func TestDynamoDBLocalV2ToValkeyCrossNode(t *testing.T) {
	bin := os.Getenv("NEXVOX_DYNAMO_VALKEY_SERVER")
	if os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" || bin == "" {
		t.Skip("run the checksum-pinned DynamoDB Local and Valkey launcher")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	table := localfixture.Table(t, ctx, client)
	writer, err := dynamo.NewRepositoryWithLayout(client, table, dynamo.OutboxLayoutV2)
	if err != nil {
		t.Fatal(err)
	}
	leases, err := dynamo.NewLeaseRepositoryWithLayout(client, table, time.Now, dynamo.OutboxLayoutV2)
	if err != nil {
		t.Fatal(err)
	}
	hydrator, err := dynamo.NewHistoryHydrator(client, table)
	if err != nil {
		t.Fatal(err)
	}

	address, password := ownFixtureEndpoint(t)
	launchFixtureBroker(ctx, t, bin, address, password)
	config := fixturePolicy(address, password)
	nodeA, nodeB := fixtureHost(ctx, t, config), fixtureHost(ctx, t, config)
	route, topic := fixtureChannel(t, aTenant)
	peer := fixturePeer(ctx, t, nodeB, aTenant)
	peer.subscribe(ctx, t, topic, true, nil)
	if nodeA.Addr() == nodeB.Addr() {
		t.Fatal("expected distinct application nodes")
	}

	acceptedAt := time.Date(2026, time.December, 11, 0, 0, 7, 1234, time.UTC)
	const body = "Synthetic outbox body: 世界"
	appendKnown := func(raw string) message.Envelope {
		t.Helper()
		id, err := message.ParseID(raw)
		if err != nil {
			t.Fatal(err)
		}
		e, err := message.NewEnvelope(id, body, acceptedAt)
		if err != nil {
			t.Fatal(err)
		}
		r, err := writer.Append(ctx, route, "fixture-actor", raw, e)
		if err != nil || r.Route != route || r.Envelope != e {
			t.Fatalf("durable acceptance did not match: %v", err)
		}
		return e
	}
	row := func(id message.ID) map[string]types.AttributeValue {
		t.Helper()
		out, err := client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: &table, ConsistentRead: aws.Bool(true),
			Key: map[string]types.AttributeValue{
				"pk": &types.AttributeValueMemberS{Value: "TENANT#" + route.Tenant().String() + "#OUTBOX#" + id.String()},
				"sk": &types.AttributeValueMemberS{Value: "OUTBOX"},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return out.Item
	}
	state := func(item map[string]types.AttributeValue) string {
		v, _ := item["state"].(*types.AttributeValueMemberS)
		if v == nil {
			return ""
		}
		return v.Value
	}
	first := appendKnown("fixture-known-v2")
	bodyReads, publishes := 0, 0
	hydrate := func(ctx context.Context, route channel.WorldChannelKey, keys []dynamo.HistoryCandidate) ([]message.Envelope, error) {
		bodyReads++
		return hydrator.Hydrate(ctx, route, keys)
	}
	witness := func(ctx context.Context, gotRoute channel.WorldChannelKey, payload []byte) error {
		publishes++
		if gotRoute != route {
			return errors.New("outbox route changed")
		}
		if err := nodeA.Publish(ctx, gotRoute, payload); err != nil {
			return err
		}
		reply, err := peer.next(ctx)
		if err != nil {
			return err
		}
		if reply.Id != 0 || reply.Error != nil || reply.Push == nil || reply.Push.Channel != topic || reply.Push.Pub == nil {
			return errors.New("owned WebSocket did not see the exact channel push")
		}
		var got struct {
			ID   string    `json:"message_id"`
			Body string    `json:"body"`
			At   time.Time `json:"accepted_at"`
		}
		if err := json.Unmarshal(reply.Push.Pub.Data, &got); err != nil {
			return err
		}
		if got.ID != first.ID().String() || got.Body != first.Body() || !got.At.Equal(first.AcceptedAt()) {
			return errors.New("WebSocket message differs from immutable acceptance")
		}
		return nil
	}
	if err := knownLocalV2Once(ctx, leases, route, first.ID(), "fixture-owner", hydrate, witness); err != nil {
		t.Fatal(err)
	}
	finished := row(first.ID())
	if state(finished) != "published" || finished["lease_owner"] != nil || finished["lease_expires_ns"] != nil {
		t.Fatal("broker confirmation did not settle exact outbox row")
	}

	uncertain := appendKnown("fixture-lost-claim")
	fault := &droppedClaimResponse{Client: client}
	lost, err := dynamo.NewLeaseRepositoryWithLayout(fault, table, time.Now, dynamo.OutboxLayoutV2)
	if err != nil {
		t.Fatal(err)
	}
	if err := knownLocalV2Once(ctx, lost, route, uncertain.ID(), "fixture-loss", hydrate, witness); !errors.Is(err, dynamo.ErrUnknown) || !fault.applied || fault.calls != 1 || bodyReads != 1 || publishes != 1 {
		t.Fatal("lost real lease response retried, read body, or attempted publication")
	}
	if state(row(uncertain.ID())) != "leased" {
		t.Fatal("expected a real applied but unconfirmed claim left for expiry")
	}
}
