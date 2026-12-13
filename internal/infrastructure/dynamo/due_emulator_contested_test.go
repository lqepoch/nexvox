package dynamo

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/lqepoch/nexvox/tests/integration/dynamo/localfixture"
)

// This bounded fixture witnesses transaction exclusivity, not a dispatch grant.
// 此有界夹具验证事务互斥，不代表下发授权。
func TestDynamoDBLocalScheduledContestedClaim(t *testing.T) {
	if os.Getenv("NEXVOX_DYNAMO_LOCAL_TEST") != "1" {
		t.Skip("run the pinned DynamoDB Local fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	client, closeTransport, err := localfixture.Client(os.Getenv("NEXVOX_DYNAMO_LOCAL_PORT"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeTransport)
	table := localfixture.Table(t, ctx, client)
	target := topicRoute(t, "tenant-a", "same-world", "same-room")
	foreign := topicRoute(t, "tenant-b", "same-world", "same-room")
	configA, configB := dueConfig{target.Tenant(), 1, 1}, dueConfig{foreign.Tenant(), 1, 1}
	planner, err := newDuePlanner([32]byte{1}, []dueConfig{configA, configB})
	if err != nil {
		t.Fatal(err)
	}
	e := msg(t, "same-id", "synthetic", 100)
	at := e.AcceptedAt()
	appendA, err := planScheduledV2Append(planner, table, configA, target, "actor", "same-retry-key", e)
	if err != nil {
		t.Fatal(err)
	}
	appendB, err := planScheduledV2Append(planner, table, configB, foreign, "actor", "same-retry-key", e)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []*dynamodb.TransactWriteItemsInput{appendA, appendB} {
		if _, err := client.TransactWriteItems(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	get := func(key chainRow) chainRow {
		t.Helper()
		out, err := client.GetItem(ctx, &dynamodb.GetItemInput{
			TableName: &table, ConsistentRead: aws.Bool(true), Key: chainRow{"pk": key["pk"], "sk": key["sk"]},
		})
		if err != nil {
			t.Fatal(err)
		}
		return out.Item
	}
	equal := func(label string, got, want chainRow) {
		t.Helper()
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("unexpected full row for %s", label)
		}
	}
	reader, err := newDueReader(client, planner, table)
	if err != nil {
		t.Fatal(err)
	}
	read := func() map[dueConfig][]dueHint {
		t.Helper()
		pages, _, err := reader.readTurn(ctx, 0, 2, at, 1, nil)
		if err != nil || len(pages) != 2 {
			t.Fatalf("read two due lanes: %v", err)
		}
		return map[dueConfig][]dueHint{pages[0].lane.config: pages[0].hints, pages[1].lane.config: pages[1].hints}
	}
	want := dueHint{id: e.ID(), when: at, revision: 1}
	hints := read()
	for _, c := range []dueConfig{configA, configB} {
		if len(hints[c]) != 1 || hints[c][0] != want {
			t.Fatal("same aliases were not found in two separate tenant lanes")
		}
	}
	pending := get(appendA.TransactItems[1].Put.Item)
	equal("pending snapshot", pending, appendA.TransactItems[1].Put.Item)
	const contenders = 8
	var requests [contenders]*dynamodb.TransactWriteItemsInput
	tokens, positions := map[string]bool{}, map[[2]string]bool{}
	for i := range requests {
		q, err := planScheduledV2ClaimFromSnapshot(planner, table, dueLane{configA, 0}, target, hints[configA][0], pending,
			fmt.Sprintf("synthetic-owner-%d", i), at, time.Second+time.Duration(i)*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		token, position := aws.ToString(q.ClientRequestToken), keyOf(q.TransactItems[2].Put.Item)
		if tokens[token] || positions[position] {
			t.Fatal("attempts are not distinct transactions")
		}
		tokens[token], positions[position], requests[i] = true, true, q
	}
	var ready, done sync.WaitGroup
	start := make(chan struct{})
	var outcomes [contenders]error
	ready.Add(contenders)
	for i, q := range requests {
		done.Go(func() {
			ready.Done()
			<-start
			_, outcomes[i] = client.TransactWriteItems(ctx, q)
		})
	}
	ready.Wait()
	close(start)
	done.Wait()
	winner, conflicts := -1, 0
	for i, err := range outcomes {
		if err == nil {
			if winner != -1 {
				t.Fatal("more than one transaction won the same pending snapshot")
			}
			winner = i
		} else if !contestedClaimCondition(err) {
			if !contestedClaimConflict(err) {
				t.Fatalf("attempt %d had unknown outcome: %v", i, err)
			}
			conflicts++
		}
	}
	if winner == -1 {
		t.Fatal("no transaction reported confirmed success")
	}
	// If the emulator reports an overlapping transaction conflict, a separate
	// exact stale recheck must fail the job condition after all calls finish.
	// 若模拟器报告并发事务冲突，所有调用结束后原请求必须因陈旧任务条件被拒绝。
	for i, err := range outcomes {
		if err != nil && !contestedClaimCondition(err) {
			_, err := client.TransactWriteItems(ctx, requests[i])
			if !contestedClaimCondition(err) {
				t.Fatalf("overlap loser %d did not become a stale job rejection: %v", i, err)
			}
		}
	}
	winnerQ := requests[winner]
	updateValues := winnerQ.TransactItems[0].Update.ExpressionAttributeValues
	leased := maps.Clone(pending)
	leased["state"], leased["lease_owner"], leased["lease_expires_ns"] = str("leased"), updateValues[":owner"], updateValues[":expires"]
	leased["lease_generation"], leased[dueMarkerRevisionField] = number(1), dueMarkerRevision(2)
	delete(leased, "lease_due_ns")
	equal("winning lease", get(pending), leased)
	if len(get(appendA.TransactItems[3].Put.Item)) != 0 {
		t.Fatal("initial target marker survived")
	}
	for i, q := range requests {
		marker := q.TransactItems[2].Put.Item
		if i == winner {
			equal("winning expiry marker", get(marker), marker)
		} else if len(get(marker)) != 0 {
			t.Fatalf("loser %d left an expiry marker", i)
		}
	}
	for _, leg := range []int{0, 2} {
		item := appendA.TransactItems[leg].Put.Item
		equal("target immutable acceptance", get(item), item)
	}
	for _, leg := range appendB.TransactItems {
		item := leg.Put.Item
		equal("unrelated tenant", get(item), item)
	}
	post := read()
	if len(post[configA]) != 0 || len(post[configB]) != 1 || post[configB][0] != want {
		t.Fatal("claimed target still due or unrelated tenant is no longer due")
	}
	t.Logf("one winning scheduled claim, %d stale losers (%d first-wave transaction conflicts), unrelated tenant unchanged", contenders-1, conflicts)
}

func contestedClaimCondition(err error) bool {
	var cancelled *types.TransactionCanceledException
	return errors.As(err, &cancelled) && len(cancelled.CancellationReasons) == 3 &&
		aws.ToString(cancelled.CancellationReasons[0].Code) == "ConditionalCheckFailed"
}

func contestedClaimConflict(err error) bool {
	var conflict *types.TransactionConflictException
	if errors.As(err, &conflict) {
		return true
	}
	var cancelled *types.TransactionCanceledException
	if errors.As(err, &cancelled) && len(cancelled.CancellationReasons) == 3 {
		for _, reason := range cancelled.CancellationReasons {
			if aws.ToString(reason.Code) == "TransactionConflict" {
				return true
			}
		}
	}
	return false
}
