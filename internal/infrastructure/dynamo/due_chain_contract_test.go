package dynamo

import (
	"errors"
	"maps"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

var errContractPredicate = errors.New("fixture predicate failed")

type chainRow = map[string]types.AttributeValue
type chainRows map[[2]string]chainRow

// commit models only the small scalar expression subset used in these plans.
// It has no AWS storage, request-token cache, or distributed clock semantics.
// commit 仅模拟这些计划用到的少量标量表达式；不实现 AWS 存储、请求令牌缓存或分布式时钟语义。
func (rows chainRows) commit(t *testing.T, q *dynamodb.TransactWriteItemsInput) error {
	t.Helper()
	if q == nil || len(q.TransactItems) < 2 || len(q.TransactItems) > 4 {
		t.Fatal("fixture transaction escaped expected bounds")
	}
	staged := maps.Clone(rows)
	seen := map[[2]string]bool{}
	for _, a := range q.TransactItems {
		var key [2]string
		var cond, set, table string
		var names map[string]string
		var values, row chainRow
		switch {
		case a.Put != nil:
			key = keyOf(a.Put.Item)
			table = aws.ToString(a.Put.TableName)
			cond = aws.ToString(a.Put.ConditionExpression)
			names, values, row = a.Put.ExpressionAttributeNames, a.Put.ExpressionAttributeValues, a.Put.Item
		case a.Update != nil:
			key = keyOf(a.Update.Key)
			table = aws.ToString(a.Update.TableName)
			cond = aws.ToString(a.Update.ConditionExpression)
			set = aws.ToString(a.Update.UpdateExpression)
			names, values = a.Update.ExpressionAttributeNames, a.Update.ExpressionAttributeValues
		case a.Delete != nil:
			key = keyOf(a.Delete.Key)
			table = aws.ToString(a.Delete.TableName)
			cond = aws.ToString(a.Delete.ConditionExpression)
			names, values = a.Delete.ExpressionAttributeNames, a.Delete.ExpressionAttributeValues
		default:
			t.Fatal("fixture encountered unsupported transaction action")
		}
		if key[0] == "" || key[1] == "" || seen[key] || table != "chain-fixture" || cond == "" {
			t.Fatal("fixture keys overlap, lack a condition or are outside the table")
		}
		seen[key] = true
		current := rows[key]
		if !chainCondition(t, cond, current, names, values) {
			return errContractPredicate
		}
		switch {
		case a.Put != nil:
			staged[key] = maps.Clone(row)
		case a.Update != nil:
			next := maps.Clone(current)
			if next == nil || !strings.HasPrefix(set, "SET ") {
				t.Fatal("fixture cannot evaluate update")
			}
			parts := strings.Split(strings.TrimPrefix(set, "SET "), " REMOVE ")
			if len(parts) > 2 {
				t.Fatal("fixture cannot evaluate update clauses")
			}
			for _, term := range strings.Split(parts[0], ", ") {
				v := strings.Split(term, " = ")
				if len(v) != 2 || names[v[0]] == "" || values[v[1]] == nil {
					t.Fatal("unsupported fixture setter")
				}
				next[names[v[0]]] = values[v[1]]
			}
			if len(parts) == 2 {
				for _, key := range strings.Split(parts[1], ", ") {
					if names[key] == "" {
						t.Fatal("unsupported fixture removal")
					}
					delete(next, names[key])
				}
			}
			staged[key] = next
		case a.Delete != nil:
			delete(staged, key)
		}
	}
	clear(rows)
	maps.Copy(rows, staged)
	return nil
}

func chainCondition(t *testing.T, expression string, row chainRow, names map[string]string, values chainRow) bool {
	t.Helper()
	for _, term := range strings.Split(expression, " AND ") {
		if alias, ok := strings.CutPrefix(term, "attribute_not_exists("); ok {
			alias, ok = strings.CutSuffix(alias, ")")
			if !ok || names[alias] == "" {
				t.Fatal("unsupported fixture attribute test")
			}
			if _, present := row[names[alias]]; present {
				return false
			}
			continue
		}
		f := strings.Fields(term)
		if len(f) != 3 || names[f[0]] == "" || values[f[2]] == nil {
			t.Fatalf("unsupported condition: %s", term)
		}
		a, b := row[names[f[0]]], values[f[2]]
		if a == nil {
			return false
		}
		switch f[1] {
		case "=":
			if !reflect.DeepEqual(a, b) {
				return false
			}
		case "<=", ">":
			l, lok := a.(*types.AttributeValueMemberN)
			r, rok := b.(*types.AttributeValueMemberN)
			if !lok || !rok {
				t.Fatal("unsupported comparison operands")
			}
			x, e1 := strconv.ParseInt(l.Value, 10, 64)
			y, e2 := strconv.ParseInt(r.Value, 10, 64)
			if e1 != nil || e2 != nil {
				t.Fatal("unsupported comparison value")
			}
			if f[1] == "<=" && x > y || f[1] == ">" && x <= y {
				return false
			}
		default:
			t.Fatal("unsupported comparison")
		}
	}
	return true
}

func TestScheduledContractChain(t *testing.T) {
	const table = "chain-fixture"
	route := topicRoute(t, "tenant", "world", "shared")
	c := dueConfig{route.Tenant(), 3, 1}
	p, err := newDuePlanner([32]byte{1}, []dueConfig{c})
	if err != nil {
		t.Fatal(err)
	}
	e := msg(t, "message", "private body", 40)
	accept, err := planScheduledV2Append(p, table, c, route, "actor", "once", e)
	if err != nil {
		t.Fatal(err)
	}
	rows := chainRows{}
	commit := func(q *dynamodb.TransactWriteItemsInput, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		if err := rows.commit(t, q); err != nil {
			t.Fatal(err)
		}
	}
	deny := func(q *dynamodb.TransactWriteItemsInput, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		snapshot := maps.Clone(rows)
		if rows.commit(t, q) != errContractPredicate || !reflect.DeepEqual(rows, snapshot) {
			t.Fatal("failed condition partially changed transaction state")
		}
	}
	commit(accept, nil)
	var invariantReceipt = maps.Clone(accept.TransactItems[2].Put.Item)
	receiptKey := keyOf(invariantReceipt)
	jobKey := keyOf(accept.TransactItems[1].Put.Item)
	messageKey := keyOf(accept.TransactItems[0].Put.Item)
	state := func(s string, rev int, generation int64, when time.Time) {
		t.Helper()
		job := rows[jobKey]
		if getString(job, "state") != s || !reflect.DeepEqual(job[dueMarkerRevisionField], dueMarkerRevision(uint64(rev))) ||
			!reflect.DeepEqual(rows[receiptKey], invariantReceipt) || !reflect.DeepEqual(rows[messageKey], accept.TransactItems[0].Put.Item) {
			t.Fatal("job state/revision or immutable acceptance changed unexpectedly")
		}
		if generation != 0 && !reflect.DeepEqual(job["lease_generation"], number(generation)) {
			t.Fatal("wrong attempt generation")
		}
		total := 0
		for key := range rows {
			if strings.Contains(key[0], "#DUE#") {
				total++
			}
		}
		if when.IsZero() {
			if total != 0 || job["lease_owner"] != nil || job["lease_expires_ns"] != nil || job["lease_due_ns"] != nil {
				t.Fatal("terminal state still discoverable")
			}
			return
		}
		key, err := dueMarkerKey(p, c, e.ID(), when)
		if err != nil {
			t.Fatal(err)
		}
		row := rows[keyOf(key)]
		if total != 1 || getString(row, "message_id") != e.ID().String() ||
			!reflect.DeepEqual(row[dueMarkerRevisionField], dueMarkerRevision(uint64(rev))) {
			t.Fatal("missing, stale, or duplicate marker")
		}
	}
	at := e.AcceptedAt()
	state("pending", 1, 0, at)
	// Skip SDK token caching and retry with a different candidate as on a later logical request.
	// 不模拟 SDK 令牌缓存；使用不同候选来模拟后续逻辑重放。
	other := msg(t, "unused", "private body", 41)
	deny(planScheduledV2Append(p, table, c, route, "actor", "once", other))
	original, err := replay(rows[receiptKey], route, receiptKey[0], getString(invariantReceipt, "intent"), other.Body())
	if err != nil || original.Envelope != e || len(rows) != 4 {
		t.Fatal("logical replay wrote another message or lost original acceptance")
	}

	first := scheduledPending{route, e.ID(), at, 0, 1}
	commit(planScheduledV2Claim(p, table, c, first, "owner-a", at, time.Second))
	expiry := at.Add(time.Second)
	state("leased", 2, 1, expiry)
	deny(planScheduledV2Claim(p, table, c, first, "owner-b", at, time.Second))
	f := scheduledRetryFence{route, e.ID(), "owner-a", 1, 2, expiry}
	guarded := scheduledRetryFence{route, e.ID(), "wrong-owner", 1, 2, expiry}
	retryingAt := at.Add(200 * time.Millisecond)
	due := retryingAt.Add(300 * time.Millisecond)
	deny(planScheduledV2Retry(p, table, c, guarded, retryingAt, 300*time.Millisecond))
	retry, err := planScheduledV2Retry(p, table, c, f, retryingAt, 300*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	// Damage the marker only: the job would pass, but marker revision must abort both legs.
	// 只破坏提示记录：任务条件会通过，但提示版本必须阻止事务的两部分提交。
	oldKey := keyOf(retry.TransactItems[1].Delete.Key)
	old := rows[oldKey]
	rows[oldKey] = maps.Clone(old)
	rows[oldKey][dueMarkerRevisionField] = dueMarkerRevision(1)
	deny(retry, nil)
	rows[oldKey] = old
	commit(retry, nil)
	state("pending", 3, 1, due)
	deny(planScheduledV2Acknowledge(p, table, c, f, retryingAt))
	deny(retry, nil)

	second := scheduledPending{route, e.ID(), due, 1, 3}
	commit(planScheduledV2Claim(p, table, c, second, "owner-b", due, time.Second))
	expiry = due.Add(time.Second)
	state("leased", 4, 2, expiry)
	// Owner A's earlier clock is still before its original expiry, but its generation is stale.
	// 所有者 A 的时钟仍早于原租约到期，但代次已经过期。
	deny(planScheduledV2Acknowledge(p, table, c, f, due))
	final := scheduledRetryFence{route, e.ID(), "owner-b", 2, 4, expiry}
	ack, err := planScheduledV2Acknowledge(p, table, c, final, due.Add(time.Nanosecond))
	if err != nil {
		t.Fatal(err)
	}
	commit(ack, nil)
	state("published", 5, 2, time.Time{})
	deny(ack, nil)
	deny(planScheduledV2Append(p, table, c, route, "actor", "once", other))
	state("published", 5, 2, time.Time{})
}
