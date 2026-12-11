package dynamo

import (
	"context"
	"errors"
	"io"
	"maps"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

type inputRecord struct {
	item map[string]types.AttributeValue
	last *dynamodb.UpdateItemInput
}

type leaseFake struct {
	mu       sync.Mutex
	rows     map[[2]string]inputRecord
	calls    int
	override func(context.Context, *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error)
}

func (f *leaseFake) UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	checkBudget(ctx, opts...)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.override != nil {
		return f.override(ctx, in)
	}
	k := keyOf(in.Key)
	record, ok := f.rows[k]
	row := record.item
	v := in.ExpressionAttributeValues
	if !ok || getString(row, "schema") != getString(v, ":schema") ||
		getString(row, "tenant") != getString(v, ":tenant") || getString(row, "message_id") != getString(v, ":message") {
		return nil, &types.ConditionalCheckFailedException{}
	}
	generation, _ := readNumber(row, "lease_generation")
	expires, _ := readNumber(row, "lease_expires_ns")
	due, _ := readNumber(row, "lease_due_ns")
	now, _ := readNumber(v, ":now")
	state := getString(row, "state")
	switch *in.ConditionExpression {
	case claimIf:
		if generation >= maxLeaseAttempts ||
			!(state == "pending" && due <= now || state == "leased" && expires <= now) {
			return nil, &types.ConditionalCheckFailedException{}
		}
		row["state"], row["lease_generation"] = str("leased"), number(generation+1)
		row["lease_expires_ns"], row["lease_owner"] = v[":expires"], v[":owner"]
		delete(row, "lease_due_ns")
	case finishIf:
		wantedGeneration, _ := readNumber(v, ":generation")
		wantedExpiry, _ := readNumber(v, ":expires")
		if state != "leased" || getString(row, "lease_owner") != getString(v, ":owner") ||
			generation != wantedGeneration || expires != wantedExpiry || expires <= now {
			return nil, &types.ConditionalCheckFailedException{}
		}
		row["state"] = v[":target"]
		delete(row, "lease_owner")
		delete(row, "lease_expires_ns")
		if *in.UpdateExpression == retryUpdate {
			row["lease_due_ns"] = v[":due"]
		} else {
			delete(row, "lease_due_ns")
		}
	case exhaustIf:
		if state != "leased" || generation != maxLeaseAttempts || expires > now {
			return nil, &types.ConditionalCheckFailedException{}
		}
		row["state"] = str("exhausted")
		delete(row, "lease_owner")
		delete(row, "lease_expires_ns")
		delete(row, "lease_due_ns")
	default:
		return nil, errors.New("unexpected expression")
	}
	f.rows[k] = inputRecord{item: row, last: in}
	out := &dynamodb.UpdateItemOutput{}
	if in.ReturnValues == types.ReturnValueAllNew {
		out.Attributes = maps.Clone(row)
	}
	return out, nil
}

func liveFixture(t *testing.T) (*LeaseRepository, *leaseFake, *atomic.Int64, channel.WorldChannelKey, message.Envelope) {
	t.Helper()
	route := topicRoute(t, "tenant-a", "world", "room")
	e := msg(t, "msg", "body not in outbox", 0)
	clock := &atomic.Int64{}
	clock.Store(e.AcceptedAt().UnixNano())
	writer, tx := fixture(t)
	_, err := writer.Append(t.Context(), route, "actor", "idem", e)
	if err != nil {
		t.Fatal(err)
	}
	f := &leaseFake{rows: make(map[[2]string]inputRecord)}
	for k, row := range tx.rows {
		f.rows[k] = inputRecord{item: maps.Clone(row)}
	}
	r, err := NewLeaseRepository(f, "NexVox_Test", func() time.Time { return time.Unix(0, clock.Load()) })
	if err != nil {
		t.Fatal(err)
	}
	return r, f, clock, route, e
}

func mustLease(t *testing.T, r *LeaseRepository, route channel.WorldChannelKey, id message.ID, owner string) Lease {
	t.Helper()
	claim, err := r.Claim(t.Context(), route.Tenant(), id, owner, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return claim
}

func wantState(t *testing.T, f *leaseFake, route channel.WorldChannelKey, id message.ID, want string) inputRecord {
	t.Helper()
	record := f.rows[[2]string{messagePartitionKey(route.Tenant(), id), outboxSK}]
	if got := getString(record.item, "state"); got != want {
		t.Fatalf("outbox state = %q, want %q", got, want)
	}
	return record
}

func verifyAttributes(t *testing.T, in *dynamodb.UpdateItemInput) {
	t.Helper()
	combined := *in.ConditionExpression + " " + *in.UpdateExpression
	names := regexp.MustCompile(`#[a-z]+`).FindAllString(combined, -1)
	values := regexp.MustCompile(`:[a-z]+`).FindAllString(combined, -1)
	usedNames, usedValues := map[string]bool{}, map[string]bool{}
	for _, s := range names {
		usedNames[s] = true
		if in.ExpressionAttributeNames[s] == "" {
			t.Fatalf("missing name binding %s", s)
		}
	}
	for _, s := range values {
		usedValues[s] = true
		if in.ExpressionAttributeValues[s] == nil {
			t.Fatalf("missing value binding %s", s)
		}
	}
	if len(usedNames) != len(in.ExpressionAttributeNames) || len(usedValues) != len(in.ExpressionAttributeValues) {
		t.Fatal("unused expression attributes would be rejected by DynamoDB")
	}
}

func TestConditionalLifecycleReusesAppendSchema(t *testing.T) {
	r, f, clock, route, e := liveFixture(t)
	first := mustLease(t, r, route, e.ID(), "owner")
	if first.Route() != route || first.MessageID() != e.ID() || first.Generation() != 1 ||
		!first.AcceptedAt().Equal(e.AcceptedAt()) || first.ExpiresAt().UnixNano() != clock.Load()+int64(time.Second) {
		t.Fatal("claim did not preserve route, stable message identity and exact lease")
	}
	last := wantState(t, f, route, e.ID(), "leased").last
	if last == nil || keyOf(last.Key) != ([2]string{messagePartitionKey(route.Tenant(), e.ID()), outboxSK}) ||
		*last.TableName != "NexVox_Test" || last.ReturnValues != types.ReturnValueAllNew ||
		last.ReturnValuesOnConditionCheckFailure != types.ReturnValuesOnConditionCheckFailureNone ||
		!strings.Contains(*last.UpdateExpression, "if_not_exists(#generation, :zero) + :one") ||
		!strings.Contains(*last.ConditionExpression, "#due <= :now") {
		t.Fatalf("unexpected AWS claim contract: %+v", last)
	}
	verifyAttributes(t, last)
	_, err := r.Claim(t.Context(), route.Tenant(), e.ID(), "other-writer", time.Second)
	expect(t, err, ErrNotClaimable)
	expect(t, r.Retry(t.Context(), first, 20*time.Millisecond), nil)
	last = wantState(t, f, route, e.ID(), "pending").last
	verifyAttributes(t, last)
	if !strings.Contains(*last.ConditionExpression, "#owner = :owner AND #generation = :generation AND #expires = :expires AND #expires > :now") ||
		!strings.Contains(*last.UpdateExpression, "#due = :due") {
		t.Fatal("retry missing due time or owner/generation/expiry fences")
	}
	clock.Add(int64(20*time.Millisecond) - 1)
	_, err = r.Claim(t.Context(), route.Tenant(), e.ID(), "owner", time.Second)
	expect(t, err, ErrNotClaimable)
	clock.Add(1)
	second := mustLease(t, r, route, e.ID(), "owner")
	expect(t, r.Acknowledge(t.Context(), first), ErrLeaseLost)
	if second.Generation() != 2 {
		t.Fatal("reused generation despite new lease")
	}
	foreign, _ := NewLeaseRepository(f, "NexVox_Test", func() time.Time { return time.Unix(0, clock.Load()) })
	calls := f.calls
	expect(t, foreign.Acknowledge(t.Context(), second), ErrLeaseLost)
	if f.calls != calls {
		t.Fatal("foreign lease reached provider")
	}
	expect(t, r.Acknowledge(t.Context(), second), nil)
	last = wantState(t, f, route, e.ID(), "published").last
	verifyAttributes(t, last)
	if getString(last.ExpressionAttributeValues, ":target") != "published" {
		t.Fatal("acknowledgment did not target publication")
	}
	expect(t, r.Retry(t.Context(), second, time.Second), ErrLeaseLost)
	_, err = r.Claim(t.Context(), route.Tenant(), e.ID(), "owner", time.Second)
	expect(t, err, ErrNotClaimable)
	if getString(f.rows[[2]string{messagePartitionKey(route.Tenant(), e.ID()), messageSK}].item, "body") != e.Body() {
		t.Fatal("outbox settlement modified durable message")
	}
}

func TestExactExpiryClockRollbackAndFinalAttempt(t *testing.T) {
	for _, crash := range []bool{false, true} {
		name := "retry exhaustion"
		if crash {
			name = "crash exhaustion"
		}
		t.Run(name, func(t *testing.T) {
			r, f, clock, route, e := liveFixture(t)
			var claim Lease
			for i := 1; i <= maxLeaseAttempts; i++ {
				claim = mustLease(t, r, route, e.ID(), "same-owner")
				if claim.Generation() != int64(i) {
					t.Fatalf("attempt = %d, want %d", claim.Generation(), i)
				}
				if i < maxLeaseAttempts {
					clock.Store(claim.ExpiresAt().UnixNano())
					expect(t, r.Acknowledge(t.Context(), claim), ErrLeaseLost)
					clock.Add(-1)
					expect(t, r.Retry(t.Context(), claim, time.Second), ErrLeaseLost)
				}
			}
			expect(t, r.ExhaustExpired(t.Context(), route.Tenant(), e.ID()), ErrNotClaimable)
			if crash {
				clock.Store(claim.ExpiresAt().UnixNano())
				_, err := r.Claim(t.Context(), route.Tenant(), e.ID(), "next", time.Second)
				expect(t, err, ErrNotClaimable)
				expect(t, r.ExhaustExpired(t.Context(), route.Tenant(), e.ID()), nil)
			} else {
				expect(t, r.Retry(t.Context(), claim, time.Second), nil)
			}
			last := wantState(t, f, route, e.ID(), "exhausted").last
			verifyAttributes(t, last)
			expect(t, r.Acknowledge(t.Context(), claim), ErrLeaseLost)
			expect(t, r.ExhaustExpired(t.Context(), route.Tenant(), e.ID()), ErrNotClaimable)
		})
	}
}

func TestPartialOrAmbiguousProviderResponsesNeverGrantLease(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fault func(in *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error)
		want  error
	}{
		{"network", func(*dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
			return nil, io.ErrUnexpectedEOF
		}, ErrUnknown},
		{"empty", func(*dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
			return &dynamodb.UpdateItemOutput{}, nil
		}, ErrUnknown},
		{"foreign data", func(in *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
			return &dynamodb.UpdateItemOutput{Attributes: map[string]types.AttributeValue{"tenant": str("foreign"), "lease_generation": number(1)}}, nil
		}, ErrCorrupt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, f, _, route, e := liveFixture(t)
			f.override = func(_ context.Context, in *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
				return tc.fault(in)
			}
			l, err := r.Claim(t.Context(), route.Tenant(), e.ID(), "worker", time.Second)
			expect(t, err, tc.want)
			if l != (Lease{}) || f.calls != 1 {
				t.Fatal("failed provider admitted a claim or was retried")
			}
		})
	}
	r, f, clock, route, e := liveFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.override = func(context.Context, *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
		cancel()
		return nil, io.ErrUnexpectedEOF
	}
	_, err := r.Claim(ctx, route.Tenant(), e.ID(), "worker", time.Second)
	expect(t, err, ErrUnknown)
	expect(t, err, context.Canceled)
	_, err = r.Claim(ctx, route.Tenant(), e.ID(), "worker", time.Second)
	expect(t, err, context.Canceled)
	if f.calls != 1 {
		t.Fatal("canceled call reached provider")
	}
	clock.Store(0)
	_, err = r.Claim(t.Context(), route.Tenant(), e.ID(), "worker", time.Second)
	expect(t, err, ErrInvalid)
}

func TestConcurrentClaimAndTenantIsolation(t *testing.T) {
	r, f, _, route, e := liveFixture(t)
	other := topicRoute(t, "other", "world", "room")
	_, err := r.Claim(t.Context(), other.Tenant(), e.ID(), "worker", time.Second)
	expect(t, err, ErrNotClaimable)
	if len(f.rows) != 3 {
		t.Fatal("claim upserted a missing or foreign outbox item")
	}
	if _, err := NewLeaseRepository(f, "x", time.Now); !errors.Is(err, ErrInvalid) {
		t.Fatal("invalid table accepted")
	}
	if _, err := r.Claim(t.Context(), route.Tenant(), e.ID(), "bad worker", time.Second); !errors.Is(err, ErrInvalid) {
		t.Fatal("invalid owner accepted")
	}
	if _, err := r.Claim(t.Context(), route.Tenant(), e.ID(), "worker", maxLeaseDuration+1); !errors.Is(err, ErrInvalid) {
		t.Fatal("invalid lease duration accepted")
	}
	if err := r.Retry(t.Context(), Lease{}, maxRetryDelay+1); !errors.Is(err, ErrInvalid) {
		t.Fatal("invalid retry delay accepted")
	}
	var wg sync.WaitGroup
	var successes atomic.Int64
	for range 24 {
		wg.Go(func() {
			_, err := r.Claim(t.Context(), route.Tenant(), e.ID(), "worker", time.Second)
			switch {
			case err == nil:
				successes.Add(1)
			case !errors.Is(err, ErrNotClaimable):
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if successes.Load() != 1 {
		t.Fatalf("simultaneous claims succeeded %d times", successes.Load())
	}
}
