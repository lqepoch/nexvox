package dynamo

import (
	"context"
	"errors"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
)

const protectedDueOwnerSchema = "nexvox-protected-audience-due-owner-v1"

type protectedDueControl interface {
	UpdateItem(context.Context, *dynamodb.UpdateItemInput, ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
}

// The repair lease follows the trusted route independently of physical shard ownership.
// 修复租约归属可信路由，与物理分片所有权相互独立。
type protectedDueOwners struct {
	client protectedDueControl
	table  string
	source string
	route  channel.WorldChannelKey
	skew   time.Duration
}

type protectedDuePermit struct {
	issuer *protectedDueOwners
	owner  string
	epoch  uint64
	until  int64
}

func newProtectedDueOwners(client protectedDueControl, table, source string, route channel.WorldChannelKey, skew time.Duration) (*protectedDueOwners, error) {
	if client == nil || !validTable(table) || !validTable(source) || table == source ||
		!route.Valid() || skew < 0 || skew >= requestBudget {
		return nil, ErrInvalid
	}
	return &protectedDueOwners{client: client, table: table, source: source, route: route, skew: skew}, nil
}

func (o *protectedDueOwners) scope() string {
	return hash(protectedDueOwnerSchema, o.source, protectedDueScope(o.route, true))
}

func (o *protectedDueOwners) key() map[string]types.AttributeValue {
	return map[string]types.AttributeValue{"pk": str("CONTROL#PROTECTED-DUE#" + o.scope()), "sk": str("LEASE")}
}

func (o *protectedDueOwners) acquire(ctx context.Context, owner string, term time.Duration) (*protectedDuePermit, error) {
	if o == nil || ctx == nil || !validID(owner) || term <= requestBudget+o.skew || term > maxLeaseDuration {
		return nil, ErrInvalid
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	now := time.Now()
	until := now.Add(term).UnixNano()
	in := &dynamodb.UpdateItemInput{
		TableName: &o.table, Key: o.key(), ReturnValues: types.ReturnValueAllNew,
		ConditionExpression: aws.String("attribute_not_exists(#pk) OR (#s = :s AND #scope = :scope AND #expires <= :cutoff AND #epoch < :max)"),
		UpdateExpression:    aws.String("SET #s = :s, #scope = :scope, #owner = :owner, #expires = :expires ADD #epoch :one"),
		ExpressionAttributeNames: map[string]string{
			"#pk": "pk", "#s": "schema", "#scope": "scope", "#owner": "owner", "#expires": "expires_ns", "#epoch": "epoch",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":s": str(protectedDueOwnerSchema), ":scope": str(o.scope()), ":owner": str(owner), ":expires": protectedInt(until),
			":cutoff": protectedInt(now.Add(-o.skew).UnixNano()), ":one": protectedUint(1), ":max": protectedUint(^uint64(0)),
		},
	}
	return o.commit(ctx, in, owner, until, 0)
}

func (o *protectedDueOwners) renew(ctx context.Context, prior *protectedDuePermit, term time.Duration) (*protectedDuePermit, error) {
	if o == nil || ctx == nil || prior == nil || prior.issuer != o || term <= requestBudget+o.skew || term > maxLeaseDuration {
		return nil, ErrInvalid
	}
	now := time.Now()
	until := now.Add(term).UnixNano()
	if !now.Before(prior.end()) || until <= prior.until {
		return nil, ErrLeaseLost
	}
	ctx, stop := context.WithDeadline(ctx, prior.end())
	defer stop()
	ctx, stopBudget := context.WithTimeout(ctx, requestBudget)
	defer stopBudget()
	condition := prior.condition().ConditionCheck
	condition.ExpressionAttributeValues[":next"] = protectedInt(until)
	in := &dynamodb.UpdateItemInput{
		TableName: &o.table, Key: condition.Key, ReturnValues: types.ReturnValueAllNew,
		ConditionExpression: condition.ConditionExpression, UpdateExpression: aws.String("SET #expires = :next"),
		ExpressionAttributeNames: condition.ExpressionAttributeNames, ExpressionAttributeValues: condition.ExpressionAttributeValues,
	}
	return o.commit(ctx, in, prior.owner, until, prior.epoch)
}

func (o *protectedDueOwners) commit(ctx context.Context, in *dynamodb.UpdateItemInput, owner string, until int64, epoch uint64) (*protectedDuePermit, error) {
	if !protectedCursorLive(ctx) {
		return nil, ErrUnknown
	}
	reply, err := o.client.UpdateItem(ctx, in, singleAttempt)
	if !protectedCursorLive(ctx) {
		return nil, ErrUnknown
	}
	var conflict *types.ConditionalCheckFailedException
	if errors.As(err, &conflict) {
		return nil, ErrLeaseLost
	}
	if err != nil || reply == nil {
		return nil, ErrUnknown
	}
	row := reply.Attributes
	next := protectedReadUint(row["epoch"])
	if len(row) != 7 || !protectedExactKey(row, o.key()) || getString(row, "schema") != protectedDueOwnerSchema ||
		getString(row, "scope") != o.scope() || getString(row, "owner") != owner || protectedTime(row["expires_ns"]).UnixNano() != until ||
		next == 0 || (epoch != 0 && next != epoch) {
		return nil, ErrUnknown
	}
	return &protectedDuePermit{issuer: o, owner: owner, epoch: next, until: until}, nil
}

func (p *protectedDuePermit) end() time.Time {
	return time.Unix(0, p.until).Add(-p.issuer.skew)
}

func (p *protectedDuePermit) bound(ctx context.Context, a *ProtectedWorldAppender, route channel.WorldChannelKey, owner string) (context.Context, context.CancelFunc, error) {
	if p == nil || p.issuer == nil || a == nil || a.messages == nil || !a.requireAudienceGrant ||
		p.issuer.source != a.messages.table || p.issuer.route != route || p.owner != owner || p.epoch == 0 {
		return nil, nil, ErrInvalid
	}
	end := p.end()
	if ctx.Err() != nil || !time.Now().Before(end) {
		return nil, nil, ErrLeaseLost
	}
	bounded, cancel := context.WithDeadline(ctx, end)
	return bounded, cancel, nil
}

func (p *protectedDuePermit) condition() types.TransactWriteItem {
	return types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
		TableName: &p.issuer.table, Key: p.issuer.key(),
		ConditionExpression:      aws.String("#s = :s AND #scope = :scope AND #owner = :owner AND #epoch = :epoch AND #expires = :expires"),
		ExpressionAttributeNames: map[string]string{"#s": "schema", "#scope": "scope", "#owner": "owner", "#epoch": "epoch", "#expires": "expires_ns"},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":s": str(protectedDueOwnerSchema), ":scope": str(p.issuer.scope()), ":owner": str(p.owner),
			":epoch": protectedUint(p.epoch), ":expires": protectedInt(p.until),
		},
	}}
}
