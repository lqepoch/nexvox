package dynamo

import (
	"context"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// The permit never comes from a request or a plain read of the lease row.
// 许可不得来自请求，也不得来自对租约记录的普通读取。
type protectedShardPermit struct {
	appender *ProtectedWorldAppender
	lease    protectedShardLease
}

func (a *ProtectedWorldAppender) claimFromShard(ctx context.Context, route channel.WorldChannelKey, id message.ID, lease protectedShardLease, recoverExpired bool) (*ProtectedWorldClaim, error) {
	phase := "pending"
	if recoverExpired {
		phase = "claimed"
	}
	return a.claim(ctx, route, id, lease.owner, phase, &protectedShardPermit{appender: a, lease: lease}, nil)
}

func (p *protectedShardPermit) bound(ctx context.Context, a *ProtectedWorldAppender, _ channel.WorldChannelKey, owner string) (context.Context, context.CancelFunc, error) {
	l := p.lease
	if p.appender != a || a.messages == nil || !a.requireRouteGrant || l.issuer == nil || !l.owned || l.closed ||
		l.issuer.sourceTable != a.messages.table || l.epoch == 0 || !validID(l.shard) || l.owner != owner {
		return nil, nil, ErrInvalid
	}
	until := time.Unix(0, l.until).Add(-l.issuer.clockSkew)
	if ctx.Err() != nil || !time.Now().Before(until) {
		return nil, nil, ErrLeaseLost
	}
	bounded, stop := context.WithDeadline(ctx, until)
	return bounded, stop, nil
}

func (p *protectedShardPermit) condition() types.TransactWriteItem {
	l := p.lease
	r := l.issuer
	return types.TransactWriteItem{ConditionCheck: &types.ConditionCheck{
		TableName: &r.controlTable, Key: r.key(l.shard),
		ConditionExpression: aws.String("#s = :s AND #arn = :arn AND #shard = :shard AND #owner = :owner AND #e = :e AND #until = :until AND attribute_not_exists(#complete)"),
		ExpressionAttributeNames: map[string]string{
			"#s": "schema", "#arn": "arn", "#shard": "shard", "#owner": "owner", "#e": "epoch", "#until": "expires_ns", "#complete": "complete",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":s": str(protectedShardLeaseSchema), ":arn": str(r.streamARN), ":shard": str(l.shard),
			":owner": str(l.owner), ":e": protectedUint(l.epoch), ":until": protectedInt(l.until),
		},
	}}
}
