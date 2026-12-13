package dynamo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/arn"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

const protectedShardLeaseSchema = "nexvox-protected-stream-shard-lease-v1"

type protectedShardLeaseClient interface {
	GetItem(context.Context, *dynamodb.GetItemInput, ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
	PutItem(context.Context, *dynamodb.PutItemInput, ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
}

// The coordination key belongs to the physical stream, not a tenant route.
// 协调键属于物理流，不属于某个租户路由。
type protectedShardLeases struct {
	client       protectedShardLeaseClient
	controlTable string
	sourceTable  string
	streamARN    string
	clockSkew    time.Duration
}

type protectedShardLease struct {
	issuer   *protectedShardLeases
	shard    string
	owner    string
	epoch    uint64
	until    int64
	sequence string
	owned    bool
	closed   bool
}

func newProtectedShardLeases(client protectedShardLeaseClient, controlTable, sourceTable, streamARN string, clockSkew time.Duration) (*protectedShardLeases, error) {
	source, err := arn.Parse(streamARN)
	label, matches := strings.CutPrefix(source.Resource, "table/"+sourceTable+"/stream/")
	if err != nil || source.Service != "dynamodb" || source.Region == "" || source.AccountID == "" || !matches || label == "" || strings.Contains(label, "/") ||
		!validTable(sourceTable) || !validTable(controlTable) || sourceTable == controlTable || client == nil || clockSkew < 0 || clockSkew >= requestBudget {
		return nil, ErrInvalid
	}
	return &protectedShardLeases{client: client, controlTable: controlTable, sourceTable: sourceTable, streamARN: streamARN, clockSkew: clockSkew}, nil
}

func (r *protectedShardLeases) acquire(ctx context.Context, shard, owner string, term time.Duration) (protectedShardLease, error) {
	if r == nil || ctx == nil || !validID(shard) || !validID(owner) || !r.validTerm(term) {
		return protectedShardLease{}, ErrInvalid
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	prior, err := r.read(ctx, shard)
	if err != nil {
		return protectedShardLease{}, err
	}
	if prior.closed {
		return protectedShardLease{}, ErrProtectedShardClosed
	}
	now := time.Now()
	if prior.epoch == math.MaxUint64 || (prior.epoch != 0 && now.Add(-r.clockSkew).UnixNano() < prior.until) {
		return protectedShardLease{}, ErrNotClaimable
	}
	next := protectedShardLease{issuer: r, shard: shard, owner: owner, epoch: prior.epoch + 1, until: now.Add(term).UnixNano(), sequence: prior.sequence, owned: true}
	return r.replace(ctx, prior, next)
}

func (r *protectedShardLeases) renew(ctx context.Context, prior protectedShardLease, term time.Duration) (protectedShardLease, error) {
	if r == nil || !r.validTerm(term) {
		return protectedShardLease{}, ErrInvalid
	}
	next := prior
	next.until = time.Now().Add(term).UnixNano()
	if next.until <= prior.until {
		return protectedShardLease{}, ErrInvalid
	}
	return r.mutate(ctx, prior, next)
}

func (r *protectedShardLeases) checkpoint(ctx context.Context, prior protectedShardLease, sequence string) (protectedShardLease, error) {
	if !validProtectedSequence(sequence) || (prior.sequence != "" && !protectedSequenceAfter(sequence, prior.sequence)) {
		return protectedShardLease{}, ErrInvalid
	}
	next := prior
	next.sequence = sequence
	return r.mutate(ctx, prior, next)
}

func (r *protectedShardLeases) complete(ctx context.Context, prior protectedShardLease, end string) (protectedShardLease, error) {
	if !validProtectedSequence(end) || end != prior.sequence {
		return protectedShardLease{}, ErrInvalidWorldWake
	}
	next := prior
	next.closed = true
	return r.mutate(ctx, prior, next)
}

func (r *protectedShardLeases) validTerm(term time.Duration) bool {
	return term > requestBudget+r.clockSkew && term <= maxLeaseDuration
}

func (r *protectedShardLeases) mutate(ctx context.Context, prior, next protectedShardLease) (protectedShardLease, error) {
	if r == nil || ctx == nil || prior.issuer != r || !prior.owned || prior.epoch == 0 || prior.closed {
		return protectedShardLease{}, ErrInvalid
	}
	// DynamoDB evaluates an exact row condition, not a provider clock. Stop
	// submitting before the local deadline minus the configured pairwise skew.
	// DynamoDB 校验确切的记录条件，不提供服务端时钟判定。扣除配置的节点间偏差后，
	// 在本地截止前停止提交。
	end := time.Unix(0, prior.until).Add(-r.clockSkew)
	bound, stopBound := context.WithTimeout(ctx, requestBudget)
	defer stopBound()
	ctx, stop := context.WithDeadline(bound, end)
	defer stop()
	if !protectedCursorLive(ctx) {
		return protectedShardLease{}, ErrLeaseLost
	}
	return r.replace(ctx, prior, next)
}

func (r *protectedShardLeases) key(shard string) map[string]types.AttributeValue {
	sum := sha256.Sum256([]byte(r.streamARN + "\x00" + shard))
	return map[string]types.AttributeValue{"pk": str("CONTROL#STREAM-SHARD#" + hex.EncodeToString(sum[:])), "sk": str("LEASE")}
}

func (r *protectedShardLeases) read(ctx context.Context, shard string) (protectedShardLease, error) {
	if !protectedCursorLive(ctx) {
		return protectedShardLease{}, ErrUnknown
	}
	key := r.key(shard)
	out, err := r.client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &r.controlTable, Key: key, ConsistentRead: aws.Bool(true)}, singleAttempt)
	if err != nil || out == nil || !protectedCursorLive(ctx) {
		return protectedShardLease{}, ErrUnknown
	}
	if len(out.Item) == 0 {
		return protectedShardLease{}, nil
	}
	item := out.Item
	epochAttr, epochOK := item["epoch"].(*types.AttributeValueMemberN)
	expiryAttr, expiryOK := item["expires_ns"].(*types.AttributeValueMemberN)
	sequenceAttr, sequenceOK := item["sequence"].(*types.AttributeValueMemberS)
	owner := getString(item, "owner")
	closed := false
	fields := 9
	if raw, exists := item["complete"]; exists {
		flag, ok := raw.(*types.AttributeValueMemberBOOL)
		if !ok || flag == nil || !flag.Value {
			return protectedShardLease{}, ErrInvalidWorldWake
		}
		closed, fields = true, fields+1
	}
	if len(item) != fields || !protectedExactKey(item, key) || getString(item, "schema") != protectedShardLeaseSchema ||
		getString(item, "arn") != r.streamARN || getString(item, "shard") != shard || !validID(owner) ||
		!epochOK || epochAttr == nil || !expiryOK || expiryAttr == nil || !sequenceOK || sequenceAttr == nil ||
		((closed || sequenceAttr.Value != "") && !validProtectedSequence(sequenceAttr.Value)) {
		return protectedShardLease{}, ErrInvalidWorldWake
	}
	epoch, epochErr := strconv.ParseUint(epochAttr.Value, 10, 64)
	expiry, expiryErr := strconv.ParseInt(expiryAttr.Value, 10, 64)
	if epochErr != nil || expiryErr != nil || epoch == 0 || expiry <= 0 {
		return protectedShardLease{}, ErrInvalidWorldWake
	}
	return protectedShardLease{issuer: r, shard: shard, owner: owner, epoch: epoch, until: expiry, sequence: sequenceAttr.Value, closed: closed}, nil
}

func (r *protectedShardLeases) replace(ctx context.Context, prior, next protectedShardLease) (protectedShardLease, error) {
	if !protectedCursorLive(ctx) {
		return protectedShardLease{}, ErrUnknown
	}
	row := r.key(next.shard)
	row["schema"], row["arn"], row["shard"] = str(protectedShardLeaseSchema), str(r.streamARN), str(next.shard)
	row["owner"], row["epoch"], row["expires_ns"], row["sequence"] = str(next.owner), protectedUint(next.epoch), protectedInt(next.until), str(next.sequence)
	if next.closed {
		row["complete"] = &types.AttributeValueMemberBOOL{Value: true}
	}
	in := &dynamodb.PutItemInput{TableName: &r.controlTable, Item: row, ConditionExpression: aws.String("attribute_not_exists(pk)")}
	if prior.epoch != 0 {
		in.ConditionExpression = aws.String("#s = :s AND #arn = :arn AND #shard = :shard AND #owner = :owner AND #e = :e AND #until = :until AND #seq = :seq AND attribute_not_exists(#complete)")
		in.ExpressionAttributeNames = map[string]string{"#s": "schema", "#arn": "arn", "#shard": "shard", "#owner": "owner", "#e": "epoch", "#until": "expires_ns", "#seq": "sequence", "#complete": "complete"}
		in.ExpressionAttributeValues = map[string]types.AttributeValue{":s": row["schema"], ":arn": row["arn"], ":shard": row["shard"], ":owner": str(prior.owner), ":e": protectedUint(prior.epoch), ":until": protectedInt(prior.until), ":seq": str(prior.sequence)}
	}
	out, err := r.client.PutItem(ctx, in, singleAttempt)
	if !protectedCursorLive(ctx) {
		return protectedShardLease{}, ErrUnknown
	}
	var conditional *types.ConditionalCheckFailedException
	if errors.As(err, &conditional) {
		return protectedShardLease{}, ErrLeaseLost
	}
	if err != nil || out == nil {
		return protectedShardLease{}, ErrUnknown
	}
	return next, nil
}
