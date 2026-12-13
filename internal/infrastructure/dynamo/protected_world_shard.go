package dynamo

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/arn"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	stream "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// ErrProtectedShardClosed means the provider drained and closed the one pinned shard.
// ErrProtectedShardClosed 表示提供方已排空并关闭唯一固定分片。
var ErrProtectedShardClosed = errors.New("protected World stream shard closed")

// ErrProtectedShardHistoryTrimmed requires durable outbox reconciliation, not a cursor rewind.
// ErrProtectedShardHistoryTrimmed 要求持久发件箱对账，不允许回退游标。
var ErrProtectedShardHistoryTrimmed = errors.New("protected World stream cursor history trimmed")

const protectedWorldMinPollInterval = 100 * time.Millisecond

type protectedWorldStreamClient interface {
	DescribeStream(context.Context, *dynamodbstreams.DescribeStreamInput, ...func(*dynamodbstreams.Options)) (*dynamodbstreams.DescribeStreamOutput, error)
	GetShardIterator(context.Context, *dynamodbstreams.GetShardIteratorInput, ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetShardIteratorOutput, error)
	GetRecords(context.Context, *dynamodbstreams.GetRecordsInput, ...func(*dynamodbstreams.Options)) (*dynamodbstreams.GetRecordsOutput, error)
}

// ProtectedWorldShard owns a single ordered projection for an explicitly verified local provider.
// It is called by one owner; durable checkpoints require explicit restore before polling.
// ProtectedWorldShard 为显式验证的本地提供方拥有一个有序投影。
// 它由一个所有者调用；持久检查点须在轮询前显式恢复。
type ProtectedWorldShard struct {
	appender         *ProtectedWorldAppender
	client           protectedWorldStreamClient
	streamARN        string
	shardID          string
	route            channel.WorldChannelKey
	owner            string
	after, iterator  string
	closed           bool
	started, durable bool
	checkpointFailed bool
	historyTrimmed   bool
	leased           *leasedWorldShard
	dispatch         func(context.Context, channel.WorldChannelKey, message.ID, string) error
}

// OpenProtectedWorldShard binds the appender table, stream, sole shard and one formal host route.
// OpenProtectedWorldShard 绑定写入表、流、唯一分片和一个正式主机路由。
func (a *ProtectedWorldAppender) OpenProtectedWorldShard(ctx context.Context, client protectedWorldStreamClient, streamARN, shardID string,
	route channel.WorldChannelKey, owner, after string,
	dispatch func(context.Context, channel.WorldChannelKey, message.ID, string) error,
) (*ProtectedWorldShard, error) {
	if a == nil || !a.requireRouteGrant || a.requireAudienceGrant || ctx == nil || client == nil || !route.Valid() || !validID(owner) ||
		(after != "" && !validProtectedSequence(after)) || shardID == "" || len(shardID) > 256 || dispatch == nil {
		return nil, ErrInvalid
	}
	if err := a.verifyOwnedWorldShard(ctx, client, streamARN, shardID); err != nil {
		return nil, err
	}
	return &ProtectedWorldShard{appender: a, client: client, streamARN: streamARN, shardID: shardID,
		route: route, owner: owner, after: after, dispatch: dispatch}, nil
}

func (a *ProtectedWorldAppender) verifyOwnedWorldShard(ctx context.Context, client protectedWorldStreamClient, streamARN, shardID string) error {
	source, err := arn.Parse(streamARN)
	if err != nil || source.Service != "dynamodb" || source.Region == "" || source.AccountID == "" {
		return ErrInvalid
	}
	label, ok := strings.CutPrefix(source.Resource, "table/"+a.messages.table+"/stream/")
	if !ok || label == "" || strings.Contains(label, "/") {
		return ErrInvalid
	}
	bounded, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	description, err := client.DescribeStream(bounded, &dynamodbstreams.DescribeStreamInput{StreamArn: &streamARN, Limit: aws.Int32(2)})
	if err != nil || description == nil || bounded.Err() != nil {
		return ErrUnknown
	}
	d := description.StreamDescription
	if d == nil || aws.ToString(d.StreamArn) != streamARN || aws.ToString(d.TableName) != a.messages.table ||
		d.StreamStatus != stream.StreamStatusEnabled || d.StreamViewType != stream.StreamViewTypeNewAndOldImages ||
		d.LastEvaluatedShardId != nil || len(d.Shards) != 1 || aws.ToString(d.Shards[0].ShardId) != shardID {
		return ErrInvalidWorldWake
	}
	return nil
}

// Poll processes at most one page from the exact shard, reopening at its last safe prefix on error.
// A restored reader confirms each advancing checkpoint; neither mode acknowledges peer delivery.
// Poll 从确切分片处理最多一页，出错时从最后的安全前缀重新开始。
// 恢复后的读取器确认每次检查点推进；两种模式都不确认对端投递。
func (w *ProtectedWorldShard) Poll(ctx context.Context) (string, error) {
	if w == nil || w.appender == nil || w.client == nil || ctx == nil {
		return "", ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return w.after, err
	}
	if w.historyTrimmed {
		return w.after, ErrProtectedShardHistoryTrimmed
	}
	if w.checkpointFailed {
		return w.after, ErrUnknown
	}
	if w.closed {
		return w.after, ErrProtectedShardClosed
	}
	w.started = true
	if w.leased != nil {
		if err := w.leased.refresh(ctx); err != nil {
			w.iterator = ""
			return w.after, err
		}
		bounded, cancel := context.WithDeadline(ctx, w.leased.deadline())
		defer cancel()
		ctx = bounded
	}
	read, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	if w.iterator == "" {
		input := &dynamodbstreams.GetShardIteratorInput{
			StreamArn: &w.streamARN, ShardId: &w.shardID, ShardIteratorType: stream.ShardIteratorTypeTrimHorizon,
		}
		if w.after != "" {
			input.ShardIteratorType = stream.ShardIteratorTypeAfterSequenceNumber
			input.SequenceNumber = &w.after
		}
		out, err := w.client.GetShardIterator(read, input)
		if ctx.Err() != nil {
			return w.after, ctx.Err()
		}
		if w.markTrimmed(err) {
			return w.after, ErrProtectedShardHistoryTrimmed
		}
		if err != nil || out == nil || aws.ToString(out.ShardIterator) == "" || read.Err() != nil {
			return w.after, ErrUnknown
		}
		w.iterator = *out.ShardIterator
	}
	page, err := w.client.GetRecords(read, &dynamodbstreams.GetRecordsInput{
		ShardIterator: &w.iterator, Limit: aws.Int32(protectedWorldPageLimit),
	})
	if ctx.Err() != nil {
		w.iterator = ""
		return w.after, ctx.Err()
	}
	if w.markTrimmed(err) {
		return w.after, ErrProtectedShardHistoryTrimmed
	}
	if err != nil || page == nil || read.Err() != nil {
		w.iterator = ""
		return w.after, ErrUnknown
	}
	stop()
	prior := w.after
	var next string
	if w.leased == nil {
		next, err = w.appender.ProcessProtectedWorldPage(ctx, w.route, w.owner, prior, page.Records, w.dispatch)
	} else {
		next, err = w.appender.processProtectedWorldPage(ctx, prior, page.Records, func(wake ProtectedWorldWake) error {
			return w.leased.dispatch(ctx, w.appender, wake)
		})
	}
	if (w.durable || w.leased != nil) && next != prior {
		if persistErr := w.storeCheckpoint(ctx, prior, next); persistErr != nil {
			w.iterator = ""
			// Stop this reader; an uncertain write must be reread by a fresh owner.
			// 停止此读取器；不确定的写入须由新的所有者复核。
			w.checkpointFailed = true
			return prior, errors.Join(err, persistErr)
		}
	}
	w.after = next
	if err != nil {
		w.iterator = ""
		return w.after, err
	}
	w.iterator = aws.ToString(page.NextShardIterator)
	if w.iterator == "" {
		if w.leased != nil {
			if page.NextShardIterator != nil {
				return w.after, ErrInvalidWorldWake
			}
			if err := w.completeLeasedShard(ctx); err != nil {
				return w.after, err
			}
		}
		w.closed = true
		return w.after, ErrProtectedShardClosed
	}
	return w.after, nil
}

func (w *ProtectedWorldShard) markTrimmed(err error) bool {
	var trimmed *stream.TrimmedDataAccessException
	if !errors.As(err, &trimmed) {
		return false
	}
	w.historyTrimmed = true
	w.iterator = ""
	return true
}

// Run polls on one caller-owned lifecycle and stops at the first unresolved result.
// The owner can retain its returned safe sequence and decide whether to resume.
// Run 在单个调用方管理的生命周期内轮询，首次遇到未解决结果即停止。
// 所有者可以保留返回的安全序号并决定是否恢复。
func (w *ProtectedWorldShard) Run(ctx context.Context, interval time.Duration) (string, error) {
	if w == nil || w.appender == nil || w.client == nil || ctx == nil {
		return "", ErrInvalid
	}
	if interval < protectedWorldMinPollInterval || interval > 5*time.Second {
		return w.after, ErrInvalid
	}
	for {
		cursor, err := w.Poll(ctx)
		if err != nil {
			return cursor, err
		}
		pause := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			pause.Stop()
			return cursor, ctx.Err()
		case <-pause.C:
		}
	}
}
