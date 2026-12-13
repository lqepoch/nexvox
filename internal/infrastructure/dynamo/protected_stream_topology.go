package dynamo

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	stream "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
)

const (
	protectedTopologyPageLimit = 32
	protectedTopologyMaxPages  = 16
)

type protectedStreamShard struct {
	parent string
	end    string
}

type protectedStreamTopology map[string]protectedStreamShard

// discoverProtectedStream returns a complete, bounded observation or nothing.
// A provider-declared end is a fact about append, not local consumer progress.
// discoverProtectedStream 只返回完整且有界的观察结果，否则不返回拓扑。
// 提供方声明的末端仅证明写入边界，不证明本地消费进度。
func (r *protectedShardLeases) discoverProtectedStream(ctx context.Context, client protectedWorldStreamClient) (protectedStreamTopology, error) {
	if r == nil || ctx == nil || client == nil {
		return nil, ErrInvalid
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	out := make(protectedStreamTopology)
	cursors := make(map[string]bool, protectedTopologyMaxPages)
	var cursor *string
	for range protectedTopologyMaxPages {
		if !protectedCursorLive(ctx) {
			return nil, ErrUnknown
		}
		page, err := client.DescribeStream(ctx, &dynamodbstreams.DescribeStreamInput{
			StreamArn: &r.streamARN, ExclusiveStartShardId: cursor, Limit: aws.Int32(protectedTopologyPageLimit),
		})
		if err != nil || page == nil || !protectedCursorLive(ctx) {
			return nil, ErrUnknown
		}
		description := page.StreamDescription
		if description == nil || aws.ToString(description.StreamArn) != r.streamARN || aws.ToString(description.TableName) != r.sourceTable ||
			description.StreamStatus != stream.StreamStatusEnabled || description.StreamViewType != stream.StreamViewTypeNewAndOldImages ||
			len(description.Shards) > protectedTopologyPageLimit {
			return nil, ErrInvalidWorldWake
		}
		for _, item := range description.Shards {
			id, parent := aws.ToString(item.ShardId), aws.ToString(item.ParentShardId)
			if !validID(id) || parent == id || (item.ParentShardId != nil && !validID(parent)) || item.SequenceNumberRange == nil {
				return nil, ErrInvalidWorldWake
			}
			start := aws.ToString(item.SequenceNumberRange.StartingSequenceNumber)
			end := aws.ToString(item.SequenceNumberRange.EndingSequenceNumber)
			if !validProtectedSequence(start) || (item.SequenceNumberRange.EndingSequenceNumber != nil &&
				(!validProtectedSequence(end) || protectedSequenceAfter(start, end))) {
				return nil, ErrInvalidWorldWake
			}
			if _, found := out[id]; found {
				return nil, ErrInvalidWorldWake
			}
			out[id] = protectedStreamShard{parent: parent, end: end}
		}
		if description.LastEvaluatedShardId == nil {
			if len(out) == 0 || !out.acyclic() {
				return nil, ErrInvalidWorldWake
			}
			return out, nil
		}
		pageEnd := *description.LastEvaluatedShardId
		if !validID(pageEnd) || cursors[pageEnd] || len(description.Shards) == 0 {
			return nil, ErrInvalidWorldWake
		}
		cursors[pageEnd] = true
		cursor = aws.String(pageEnd)
	}
	return nil, ErrInvalidWorldWake
}

func (t protectedStreamTopology) acyclic() bool {
	state := make(map[string]uint8, len(t))
	var visit func(string) bool
	visit = func(id string) bool {
		shard, found := t[id]
		if !found || state[id] == 2 {
			return true
		}
		if state[id] == 1 {
			return false
		}
		state[id] = 1
		if !visit(shard.parent) {
			return false
		}
		state[id] = 2
		return true
	}
	for id := range t {
		if !visit(id) {
			return false
		}
	}
	return true
}

func (r *protectedShardLeases) parentComplete(ctx context.Context, topology protectedStreamTopology, child string) (bool, error) {
	if r == nil || ctx == nil || ctx.Err() != nil {
		return false, ErrInvalid
	}
	entry, found := topology[child]
	if !found {
		return false, ErrInvalidWorldWake
	}
	if entry.parent == "" {
		return true, nil
	}
	// A parent missing from discovery can be trimmed. The exact physical control
	// row is still required; missing state never makes a child a root.
	// 拓扑中缺少的父分片可能已被裁剪；仍必须核验确切控制记录，不能将子分片当作根。
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	parent, err := r.read(ctx, entry.parent)
	if err != nil || !parent.closed {
		return false, err
	}
	if discovered, found := topology[entry.parent]; found && discovered.end != parent.sequence {
		return false, ErrInvalidWorldWake
	}
	return true, nil
}

func (w *ProtectedWorldShard) completeLeasedShard(ctx context.Context) error {
	lease := w.leased.lease
	topology, err := lease.issuer.discoverProtectedStream(ctx, w.client)
	if err != nil {
		return err
	}
	shard, found := topology[w.shardID]
	if !found || w.after != lease.sequence {
		return ErrInvalidWorldWake
	}
	completed, err := lease.issuer.complete(ctx, lease, shard.end)
	if err != nil {
		return err
	}
	w.leased.lease = completed
	return nil
}
