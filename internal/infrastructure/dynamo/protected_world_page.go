package dynamo

import (
	"context"
	"errors"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	stream "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const protectedWorldPageLimit = 32

// ProcessProtectedWorldPage returns the ordered prefix safe to checkpoint on one verified shard.
// The caller owns the shard iterator and supplies its exact route and formal host method.
// A held record prevents progress past it. This method does not persist the checkpoint.
// ProcessProtectedWorldPage 返回单个已验证分片可安全保存检查点的有序前缀。
// 调用方拥有分片迭代器，并提供确切路由和正式主机方法。
// 未解决的记录会阻止继续推进；本方法不持久化检查点。
func (a *ProtectedWorldAppender) ProcessProtectedWorldPage(
	ctx context.Context,
	route channel.WorldChannelKey,
	owner, after string,
	page []stream.Record,
	dispatch func(context.Context, channel.WorldChannelKey, message.ID, string) error,
) (string, error) {
	if a == nil || !a.requireRouteGrant || ctx == nil || !route.Valid() || !validID(owner) ||
		(after != "" && !validProtectedSequence(after)) || len(page) > protectedWorldPageLimit || dispatch == nil {
		return after, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return after, err
	}
	// Validate the entire sequence before any handoff; a malformed page cannot emit a partial prefix.
	// 在交接前验证整个序列；格式错误的页面不能发出部分前缀。
	predecessor := after
	for _, event := range page {
		if event.Dynamodb == nil {
			return after, ErrInvalidWorldWake
		}
		next := aws.ToString(event.Dynamodb.SequenceNumber)
		if !validProtectedSequence(next) || predecessor != "" && !protectedSequenceAfter(next, predecessor) {
			return after, ErrInvalidWorldWake
		}
		predecessor = next
	}
	for _, event := range page {
		if err := ctx.Err(); err != nil {
			return after, err
		}
		wake, ok, err := DecodeProtectedWorldWake(event)
		if err != nil {
			return after, err
		}
		if ok && wake.Route == route {
			if dispatchErr := dispatch(ctx, wake.Route, wake.MessageID, owner); dispatchErr != nil {
				confirmed, observeErr := a.ConfirmedWorldWake(ctx, wake)
				if !confirmed || observeErr != nil {
					return after, errors.Join(dispatchErr, observeErr)
				}
			}
		}
		if err := ctx.Err(); err != nil {
			return after, err
		}
		after = aws.ToString(event.Dynamodb.SequenceNumber)
	}
	return after, nil
}

func validProtectedSequence(sequence string) bool {
	if len(sequence) == 0 || len(sequence) > 40 || strings.TrimLeft(sequence, "0") == "" {
		return false
	}
	for _, c := range sequence {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func protectedSequenceAfter(next, prior string) bool {
	n := strings.TrimLeft(next, "0")
	p := strings.TrimLeft(prior, "0")
	return len(n) > len(p) || len(n) == len(p) && n > p
}
