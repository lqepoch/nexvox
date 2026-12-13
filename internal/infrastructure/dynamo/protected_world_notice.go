package dynamo

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	stream "github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

// ErrInvalidWorldWake reports an apparent protected intent record with inconsistent scope.
// ErrInvalidWorldWake 表示疑似受保护意图记录的范围不一致。
var ErrInvalidWorldWake = errors.New("invalid protected World intent wake")

// ProtectedWorldWake contains a routing hint, never authority, content, or a receipt.
// ProtectedWorldWake 仅包含路由提示，不包含授权、消息内容或回执。
type ProtectedWorldWake struct {
	Route            channel.WorldChannelKey
	MessageID        message.ID
	revision         uint64
	audienceRevision uint64
	accepted         string
}

// DecodeProtectedWorldWake accepts guarded pending inserts from a caller-verified stream.
// DecodeProtectedWorldWake 接受来自调用方已核验数据流且受栅栏约束的待处理插入。
func DecodeProtectedWorldWake(event stream.Record) (ProtectedWorldWake, bool, error) {
	var empty ProtectedWorldWake
	if event.EventName != stream.OperationTypeInsert || event.Dynamodb == nil {
		return empty, false, nil
	}
	image := event.Dynamodb
	pk, ok := image.Keys["pk"].(*stream.AttributeValueMemberS)
	if !ok || pk == nil || !strings.HasPrefix(pk.Value, "TENANT#") || !strings.Contains(pk.Value, "#PROTECTED-OUTBOX#") {
		return empty, false, nil
	}
	key, row := streamValues(image.Keys), streamValues(image.NewImage)
	if len(key) != 2 || row == nil || getString(row, "schema") != protectedWorldOutboxSchema {
		return empty, false, ErrInvalidWorldWake
	}
	if _, guarded := row["send_grant_revision"]; !guarded {
		return empty, false, nil
	}
	t, te := channel.ParseTenantID(getString(row, "tenant"))
	w, we := channel.ParseWorldID(getString(row, "world"))
	c, ce := channel.ParseChannelID(getString(row, "channel"))
	id, ie := message.ParseID(getString(row, "message_id"))
	route, re := channel.NewWorldChannelKey(t, w, c)
	_, physical := protectedWorldAddresses(t, id)
	exact := map[string]types.AttributeValue{"pk": str(physical), "sk": str(outboxSK)}
	stamp := getString(row, "accepted_at")
	at, ae := time.Parse(time.RFC3339Nano, stamp)
	revision := protectedReadUint(row["send_grant_revision"])
	if te != nil || we != nil || ce != nil || ie != nil || re != nil || ae != nil || at.IsZero() ||
		len(row) != 10 || getString(row, "state") != "pending" || revision == 0 ||
		!protectedExactKey(key, exact) || !protectedExactKey(row, exact) {
		return empty, false, ErrInvalidWorldWake
	}
	return ProtectedWorldWake{Route: route, MessageID: id, revision: revision, accepted: stamp}, true, nil
}

// ConfirmedWorldWake verifies only a durable broker confirmation for the exact known wake.
// It does not grant authority, claim a row, retry an attempt, or prove peer delivery.
// ConfirmedWorldWake 仅核验确切唤醒对应的持久中间件确认。
// 它不授予权限、不认领记录、不重试尝试，也不证明对端已收到消息。
func (a *ProtectedWorldAppender) ConfirmedWorldWake(ctx context.Context, wake ProtectedWorldWake) (bool, error) {
	if a == nil || !a.requireRouteGrant || ctx == nil || !wake.Route.Valid() || wake.MessageID.String() == "" ||
		wake.revision == 0 || wake.accepted == "" {
		return false, ErrInvalid
	}
	ctx, stop := context.WithTimeout(ctx, requestBudget)
	defer stop()
	if ctx.Err() != nil {
		return false, ErrUnknown
	}
	_, physical := protectedWorldAddresses(wake.Route.Tenant(), wake.MessageID)
	key := map[string]types.AttributeValue{"pk": str(physical), "sk": str(outboxSK)}
	out, err := a.client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &a.messages.table, Key: key, ConsistentRead: aws.Bool(true),
	}, singleAttempt)
	deadline, _ := ctx.Deadline()
	if err != nil || out == nil || ctx.Err() != nil || !time.Now().Before(deadline) {
		return false, ErrUnknown
	}
	row := out.Item
	schema := protectedWorldOutboxSchema
	if a.requireAudienceGrant {
		if wake.audienceRevision == 0 || wake.audienceRevision != protectedReadUint(row["audience_revision"]) {
			return false, nil
		}
		schema = protectedAudienceOutboxSchema
	} else if wake.audienceRevision != 0 || row["audience_revision"] != nil {
		return false, nil
	}
	if !protectedExactKey(row, key) || getString(row, "schema") != schema ||
		getString(row, "tenant") != wake.Route.Tenant().String() || getString(row, "world") != wake.Route.World().String() ||
		getString(row, "channel") != wake.Route.Channel().String() || getString(row, "message_id") != wake.MessageID.String() ||
		getString(row, "accepted_at") != wake.accepted || protectedReadUint(row["send_grant_revision"]) != wake.revision {
		return false, nil
	}
	return getString(row, "state") == "broker-confirmed" && validID(getString(row, "claim_owner")) &&
		validID(getString(row, "claim_nonce")) && !protectedTime(row["claim_until_ns"]).IsZero(), nil
}
