package dynamo

import (
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/lqepoch/nexvox/internal/domain/channel"
	"github.com/lqepoch/nexvox/internal/domain/message"
)

const outboxV2Schema = "nexvox-outbox-v2"

// OutboxLayout fixes the outbox keyspace at repository construction. It does
// not change message keys, receipt keys, or the durable intent representation.
// OutboxLayout 在仓库构造时固定发件箱键空间，不改变消息键、回执键或持久化意图表示。
type OutboxLayout uint8

const (
	// OutboxLayoutV1 keeps outbox rows alongside messages in one partition.
	// OutboxLayoutV1 在消息分区内保留发件箱记录，也是默认布局。
	OutboxLayoutV1 OutboxLayout = iota

	// OutboxLayoutV2 uses a dedicated metadata-only outbox partition.
	// OutboxLayoutV2 仅在独立的发件箱分区内保存元数据。
	OutboxLayoutV2
)

func (l OutboxLayout) valid() bool { return l == OutboxLayoutV1 || l == OutboxLayoutV2 }

func (l OutboxLayout) address(tenant channel.TenantID, id message.ID) (pk, schema string) {
	if l == OutboxLayoutV2 {
		return "TENANT#" + tenant.String() + "#OUTBOX#" + id.String(), outboxV2Schema
	}
	return messagePartitionKey(tenant, id), schemaVersion
}

func messagePartitionKey(tenant channel.TenantID, id message.ID) string {
	return "TENANT#" + tenant.String() + "#MESSAGE#" + id.String()
}

func (l OutboxLayout) writeToken(table, receiptPK, messagePK, outboxPK, intent, acceptedAt string) string {
	if l == OutboxLayoutV2 {
		// The SDK token describes the exact physical transaction, unlike the durable intent digest.
		// SDK 令牌对应确切的物理事务，不同于持久化意图的摘要。
		return hash(table, receiptPK, messagePK, outboxPK, outboxV2Schema, intent, acceptedAt)[:32]
	}
	// Preserve the existing v1 wire token for byte-identical retries.
	// 保留原有 v1 传输令牌，确保相同请求的字节级重试。
	return hash(table, receiptPK, messagePK, intent, acceptedAt)[:32]
}

func validV2OutboxMetadata(row map[string]types.AttributeValue) bool {
	for field := range row {
		switch field {
		case "pk", "sk", "schema", "tenant", "world", "channel", "message_id", "accepted_at", "state",
			"lease_owner", "lease_generation", "lease_expires_ns", "lease_due_ns":
		default:
			return false
		}
	}
	return true
}
