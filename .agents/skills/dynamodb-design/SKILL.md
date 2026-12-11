---
name: dynamodb-design
description: Change durable partitions or mutations in NexVox.
---

# dynamodb-design

- **Use:** Change durable partitions or mutations.
- **Inputs:** access patterns, exact transaction keys, throughput model.
- **Steps:** Plan primary key and shard/time buckets; conditions + idempotent outbox.
- **Checks:** Check GSI eventual semantics, TTL and hotspot risks.
- **Output:** Access-pattern table and recovery/restore evidence.
- **Tests:** DynamoDB Local first, approved cloud separately.
- **Risk / prohibited:** No GSI authority, global counters or claiming exactly once.
- **Reference:** https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html
