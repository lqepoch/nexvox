# DynamoDB durable authority

Status: proposed for Phase 1 architecture review.

## Decision
Scoped keys, conditions and transactional outbox; GSIs discovery only, TTL asynchronous. Hot channels partitioned without claiming global order.

## Consequence and acceptance
Conditional race, expiry, outage, replay and backup/restore gates.
