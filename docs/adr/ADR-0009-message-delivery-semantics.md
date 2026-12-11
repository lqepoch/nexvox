# Message delivery states

Status: proposed for Phase 1 architecture review.

## Decision
World streaming is ephemeral/bounded recovery. Protected durable messages atomic accept with outbox and immutable ID, at-least-once retry, client idempotency. No exactly-once claim.

## Consequence and acceptance
Acceptance and dispatch fences; test duplicates, resumption, partitions and delayed revocation.
