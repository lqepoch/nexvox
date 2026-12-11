# Channel authorization

Status: proposed for Phase 1 architecture review.

## Decision
One fail-closed policy entry for every action, server-authoritative membership and monotonic invalidation. Hard future-revoke option needs generation fence, not an async unsubscribe alone.

## Consequence and acceptance
Deny while stale, controlled auth/publish races and recovery/history access verified.
