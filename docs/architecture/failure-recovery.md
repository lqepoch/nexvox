# Failure recovery and rollback

Outbox consumers retry at least once with idempotency and tombstones. Recovery refuses stale tenant/membership generation; if stream epoch changed/offset expired, reauthorize and request history where allowed, not a fake success. Do not report delivered from a broker acknowledgment. Rate-limit catch-up separately from live publishing.

Practice a staged restore, broker failover, node eviction and dropped/duplicated control events. Check reproducibility to commit, time and sample count. Roll back gateway images and schema-compatible settings, not destructive storage rollback; new attributes tolerate adjacent versions, migration behind opt-in. Measure RTO/RPO by workload and publish gaps rather than promising zero loss.
