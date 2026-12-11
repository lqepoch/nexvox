# Valkey for realtime broker

Status: proposed for Phase 1 architecture review.

## Decision
Valkey Pub/Sub not a durable store, bounded recovery/online state only. Require managed TLS/IAM and topology compatibility proof if chosen.

## Consequence and acceptance
Real two-node fanout, reconnect, primary failover and rotation test; don't assume static credentials.
