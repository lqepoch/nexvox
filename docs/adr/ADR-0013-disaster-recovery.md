# Disaster recovery

Status: proposed for Phase 1 architecture review.

## Decision
Single active region, multi-AZ nodes and tested backups. Typed tombstones and idempotent recovery; no zero-loss or global ordering claim.

## Consequence and acceptance
Restore rehearsal, drain on interruption, concurrent failure and evidence of measured RTO/RPO.
