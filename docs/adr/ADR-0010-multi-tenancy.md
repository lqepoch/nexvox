# Multi-tenant namespace

Status: proposed for Phase 1 architecture review.

## Decision
Tenant/world from trusted context; no actor-chosen authority or shared unscoped durable keys. Scope every mutation, cursor, presence and authorization read.

## Consequence and acceptance
Cross-tenant same visible names and resource isolation on all transports.
