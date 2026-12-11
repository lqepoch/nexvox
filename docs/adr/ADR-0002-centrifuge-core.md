# Embed Centrifuge OSS

Status: proposed for Phase 1 architecture review.

## Decision
Embed pinned MIT v0.40.1 Go library. OnSubscribe/OnPublish/OnHistory/OnPresence are separate authorization points; prefer app-owned durable send and Node.Publish. Borrow reference docs only.

## Consequence and acceptance
Upstream tag, real local WSS, callbacks, slow client and reconnect tested before gate.
