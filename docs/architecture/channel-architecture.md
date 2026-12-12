# Channel and moderation policy

Policy groups: announcement, world/cross-world, trade, map/proximity, faction, party/raid, guild/alliance, direct, system, GM and custom. Each group defines who creates, publishes, lists presence, sees history and archives. Server bindings own membership writes/sync, use expected versions and monotonic tombstones. User routing grants and physical broker topic strings differ: callers cannot self-authorize by knowing a topic.

Check channel/tenant/actor in subscribe, publish, history, presence, recovery, admin and system broadcasts. Apply current bilateral block/privacy at private acceptance and dispatch fences; delivery already seen cannot be retracted. Public display filter is client-side by default; strict server filtering must use bounded node-local indexes and separate capacity evidence. Revocation invalidates long-lived sessions and recovery, not just the next JWT login.

See [Alliance and Trade acceptance](alliance-trade-acceptance.md) for the held kinds, open ownership decisions, and evidence required before implementation.
