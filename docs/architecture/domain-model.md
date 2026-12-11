# Domain model and invariants

Opaque issuer/account, player, tenant, world, channel, chat session and GameLift player-session IDs are separate. Map verified (issuer, subject) to tenant and account, then bind a character and world only with authoritative game-server context. Channels have typed identifiers, policy, visibility, archival and monotonically versioned membership. Player sessions have expiry and a local revocation generation.

Scopes distinguish player identity, authorized game-server actor, and GM/system operations. Directional block edges may deny communication on either edge; mute limits sends while ban also denies connect/refresh/reconnect and drains active sessions. Use expiry timestamps at read time, not physical TTL deletion. Audit uses actor/subject, tenant, category, correlation and event version; redact secrets and message body by default.
