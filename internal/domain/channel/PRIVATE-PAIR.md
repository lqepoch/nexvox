# Private participant pair

`PrivateParticipant` is a tenant ID plus a canonical **local** account ID. Construct participants only after resolving trusted account identities; neither syntax parsing nor a pair grants access. `PrivatePair` compares the tuple (tenant, lower ASCII account, higher ASCII account) without concatenating fields, changing case, or normalizing input. Its zero value is invalid. Self pairs and mixed tenants are rejected.

The same two accounts in one tenant share a pair regardless of who initiated the conversation. A block or unblock is **directional** and must separately record the authoritative actor and counterpart; never infer direction from canonical ordering. `Other` only checks exact structural membership in the pair. Publication, history and recovery still require server-side policy; this primitive creates no route, policy, storage encoding, subscription name, or endpoint.

This keeps the namespace and authorization boundaries from ADR-0010 and ADR-0011. It does not settle moderation propagation, cache fencing, durable delivery, or private channel access semantics.
