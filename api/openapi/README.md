# NexVox HTTP contracts

- [v1 message and self-connection contract](nexvox-v1.json): unchanged World send/history plus the protected player's observed chat connection inventory and targeted close. A protected application bearer is required for connection management; 202 confirms acceptance only, a 503 does not confirm or disprove closure, and a partial list is not proof of offline status.
- [Local opt-in channel operations](nexvox-local-opt-in.json): channel operations, local moderation and owner privacy settings, available in the explicit local devhost only when the corresponding owner-only fixture is configured. Use the listener address the process announces; the spec does not identify a deployed server. These operations are not advertised by the checked-in SDKs or supported in production profiles.

The broadcast responses describe broker acknowledgment only. Neither broadcast accepts an idempotency key or can safely replay an unconfirmed publication. Legacy World `/messages` is separate; its compatibility path is not counted in the World direct quota.

Trade management uses its own scoped service bearer. Alliance, Guild, Party and Raid each require their own scoped game-writer bearer and a body `commandId`: reconciling an uncertain command means replaying the exact authorized intent with the same ID and revisions, not issuing a fresh command. Revision values are exact unsigned integers; use a number codec that preserves all digits instead of rounding them through binary64. A membership receipt is historical, not evidence of current membership or termination of old subscriptions.

Go tests in this directory check the documented routes, credential roles and observable wire outcomes. They do not generate or publish clients.

The privacy settings route is separately opt-in. GET exposes only the verified account’s outgoing blocked peer IDs and edge revisions, with no incoming, aggregate, audit or messaging state. POST requires one `Idempotency-Key` plus the exact peer, change and expected revision. After an uncertain result, replay only that same command while still authorized. This contract does not enable the route in a runtime by itself.

Timed World mute requires its own operator bearer and exact scope, with a
single `Idempotency-Key` header. A successful receipt is historical: replay does
not restart the timer. The separate unmute operation authorizes an explicit
clear and shares the same command-key domain; zero duration is not a clear.
Only new sends are checked, on the direct and legacy
World paths alike. The local contract does not advertise moderation to SDKs or
turn on the route in any runtime.

Map and Proximity assignment commands require separate game-writer credentials
and use independent revision and receipt state. The exact character and world
must match the owner fixture. Send a configured destination ID or an explicit
`null` to clear the slot; omission is not a clear operation.

An ordinary System announcement takes only a body from its separately
authorized service writer. The local spec's `x-nexvox-native-payload` points to
the server-authored version 2 frame sent to the independent viewer. It is
not the World/Trade frame, a new public SDK requirement, or a durable GM
command.
