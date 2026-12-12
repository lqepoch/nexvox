# NexVox HTTP contracts

- [Existing v1 message contract](nexvox-v1.json): unchanged World message send and its historical acceptance and replay semantics.
- [Local opt-in channel operations](nexvox-local-opt-in.json): six POST operations mounted by the explicit local devhost only when the corresponding owner-only fixture is configured. Use the listener address the process announces; the spec does not identify a deployed server. These operations are not advertised by the checked-in SDKs or supported in production profiles.

The broadcast responses describe broker acknowledgment only. Neither broadcast accepts an idempotency key or can safely replay an unconfirmed publication. Legacy World `/messages` is separate; its compatibility path is not counted in the World direct quota.

Trade management uses its own scoped service bearer. Alliance and Guild each require their own scoped game-writer bearer and a body `commandId`: reconciling an uncertain command means replaying the exact authorized intent with the same ID and revisions, not issuing a fresh command. Revision values are exact unsigned integers; use a number codec that preserves all digits instead of rounding them through binary64. A membership receipt is historical, not evidence of current membership or termination of old subscriptions.

Go tests in this directory check the documented routes, credential roles and observable wire outcomes. They do not generate or publish clients.
