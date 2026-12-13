# AWS integration and proof gates

**Pinned boundaries:** AWS SDK for Go v2 config and service clients (including control-plane GameLift, DynamoDB and Cognito admin) versus [GameLift Go Server SDK v5](https://github.com/amazon-gamelift/amazon-gamelift-servers-go-server-sdk) (process InitSDK, ProcessReady, ActivateGameSession, PlayerSession and ProcessEnding). Use managed identity/default credential chain, per-call deadlines and capped retries; no hard-coded credentials. See [Go server reference](https://docs.aws.amazon.com/gameliftservers/latest/developerguide/integration-server-sdk-go-actions.html) and [Go SDK](https://github.com/aws/aws-sdk-go-v2).

**Cognito:** [verify access JWT](https://docs.aws.amazon.com/cognito/latest/developerguide/amazon-cognito-user-pools-using-tokens-verifying-a-jwt.html) via pinned issuer, RS256, JWKS kid/signature, expiry, token_use, client_id, scopes and audience where configured; key refresh bounded. A revoked Cognito token may still pass offline verification, so enforce application generation and deny expired or revoked sessions. No Cognito RPC on each message.

**Valkey:** verify Redis-compatible commands, TLS and slot behavior with real failover; [IAM authentication](https://docs.aws.amazon.com/AmazonElastiCache/latest/dg/auth-iam.html) uses 15-minute tokens and a 12-hour connection limit. A callback on new connections alone does not prove live reauthentication. In the owned Valkey TLS test, rueidis v1.0.80 refreshed synthetic ACL credentials on the same dedicated subscription connections; v1.0.79 did not. This does not establish managed IAM behavior or cluster failover. The scoped local presigner signs one replication-group ID, IAM user ID, and region with temporary SDK credentials, limits its token to the source lease, and never dials a service. Local mTLS Valkey tests consume these signed strings as synthetic ACL secrets; this does not establish managed IAM validation or activate a deployment. No managed compatibility claim without network/TLS/failover evidence. [GameLift networks](https://docs.aws.amazon.com/gameliftservers/latest/developerguide/gamelift-sdk-server-resources.html) do not support VPC peering for managed containers; choose customer-VPC chat by default. Prove adjunct, sidecar and independent topology one at a time using approved sandbox resources.

Game-session placement is not part of chat. If a separate gameplay service
needs it, follow the [placement design record](gamelift-placement-intent.md).
Neither chat executable starts placement. The GameLift Server SDK lifecycle
bridge is independent of that control-plane design.

Budget alerts are not hard ceilings; an approved sandbox needs bounded sizes,
an expiry/cleanup watchdog, and post-run inventory evidence.
