# Production configuration preflight boundary

`Validate(candidate, approval)` is an offline structural check. The approval must be loaded from a separately trusted change-review path, not supplied by the prospective deployment requester or derived from the candidate. No parser, listener, credential loader, AWS request, or deployment switch is wired here.

`Validate(candidate, approval)` 是离线结构校验。批准项必须来自独立可信的变更审阅渠道，不能由拟部署请求方填写，也不能从候选配置自身生成。此处不接入解析器、监听器、凭据加载、AWS 调用或部署开关。

It checks the explicitly selected standalone or particular GameLift topology and workload Region; the reference customer-controlled public WSS edge and approved private literal bind (separately approved private CIDRs and one explicit, exact backend TCP port); canonical HTTPS browser origins; exact Cognito issuer/client/tenant/audience/scope/key-age settings; and positive reviewed request/deadline floors and ceilings. The actual reference [deployment architecture](../../../docs/architecture/deployment-architecture.md), [AWS boundary](../../../docs/architecture/aws-integration.md) and [GameLift ADR](../../../docs/adr/ADR-0005-aws-gamelift.md) are the source of these constraints. An empty browser origin allowlist confers no browser origin trust. Issuer namespaces cannot be aliased to assign one Cognito user pool to two tenants.

校验所选独立部署或明确区分的 GameLift 拓扑及工作负载区域、参考架构中的客户控制公开 WSS 和获准私有字面监听地址、规范 HTTPS 浏览器源、确切的 Cognito 签发方及令牌策略，以及经审批的正数时限区间。空浏览器允许列表不赋予浏览器源信任；不得通过签发方别名将同一用户池分配给多个租户。

Passing does not verify public or backend TLS, certificates, trusted ingress permissions, cross-region/partition compatibility, actual AWS ownership or Region support, GameLift deployment/lifecycle behavior, identity linkage, or production readiness. There are no numeric production defaults inferred from local development. These remain separately reviewed and measured gates before any deployment.

通过不代表已验证公开或后端 TLS、证书、入口权限、跨区域或分区兼容性、AWS 归属或区域能力、GameLift 部署和生命周期、身份关联或生产就绪。不会从本地开发参数推断生产默认值；部署前必须另行审阅和验证。

## Offline exact-byte verification

`nexvox verify-deployment <candidate-file> <approval-manifest> <detached-signature>`
only reports whether the exact candidate bytes match an independently signed
manifest. The candidate format is opaque to this command. It does not validate
typed topology, return an approval or initialize any provider, credentials or
listener. It does not satisfy production readiness.

Linux requires an independently managed root-owned anchor at the fixed
`/etc/nexvox/deployment-trust/anchors.v1.json`; each ancestor must also be
root-owned and not writable by group or others. The command itself must not
run as root. No command flag or environment variable selects an anchor, and
an unavailable, insecure or unsupported root fails closed. Source artifacts
use bounded absolute regular-file paths, owned by root or the invoking UID,
with descriptor-relative no-symlink opens and stable inode metadata. An inert
Linux descriptor must identify a regular file before a readable descriptor is
obtained through verified kernel procfs; there is no pathname fallback. The
candidate is read only after detached signature and metadata checks. These
checks do not establish operator identity or install any local trust. The host
is responsible for protected local filesystem/time and trust policy ownership.

The anchor is an exact compact versioned JSON object in the order
`schema,environment,epoch,min_sequence,keys`; each key entry has `id` and
`ed25519_hex` in that order. The manifest is exact compact JSON in the order
`schema,product,environment,profile,review_subject,key_id,epoch,sequence,issued_unix,expires_unix,candidate_sha256`.
See the checked-in struct versions and golden fixture tests for encoding.
Values use bounded portable labels, integer Unix seconds and lowercase hex;
unknown/duplicate fields, alternate encodings or trailing bytes are rejected.
The detached signature is exactly 64 raw Ed25519 bytes over the bytes of
`NEXVOX-DEPLOYMENT-APPROVAL-V1`, one NUL byte, then the exact manifest bytes.
The manifest's digest covers the exact candidate bytes; signing privately and
maintaining the anchor are separate operator responsibilities.

The anchor pins environment, policy epoch, an independent sequence floor and
explicit active key IDs. Rotation or rollback is an operator-owned anchor and
approval operation, not a caller-selected key or automatic acceptance of an
older artifact. Verification does not update trusted state. A later production
startup must reverify approved exact inputs and typed requirements with a
protected clock/rollback floor and separately prove provider and lifecycle
readiness.
