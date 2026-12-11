# Production configuration preflight boundary

`Validate(candidate, approval)` is an offline structural check. The approval must be loaded from a separately trusted change-review path, not supplied by the prospective deployment requester or derived from the candidate. No parser, listener, credential loader, AWS request, or deployment switch is wired here.

`Validate(candidate, approval)` 是离线结构校验。批准项必须来自独立可信的变更审阅渠道，不能由拟部署请求方填写，也不能从候选配置自身生成。此处不接入解析器、监听器、凭据加载、AWS 调用或部署开关。

It checks the explicitly selected standalone or particular GameLift topology and workload Region; the reference customer-controlled public WSS edge and approved private literal bind (separately approved private CIDRs and one explicit, exact backend TCP port); canonical HTTPS browser origins; exact Cognito issuer/client/tenant/audience/scope/key-age settings; and positive reviewed request/deadline floors and ceilings. The actual reference [deployment architecture](../../../docs/architecture/deployment-architecture.md), [AWS boundary](../../../docs/architecture/aws-integration.md) and [GameLift ADR](../../../docs/adr/ADR-0005-aws-gamelift.md) are the source of these constraints. An empty browser origin allowlist confers no browser origin trust. Issuer namespaces cannot be aliased to assign one Cognito user pool to two tenants.

校验所选独立部署或明确区分的 GameLift 拓扑及工作负载区域、参考架构中的客户控制公开 WSS 和获准私有字面监听地址、规范 HTTPS 浏览器源、确切的 Cognito 签发方及令牌策略，以及经审批的正数时限区间。空浏览器允许列表不赋予浏览器源信任；不得通过签发方别名将同一用户池分配给多个租户。

Passing does not verify public or backend TLS, certificates, trusted ingress permissions, cross-region/partition compatibility, actual AWS ownership or Region support, GameLift deployment/lifecycle behavior, identity linkage, or production readiness. There are no numeric production defaults inferred from local development. These remain separately reviewed and measured gates before any deployment.

通过不代表已验证公开或后端 TLS、证书、入口权限、跨区域或分区兼容性、AWS 归属或区域能力、GameLift 部署和生命周期、身份关联或生产就绪。不会从本地开发参数推断生产默认值；部署前必须另行审阅和验证。
