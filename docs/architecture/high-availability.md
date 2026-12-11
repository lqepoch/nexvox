# High availability

Readiness gates auth control freshness and required broker/storage dependencies; liveness is process health only. Operate multi-AZ gateway and broker topology with node leases. Rolling deploy drains before stop, pins compatible versions, and monitors error/queue/lag thresholds. Scale in conservatively; avoid triggering a reconnect storm.

With Valkey failure report live publish outage, reconnect/gap recovery bounded by retention; no synthetic success. With DynamoDB down deny protected mutations and acknowledge no persistence. With Cognito/JWKS down use only verified cached keys in allowed age bound; unknown/expired keys fail closed. Protect expired credentials and signal load-shedding before reconnect floods.
