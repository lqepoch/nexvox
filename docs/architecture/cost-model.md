# Cost model assumptions

Separate gateway/edge, egress, cross-AZ, NAT, cache memory/ops/backups, DynamoDB mode/storage/transactions/streams, logging and observability, and labor/HA costs. Estimate from measured wire bytes and storage operation mix, not payload alone. Compare per 10k open connections and per million deliveries as well as peak-hour totals.

Core OSS does not imply free AWS. GameLift scope and inclusion depend on actual fleet/instance and terms, [pricing](https://aws.amazon.com/gamelift/servers/pricing/instance-pricing/) is not blanket free external NexVox data. Record region, time and price source before production economics; confirm eligibility in writing for unusual fleet. No paid testing or cloud modification without explicit owner approval.
