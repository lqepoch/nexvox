# Deployment architecture

Local process and container use the same binary and config contract. Reference production topology: public WSS termination via customer-controlled routing, private multi-AZ chat nodes with protected listeners, customer-VPC Valkey, DynamoDB and explicit IAM task roles. Standalone EC2/ECS path is independent from GameLift. Authoritative membership calls come from authenticated game servers. No production infrastructure or paid cloud resources without approval.

GameLift Managed EC2 adjunct, managed container support and separate fleet are separate experiments. Do not assume support containers own the game lifecycle, a per-chat PlayerSession, or matching VPC connectivity. Wrapper lifecycle drains, removes readiness and closes old sessions before deadline; health probes do not simulate correctness. See [AWS integration](aws-integration.md).
