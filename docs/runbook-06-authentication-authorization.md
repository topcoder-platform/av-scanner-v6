# av-scanner-v6 — Authentication and authorization

## Trust decision

Kafka and S3 authorize the workload principal. Bus callbacks use a machine token. Direct webhooks follow their configured authentication method and destination policy.

## Verification

For an authorized sample, compare the source principal, allowed operation and destination identity. Verify that stored event state and downstream credentials belong to the intended environment. Retain the policy revision and outcome. Omit credentials, raw claims and personal identifiers from audit evidence.

## References and evidence

- [src/kafka.ts](../src/kafka.ts) · [src/auth.ts](../src/auth.ts) · [src/s3.ts](../src/s3.ts)
- [Data flow and classification](runbook-04-data-classification.md)
