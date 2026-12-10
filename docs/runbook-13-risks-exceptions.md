# av-scanner-v6 — Known risks and security exceptions

## Operational risk

After startup the Kafka-ready latch survives rebalances. Compare consumer progress with the ClamAV PING result and the last successful callback before restarting a task.

## Exception status

Formal acceptance requires the restricted Security exception register. No approval identifier, expiry or residual-risk sign-off for this scenario was established by this source review.

## WAF IP allowlist exceptions

On 10 December 2026, a read-only review confirmed that a production regional AWS WAF web ACL contained an explicit IP-set Allow rule and had associations with load balancers and an API Gateway stage. WAF rules apply to associated HTTP ingress. Kafka admission and worker data-plane permissions are governed separately by broker and workload identities. Record any HTTP-facing exception against the specific associated resource.

For each approved allowance, record the business purpose, environment, restricted IP-set reference, service owner, approving authority, review or expiry date and removal criteria in the restricted change record. Review the rule association and sampled metrics when closing it. Keep address entries in the WAF configuration.

## Accountability

The service owner tracks mitigation and closure evidence. Security maintains any formal acceptance, affected environment and artifact, compensating control, review date and expiry. Confirm current status in that register for the audit period.

## References and evidence

- [src/scan-processor.ts](../src/scan-processor.ts) · [src/result-handler.ts](../src/result-handler.ts)
- [README.md](../README.md)
- [Vulnerability and patch management](runbook-12-vulnerability-patch-management.md)
- [Restricted WAF configuration and associations](https://us-east-1.console.aws.amazon.com/wafv2/homev2/web-acls?region=us-east-1)
