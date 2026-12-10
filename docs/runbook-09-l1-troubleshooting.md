# av-scanner-v6 — L1 troubleshooting guide

## Initial triage

1. Record the UTC onset, affected operation, observed status and scope of impact. Identify the last successful request or event without collecting its payload.
2. Compare desired and running ECS task counts, deployment events and the latest task probe for `/health`. Determine whether the first failure coincided with a new task revision.
3. Track time since last consumed record, callback failures and clamd readiness. Examine both application and scanner container status before attributing a failure to malware detection.

## Scan callback missing

After startup the Kafka-ready latch survives rebalances. Compare consumer progress with the ClamAV PING result and the last successful callback before restarting a task.

If the affected state remains ambiguous, escalate to the service on-call with the revision, time window, correlation reference and dependency observations. Route suspected disclosure or incorrect authorization to Security through the restricted incident channel. Leave write retries, replay and rollback with the incident owner.

## Read-only ECS triage

With the production account and region selected, obtain the cluster and service from the linked target. This query returns rollout counts without fetching task environment values.

```bash
aws ecs describe-services --cluster "$ECS_CLUSTER" --services "$ECS_SERVICE" \
  --query 'services[].{desired:desiredCount,running:runningCount,pending:pendingCount,deployments:deployments[].[status,rolloutState,runningCount,desiredCount]}'
```

A healthy primary deployment with continuing business failures directs the investigation to the request or consumer path. Repeated task starts or a failed rollout directs it to the service events, stopped reason and application log stream.

## References and evidence

- [Production task probe](https://github.com/topcoder-platform/av-scanner-v6/blob/333a82f9d459715a3cb57ebfca8007fa8aad17ba/deploy/prod-healthcheck.json)
- [src/scan-processor.ts](../src/scan-processor.ts) · [src/result-handler.ts](../src/result-handler.ts) · [src/health-server.ts](../src/health-server.ts)
- [Logging and monitoring](runbook-08-logging-monitoring.md)
- [Deployment and rollback](runbook-10-deployment-rollback.md)
- [Production target selection](https://github.com/topcoder-platform/av-scanner-v6/blob/333a82f9d459715a3cb57ebfca8007fa8aad17ba/deploy/prod.json)
