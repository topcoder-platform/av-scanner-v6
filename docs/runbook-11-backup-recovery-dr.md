# av-scanner-v6 — Backup, recovery and disaster recovery

## Recovery unit

Preserve source, clean and quarantine objects plus committed offsets. Reconcile the callback and destination copy before reprocessing a retained source. Keep quarantined bytes isolated during restore validation.

## Recovery-point selection and exercise

1. Identify the state owners and the latest mutually consistent recovery point. For relational sources, obtain the backup or point-in-time recovery window from the database owner. For object or event sources, confirm the relevant version or retention window before selecting a replay boundary.
2. Recover into an isolated target under the incident owner. Suppress production side effects and preserve the original resources during validation.
3. Record the newest reconciled transaction or event, elapsed recovery time and validation result. The incident owner authorizes cutover after data owners reconcile outstanding changes.

## Read-only recovery evidence

Check each participating bucket separately. Establish that source and disposition objects still exist at the chosen point and reconcile the consumer offset with the callback recipient.

```bash
aws s3api get-bucket-versioning --bucket "$SCAN_BUCKET"
aws s3api get-bucket-lifecycle-configuration --bucket "$SCAN_BUCKET" \
  --query 'Rules[].[Status,Expiration,NoncurrentVersionExpiration]'
```

For a regional outage, the incident commander and data owners must verify recoverable copies, keys, identity settings and dependencies in the proposed recovery region before directing traffic there. Regional failover capability and achieved recovery times require a recorded exercise.

## Proposed recovery objectives

**RTO 4 hours for scanning. RPO zero lost accepted scan requests while the source object and broker record remain recoverable.** Verify the target by reconciling source objects, committed offsets and callback receipts in an isolated replay. Include quarantine handling in the exercise.

These are engineering targets for owner review. A timed exercise is required to establish achieved recovery.

## Evidence reviewed

The service contract defines the order of object copy, callback, offset commit and deletion. Meeting the proposed recovery point depends on coordinated object retention and Kafka retention. Those two windows need a joint replay test.

## Restore exercise and acceptance

Record the exercise date, cutoff, selected recovery point, elapsed recovery time, measured data loss, validation result and service-owner decision. The reviewed records did not establish a completed service-level restore exercise or an approved RTO or RPO. Retain the restore transcript and approval in the restricted audit case.

## References and evidence

- [src/scan-processor.ts](../src/scan-processor.ts) · [src/result-handler.ts](../src/result-handler.ts) · [src/health-server.ts](../src/health-server.ts)
- [Deployment and rollback](runbook-10-deployment-rollback.md)
- [Restricted infrastructure evidence](https://github.com/topcoder-platform/v6-services-iac/blob/dee28e8a34b08f5c049c863f49560f96f01b7ae7/services/av-scanner-v6/deploy/prod-baseline.json)
