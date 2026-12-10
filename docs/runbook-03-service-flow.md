# av-scanner-v6 — Service flow

## Processing sequence

1. Validate the envelope, read S3 metadata and stream the object to clamd. Use the verdict and move policy to select the destination.
2. When moving an object, copy it before callback delivery. Commit the Kafka offset after delivery succeeds and then remove the original when appropriate.

## Failure at the boundary

After startup the Kafka-ready latch survives rebalances. Compare consumer progress with the ClamAV PING result and the last successful callback before restarting a task.

Track time since last consumed record, callback failures and clamd readiness. Examine both application and scanner container status before attributing a failure to malware detection.

## References and evidence

- [src/scan-processor.ts](../src/scan-processor.ts) · [src/result-handler.ts](../src/result-handler.ts) · [src/health-server.ts](../src/health-server.ts)
- [L1 troubleshooting guide](runbook-09-l1-troubleshooting.md)
