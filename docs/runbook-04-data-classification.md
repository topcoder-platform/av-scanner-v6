# av-scanner-v6 — Data flow and classification

## Personally identifiable information (PII)

**Submission documents.** The worker reads the submitted object from S3 and streams its bytes to ClamAV. An archive can contain names, contact details or other personal information supplied by the author. The filename or object key can also identify a person. [scan-processor.ts](../src/scan-processor.ts) · [types.ts](../src/types.ts)

**Copies and results.** When object movement is enabled, the clean or quarantine copy retains the source document’s PII classification. A callback carries a verdict and file reference. Keep source files, quarantined copies and identifying filenames out of incident attachments. [s3.ts](../src/s3.ts) · [result-handler.ts](../src/result-handler.ts)

## Data in motion

Validate the envelope, read S3 metadata and stream the object to clamd. Use the verdict and move policy to select the destination. When moving an object, copy it before callback delivery. Commit the Kafka offset after delivery succeeds and then remove the original when appropriate.

| Boundary | Data or operation | Handling |
| --- | --- | --- |
| Business data | Submission bytes, verdicts, object references and callback configuration | Restricted submission content and delivery capability. |
| S3 source, clean and quarantine storage | Untrusted submission bytes and scan disposition | Restrict object access by disposition. Preserve the original until callback and commit handling completes. |
| ClamAV and callback recipient | Byte stream to the scanner, verdict and object reference to the recipient | Do not include object bytes in verdicts or case exports. |
| Diagnostic record | Time, operation, status and redacted correlation reference | Internal operational data. Restrict access to any identifier that can be joined back to a person. |
| Authentication boundary | Credentials, tokens and signed capabilities used by this workload | Restricted. Keep values out of URLs shared for support, exports and scan evidence. |

## Persistence and disclosure

Kafka and S3 authorize the workload principal. Bus callbacks use a machine token. Direct webhooks follow their configured authentication method and destination policy.

Use the classifications above as engineering handling guidance. The data owner supplies the applicable retention period and deletion schedule for each production store and export.

## References and evidence

- [src/scan-processor.ts](../src/scan-processor.ts) · [src/result-handler.ts](../src/result-handler.ts) · [src/health-server.ts](../src/health-server.ts)
- [Architecture diagram](runbook-02-architecture.md)
- [Backup, recovery and disaster recovery](runbook-11-backup-recovery-dr.md)
