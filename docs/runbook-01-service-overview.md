# av-scanner-v6 — Service overview

Processes submission scan requests and delivers malware verdicts. The application and ClamAV sidecar have distinct readiness and image lifecycles.

CircleCI promotes an image digest to ECS. The production manifest identifies the service, task family and container-to-image mapping.

Reviewed against [`develop@0945cf76`](https://github.com/topcoder-platform/av-scanner-v6/tree/0945cf7624b08ed66e23a882a22a5488bc86e6c2) and [`master@333a82f9`](https://github.com/topcoder-platform/av-scanner-v6/tree/333a82f9d459715a3cb57ebfca8007fa8aad17ba) on 10 December 2026. The release job identifies the artifact deployed for a particular run.

## Runbook

- [Architecture diagram](runbook-02-architecture.md)
- [Service flow](runbook-03-service-flow.md)
- [Data flow and classification](runbook-04-data-classification.md)
- [API and Swagger reference](runbook-05-api-reference.md)
- [Authentication and authorization](runbook-06-authentication-authorization.md)
- [Secrets and certificate management](runbook-07-secrets-certificates.md)
- [Logging and monitoring](runbook-08-logging-monitoring.md)
- [L1 troubleshooting guide](runbook-09-l1-troubleshooting.md)
- [Deployment and rollback](runbook-10-deployment-rollback.md)
- [Backup, recovery and disaster recovery](runbook-11-backup-recovery-dr.md)
- [Vulnerability and patch management](runbook-12-vulnerability-patch-management.md)
- [Known risks and security exceptions](runbook-13-risks-exceptions.md)

## References and evidence

- [README.md](../README.md) · [.nvmrc](../.nvmrc)
- [Production workflow](https://github.com/topcoder-platform/av-scanner-v6/blob/333a82f9d459715a3cb57ebfca8007fa8aad17ba/.circleci/config.yml) · [Production target selection](https://github.com/topcoder-platform/av-scanner-v6/blob/333a82f9d459715a3cb57ebfca8007fa8aad17ba/deploy/prod.json) · [Production deployment job](https://app.circleci.com/workflow/60ec7515-1764-4c4d-a0a0-55b7b786329e/job/7fb47c5c-794a-4073-967e-0003be19c14b) · [Merged production PR](https://github.com/topcoder-platform/av-scanner-v6/pull/36)
