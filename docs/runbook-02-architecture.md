# av-scanner-v6 — Architecture diagram

Processes submission scan requests and delivers malware verdicts. The application and ClamAV sidecar have distinct readiness and image lifecycles.

```mermaid
flowchart LR
    inputNode["Kafka scan requests"] -.->|"consume"| serviceNode["av-scanner-v6 on ECS"]
    serviceNode -->|"stream source and optionally move scanned object"| dep0["S3"]
    serviceNode -->|"stream bytes for verdict"| dep1["ClamAV"]
    serviceNode -->|"deliver scan result"| dep2["Bus API or webhook"]
```

CircleCI promotes an image digest to ECS. The production manifest identifies the service, task family and container-to-image mapping.

## References and evidence

- [src/scan-processor.ts](../src/scan-processor.ts) · [src/result-handler.ts](../src/result-handler.ts) · [src/health-server.ts](../src/health-server.ts)
- [Production target selection](https://github.com/topcoder-platform/av-scanner-v6/blob/333a82f9d459715a3cb57ebfca8007fa8aad17ba/deploy/prod.json)
- [Restricted infrastructure evidence](https://github.com/topcoder-platform/v6-services-iac/blob/dee28e8a34b08f5c049c863f49560f96f01b7ae7/services/av-scanner-v6/deploy/prod-baseline.json)
