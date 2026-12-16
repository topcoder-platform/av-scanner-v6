# av-scanner-v6 — API and Swagger reference

The business interface is the avscan.action.scan event and its Bus or webhook result. The worker exposes /health for task readiness. The [Bus API Swagger UI](https://api.topcoder.com/v6/bus/api-docs/) describes the HTTP event envelope. The scanner README defines the payload and verdict semantics.

## References and evidence

- [src/index.ts](../src/index.ts) · [README.md](../README.md) · [src/scan-processor.ts](../src/scan-processor.ts)
