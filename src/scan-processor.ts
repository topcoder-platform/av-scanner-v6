import { setTimeout as wait } from "node:timers/promises";
import type { Logger } from "winston";

import type { AppConfig } from "./config.js";
import { captureStream, inspectContent } from "./content-policy.js";
import { ClamAvSizeLimitError, S3ObjectNotFoundError } from "./errors.js";
import { parseS3Url } from "./s3.js";
import { Semaphore } from "./semaphore.js";
import type {
  AntivirusScanner,
  ObjectStore,
  ProcessedScan,
  ResultHandler,
  S3Location,
  ScanEvent,
  ScanPayload,
} from "./types.js";

const FILE_SIZE_EXCEEDED_CODE = "file-size-exceeded";
const S3_OBJECT_NOT_FOUND_CODE = "s3-object-not-found";
const MAX_S3_NOT_FOUND_RETRY_DELAY_MS = 5_000;

/** Injectable retry wait used to keep backoff tests deterministic and fast. */
export type RetryWait = (delayMs: number) => Promise<void>;

/**
 * Builds the legacy fail-closed payload used for oversized or rejected streams.
 *
 * @param payload - Original scan payload to preserve business fields from.
 * @param message - Human-readable size failure detail.
 * @returns A new terminal payload treated as infected by downstream services.
 */
function failedSizePayload(payload: ScanPayload, message: string): ScanPayload {
  return {
    ...payload,
    isInfected: true,
    scanError: FILE_SIZE_EXCEEDED_CODE,
    scanErrorMessage: message,
    status: "scan-failed",
  };
}

/**
 * Builds a fail-closed result for an input that remained absent after retries.
 * Movement is disabled only on the derived result because copying or deleting
 * a missing source would turn this terminal outcome back into a retry loop.
 *
 * @param payload - Original validated scan request.
 * @param attempts - Total source-read attempts that were exhausted.
 * @returns Terminal callback payload retaining the original source URL.
 */
function missingSourcePayload(
  payload: ScanPayload,
  attempts: number,
): ScanPayload {
  return {
    ...payload,
    isInfected: true,
    moveFile: false,
    scanError: S3_OBJECT_NOT_FOUND_CODE,
    scanErrorMessage:
      `Source object was not found after ${attempts} ` +
      `${attempts === 1 ? "attempt" : "attempts"}`,
    status: "scan-failed",
  };
}

/**
 * Reads a complete object body; used only when the scanner stopped reading
 * before the end of a file that still needs content inspection.
 *
 * @param stream - Object body.
 * @returns All bytes.
 */
async function readAll(stream: NodeJS.ReadableStream): Promise<Buffer> {
  const chunks: Buffer[] = [];
  for await (const chunk of stream) {
    chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
  }
  return Buffer.concat(chunks);
}

/** Coordinates S3 preflight, bounded ClamAV scanning, and result side effects. */
export class ScanProcessor {
  private readonly scanSlots: Semaphore;

  /**
   * Creates the antivirus request processor.
   *
   * @param config - Region, maximum size, and concurrency settings.
   * @param objectStore - Streaming S3 implementation.
   * @param scanner - Clamd protocol client.
   * @param results - Result copy, callback, and post-commit cleanup handler.
   * @param logger - Structured process logger.
   */
  constructor(
    private readonly config: AppConfig,
    private readonly objectStore: ObjectStore,
    private readonly scanner: AntivirusScanner,
    private readonly results: ResultHandler,
    private readonly logger: Logger,
    private readonly retryWait: RetryWait = (delayMs) => wait(delayMs),
  ) {
    this.scanSlots = new Semaphore(config.scan.concurrency);
  }

  /**
   * Applies the post-ClamAV content policy (PDF active content, archive bombs).
   * A violation is reported exactly like a signature match so the file follows
   * the existing quarantine and callback path.
   *
   * @param content - Complete file bytes that ClamAV reported clean.
   * @param source - Source location, for logging.
   * @returns True when the file must be treated as infected.
   */
  private async violatesContentPolicy(
    content: Buffer,
    source: S3Location,
  ): Promise<boolean> {
    const verdict = await inspectContent(
      content,
      this.config.scan.contentPolicy,
    );
    if (verdict.blocked) {
      this.logger.warn("File rejected by content policy", {
        bucket: source.bucket,
        key: source.key,
        reason: verdict.reason,
      });
      return true;
    }
    if (verdict.note) {
      this.logger.info("Content policy inspection was partial", {
        bucket: source.bucket,
        key: source.key,
        note: verdict.note,
      });
    }
    return false;
  }

  /**
   * Processes one validated Kafka scan event to a terminal external payload.
   *
   * @param event - Validated legacy scan event envelope.
   * @returns Callback-safe payload plus any post-commit cleanup.
   * @throws For invalid S3 URLs/regions, S3 failures, non-size ClamAV failures,
   * destination-copy failures, and callback delivery failures.
   */
  async process(event: ScanEvent): Promise<ProcessedScan> {
    const source = parseS3Url(event.payload.url, this.config.aws.region);
    try {
      return await this.processWithSourceRetries(event, source);
    } catch (error) {
      if (!(error instanceof S3ObjectNotFoundError)) {
        throw error;
      }

      const attempts = this.config.scan.s3NotFoundMaxAttempts;
      this.logger.error("S3 source object was not found after retries", {
        attempts,
        bucket: source.bucket,
        key: source.key,
        operation: error.operation,
      });
      return this.results.handle(
        missingSourcePayload(event.payload, attempts),
        source,
      );
    }
  }

  /**
   * Repeats a complete source-open attempt only for typed S3 missing-object
   * responses. A GetObject race restarts at HeadObject so the size preflight is
   * never reused for a newly recreated key.
   *
   * @param event - Validated scan event.
   * @param source - Parsed source object location.
   * @returns A completed scan or terminal size result.
   * @throws The last missing-object error after exhaustion, or any other error.
   */
  private async processWithSourceRetries(
    event: ScanEvent,
    source: S3Location,
  ): Promise<ProcessedScan> {
    const maximumAttempts = this.config.scan.s3NotFoundMaxAttempts;
    for (let attempt = 1; attempt <= maximumAttempts; attempt += 1) {
      try {
        return await this.processSourceAttempt(event, source);
      } catch (error) {
        if (
          !(error instanceof S3ObjectNotFoundError) ||
          attempt === maximumAttempts
        ) {
          throw error;
        }

        const retryDelayMs = Math.min(
          this.config.scan.s3NotFoundRetryBaseDelayMs *
            2 ** Math.min(attempt - 1, 20),
          MAX_S3_NOT_FOUND_RETRY_DELAY_MS,
        );
        this.logger.warn("S3 source object not found; retrying", {
          attempt,
          bucket: source.bucket,
          key: source.key,
          maximumAttempts,
          operation: error.operation,
          retryDelayMs,
        });
        await this.retryWait(retryDelayMs);
      }
    }

    throw new Error("S3 missing-source retry loop exhausted unexpectedly");
  }

  /**
   * Performs one complete HeadObject, size check, GetObject, scan, and result
   * attempt. Only the source reads translate missing-object failures.
   *
   * @param event - Validated scan event.
   * @param source - Parsed source object location.
   * @returns A processed result.
   */
  private async processSourceAttempt(
    event: ScanEvent,
    source: S3Location,
  ): Promise<ProcessedScan> {
    const metadata = await this.objectStore.getMetadata(source);
    if (metadata.contentLength > this.config.scan.maxFileSizeBytes) {
      const message =
        `File size ${metadata.contentLength} bytes exceeds ` +
        `MAX_SCAN_FILE_SIZE_BYTES ${this.config.scan.maxFileSizeBytes} bytes`;
      this.logger.warn(message, { bucket: source.bucket, key: source.key });
      return this.results.handle(
        failedSizePayload(event.payload, message),
        source,
      );
    }

    const release = await this.scanSlots.acquire();
    try {
      const opened = await this.objectStore.openReadStream(source);
      const policy = this.config.scan.contentPolicy;
      const capture = policy.enabled ? captureStream(opened) : undefined;
      const stream = capture?.stream ?? opened;
      try {
        let isInfected = await this.scanner.scan(stream);
        if (!isInfected && capture?.type()) {
          isInfected = await this.violatesContentPolicy(
            capture.content() ??
              (await readAll(await this.objectStore.openReadStream(source))),
            source,
          );
        }
        return await this.results.handle(
          {
            ...event.payload,
            isInfected,
            status: "scanned",
          },
          source,
        );
      } catch (error) {
        if (!(error instanceof ClamAvSizeLimitError)) {
          throw error;
        }

        const message =
          "ClamAV rejected the stream because it exceeded the configured " +
          `scan size limit: ${error.message}`;
        this.logger.warn(message, { bucket: source.bucket, key: source.key });
        return await this.results.handle(
          failedSizePayload(event.payload, message),
          source,
        );
      }
    } finally {
      release();
    }
  }
}
