import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import { JobLockedError, JobTimeoutError } from './errors';
import { computeRetryDelayMs, sleepWithAbort } from './retry';
import { MemoryStatusStore } from './status-store';
import type {
  CronGuardHooks,
  CronGuardOptions,
  GuardedJobHandler,
  JobMetrics,
  JobRunOptions,
  JobRunRecord,
  LockAdapter,
  RunResult,
  ScheduledJobHandle,
  StatusStore,
} from './types';
import {
  buildLockKey,
  buildLockToken,
  DEFAULT_LOCK_PREFIX,
  DEFAULT_LOCK_TTL_MS,
  startLockHeartbeat,
} from '../locks/lock-store';
import { MemoryLockAdapter } from '../locks/memory-lock';

function createDefaultWorkerId(): string {
  return `${hostname()}-${process.pid}-${randomUUID().slice(0, 8)}`;
}

function toError(err: unknown): Error {
  return err instanceof Error ? err : new Error(String(err));
}

async function executeAttemptWithTimeout<T>(params: {
  readonly jobName: string;
  readonly runId: string;
  readonly workerId: string;
  readonly attempt: number;
  readonly timeoutMs?: number;
  readonly handler: GuardedJobHandler<T>;
}): Promise<T> {
  const controller = new AbortController();
  const ctx = {
    jobName: params.jobName,
    runId: params.runId,
    workerId: params.workerId,
    attempt: params.attempt,
    signal: controller.signal,
  };

  if (!params.timeoutMs || params.timeoutMs <= 0) {
    return await params.handler(ctx);
  }

  const timeoutMs = params.timeoutMs;
  let timer: ReturnType<typeof setTimeout> | undefined;

  const timeoutPromise = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      const err = new JobTimeoutError({
        jobName: params.jobName,
        timeoutMs,
        attempt: params.attempt,
      });
      controller.abort(err);
      reject(err);
    }, timeoutMs);

    if (typeof timer.unref === 'function') {
      timer.unref();
    }
  });

  try {
    return await Promise.race([Promise.resolve(params.handler(ctx)), timeoutPromise]);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

interface PendingRun<T = unknown> {
  readonly handler: GuardedJobHandler<T>;
  readonly options?: JobRunOptions;
}

/**
 * Coordinates overlap prevention, Redis/memory distributed locking, lock renewal,
 * job timeouts, retries with backoff, and execution history tracking across workers.
 */
export class CronGuard {
  readonly workerId: string;
  private readonly keyPrefix: string;
  private readonly lockAdapter: LockAdapter;
  private readonly statusStore: StatusStore;
  private readonly defaultOptions: JobRunOptions;
  private readonly hooks: CronGuardHooks;
  private readonly queuedFollowUps = new Map<string, PendingRun>();

  constructor(options: CronGuardOptions = {}) {
    this.workerId = options.workerId ?? createDefaultWorkerId();
    this.keyPrefix = options.keyPrefix ?? DEFAULT_LOCK_PREFIX;
    this.lockAdapter = options.lockAdapter ?? new MemoryLockAdapter();
    this.statusStore = options.statusStore ?? new MemoryStatusStore(options.maxHistoryPerJob);
    this.hooks = options.hooks ?? {};
    this.defaultOptions = {
      lockTtlMs: options.lockTtlMs,
      renewIntervalMs: options.renewIntervalMs,
      timeoutMs: options.timeoutMs,
      overlapStrategy: options.overlapStrategy ?? 'skip',
      throwOnLockConflict: options.throwOnLockConflict ?? false,
      retry: options.retry,
    };
  }

  async run<TResult = unknown>(
    jobName: string,
    handler: GuardedJobHandler<TResult>,
    jobOptions?: JobRunOptions,
  ): Promise<RunResult<TResult>> {
    const merged: JobRunOptions = {
      ...this.defaultOptions,
      ...jobOptions,
      retry: {
        ...this.defaultOptions.retry,
        ...jobOptions?.retry,
      },
    };

    const runId = randomUUID();
    const lockKey = buildLockKey(this.keyPrefix, jobName);
    const lockToken = buildLockToken(this.workerId, runId);
    const timeoutMs = merged.timeoutMs;
    const lockTtlMs =
      merged.lockTtlMs ??
      (timeoutMs && timeoutMs > 0
        ? Math.max(DEFAULT_LOCK_TTL_MS, timeoutMs + 5_000)
        : DEFAULT_LOCK_TTL_MS);

    const lockRes = await this.lockAdapter.acquire(lockKey, lockToken, lockTtlMs);
    if (!lockRes.acquired) {
      return this.handleOverlap(jobName, runId, handler, merged, lockRes.currentHolder);
    }

    const startedAtMs = Date.now();
    const startedAtIso = new Date(startedAtMs).toISOString();
    await this.statusStore.markRunning(jobName, this.workerId, startedAtIso);
    this.hooks.onStart?.({ jobName, runId, workerId: this.workerId });

    const stopHeartbeat = startLockHeartbeat({
      adapter: this.lockAdapter,
      key: lockKey,
      token: lockToken,
      ttlMs: lockTtlMs,
      renewIntervalMs: merged.renewIntervalMs,
    });

    const maxRetries = Math.max(0, merged.retry?.maxRetries ?? 0);
    let attempts = 0;
    let lastErr: unknown;

    try {
      while (attempts <= maxRetries) {
        attempts += 1;
        try {
          const result = await executeAttemptWithTimeout({
            jobName,
            runId,
            workerId: this.workerId,
            attempt: attempts,
            timeoutMs,
            handler,
          });

          const finishedAtMs = Date.now();
          const durationMs = finishedAtMs - startedAtMs;
          const record: JobRunRecord = {
            runId,
            jobName,
            workerId: this.workerId,
            outcome: 'success',
            startedAt: startedAtIso,
            finishedAt: new Date(finishedAtMs).toISOString(),
            durationMs,
            attempts,
            errorMessage: null,
          };
          await this.statusStore.recordRun(record, Math.max(0, attempts - 1));
          this.hooks.onSuccess?.(record, result);
          return {
            executed: true,
            outcome: 'success',
            runId,
            jobName,
            workerId: this.workerId,
            attempts,
            durationMs,
            result,
          };
        } catch (err) {
          lastErr = err;
          const canRetry =
            attempts <= maxRetries &&
            (merged.retry?.retryIf ? merged.retry.retryIf(err, attempts) : true);
          if (!canRetry) break;

          const delay = computeRetryDelayMs(merged.retry ?? {}, attempts);
          this.hooks.onRetry?.({ jobName, runId, attempt: attempts, delayMs: delay, error: err });
          await sleepWithAbort(delay);
        }
      }

      const errorObj = toError(lastErr);
      const isTimeout = errorObj instanceof JobTimeoutError;
      const outcome = isTimeout ? 'timeout' : 'error';
      const finishedAtMs = Date.now();
      const durationMs = finishedAtMs - startedAtMs;

      const record: JobRunRecord = {
        runId,
        jobName,
        workerId: this.workerId,
        outcome,
        startedAt: startedAtIso,
        finishedAt: new Date(finishedAtMs).toISOString(),
        durationMs,
        attempts,
        errorMessage: errorObj.message,
      };
      await this.statusStore.recordRun(record, Math.max(0, attempts - 1));
      if (isTimeout) {
        this.hooks.onTimeout?.(record, errorObj);
      } else {
        this.hooks.onError?.(record, errorObj);
      }

      return {
        executed: true,
        outcome,
        runId,
        jobName,
        workerId: this.workerId,
        attempts,
        durationMs,
        error: errorObj,
      };
    } finally {
      stopHeartbeat();
      await this.lockAdapter.release(lockKey, lockToken).catch(() => false);
      const followUp = this.queuedFollowUps.get(jobName);
      if (followUp) {
        this.queuedFollowUps.delete(jobName);
        void this.run(jobName, followUp.handler, followUp.options);
      }
    }
  }

  /**
   * Returns a guarded callback suitable for node-cron, cron, NestJS, or setInterval.
   */
  wrap<TResult = unknown>(
    jobName: string,
    handler: GuardedJobHandler<TResult>,
    jobOptions?: JobRunOptions,
  ): () => Promise<RunResult<TResult>> {
    return () => this.run(jobName, handler, jobOptions);
  }

  /**
   * Starts a lightweight interval scheduler protected by this CronGuard instance.
   */
  scheduleInterval<TResult = unknown>(
    jobName: string,
    intervalMs: number,
    handler: GuardedJobHandler<TResult>,
    jobOptions?: JobRunOptions,
  ): ScheduledJobHandle {
    let active = true;
    const timer = setInterval(() => {
      if (!active) return;
      void this.run(jobName, handler, jobOptions);
    }, Math.max(10, intervalMs));

    if (typeof timer.unref === 'function') {
      timer.unref();
    }

    return {
      stop: () => {
        active = false;
        clearInterval(timer);
      },
      triggerNow: () => this.run(jobName, handler, jobOptions),
      isActive: () => active,
    };
  }

  getJobStatus(jobName: string): JobMetrics | null | Promise<JobMetrics | null> {
    return this.statusStore.getJobMetrics(jobName);
  }

  getAllStatuses(): ReadonlyArray<JobMetrics> | Promise<ReadonlyArray<JobMetrics>> {
    return this.statusStore.getAllMetrics();
  }

  private async handleOverlap<TResult>(
    jobName: string,
    runId: string,
    handler: GuardedJobHandler<TResult>,
    merged: JobRunOptions,
    holder?: string,
  ): Promise<RunResult<TResult>> {
    if (merged.overlapStrategy === 'queue-latest') {
      this.queuedFollowUps.set(jobName, {
        handler: handler as GuardedJobHandler<unknown>,
        options: merged,
      });
    }

    const nowIso = new Date().toISOString();
    const lockedErr = new JobLockedError(jobName, holder);
    const skipRecord: JobRunRecord = {
      runId,
      jobName,
      workerId: this.workerId,
      outcome: 'skipped',
      startedAt: nowIso,
      finishedAt: nowIso,
      durationMs: 0,
      attempts: 0,
      errorMessage: lockedErr.message,
    };
    await this.statusStore.recordRun(skipRecord, 0);
    this.hooks.onSkip?.({ jobName, workerId: this.workerId, holder });

    if (merged.throwOnLockConflict) {
      throw lockedErr;
    }

    return {
      executed: false,
      outcome: 'skipped',
      runId,
      jobName,
      workerId: this.workerId,
      attempts: 0,
      durationMs: 0,
      error: lockedErr,
    };
  }
}

export function createCronGuard(options: CronGuardOptions = {}): CronGuard {
  return new CronGuard(options);
}

export function guardJob<TResult = unknown>(
  jobName: string,
  handler: GuardedJobHandler<TResult>,
  options: CronGuardOptions = {},
): () => Promise<RunResult<TResult>> {
  return new CronGuard(options).wrap(jobName, handler, options);
}
