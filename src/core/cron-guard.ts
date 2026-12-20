import { randomUUID } from 'node:crypto';
import { hostname } from 'node:os';
import { CircuitBreakerManager } from './circuit-breaker';
import {
  CircuitOpenError,
  CronGuardShutdownError,
  JobAbortedError,
  JobCooldownError,
  JobLockedError,
  JobPausedError,
  JobTimeoutError,
  LockLostError,
} from './errors';
import { computeRetryDelayMs, sleepWithAbort } from './retry';
import { MemoryStatusStore } from './status-store';
import { evaluateHealth, formatPrometheusMetrics } from './telemetry';
import type {
  ActiveJobInfo,
  CircuitBreakerStatus,
  CronGuardHooks,
  CronGuardOptions,
  GuardedJobHandler,
  HealthCheckOptions,
  HealthReport,
  JobMetrics,
  JobRunOptions,
  JobRunRecord,
  LockAdapter,
  PrometheusFormatOptions,
  RunResult,
  ScheduledJobHandle,
  ShutdownOptions,
  ShutdownResult,
  StatusStore,
} from './types';
import {
  buildCooldownKey,
  buildLockKey,
  buildLockToken,
  DEFAULT_LOCK_PREFIX,
  DEFAULT_LOCK_TTL_MS,
  startLockHeartbeat,
} from '../locks/lock-store';
import { MemoryLockAdapter } from '../locks/memory-lock';

const DEFAULT_SHUTDOWN_GRACE_MS = 30_000;
const LOCK_TTL_BUFFER_MS = 5_000;
const MIN_SCHEDULE_INTERVAL_MS = 10;

function createDefaultWorkerId(): string {
  return `${hostname()}-${process.pid}-${randomUUID().slice(0, 8)}`;
}

function toError(err: unknown): Error {
  return err instanceof Error ? err : new Error(String(err));
}

function mapMaybePromise<TInput, TOutput>(
  value: TInput | Promise<TInput>,
  transform: (resolved: TInput) => TOutput,
): TOutput | Promise<TOutput> {
  if (value instanceof Promise) {
    return value.then(transform);
  }
  return transform(value);
}

function linkExternalSignal(
  externalSignal: AbortSignal | undefined,
  targetController: AbortController,
  jobName: string,
): () => void {
  if (!externalSignal) return () => {};

  const forwardAbort = (): void => {
    if (targetController.signal.aborted) return;
    const reason =
      externalSignal.reason !== undefined
        ? toError(externalSignal.reason)
        : new JobAbortedError(jobName, 'External signal aborted');
    targetController.abort(reason);
  };

  if (externalSignal.aborted) {
    forwardAbort();
    return () => {};
  }

  externalSignal.addEventListener('abort', forwardAbort, { once: true });
  return () => {
    externalSignal.removeEventListener('abort', forwardAbort);
  };
}

async function executeAttemptWithTimeout<T>(params: {
  readonly jobName: string;
  readonly runId: string;
  readonly workerId: string;
  readonly attempt: number;
  readonly timeoutMs?: number;
  readonly runSignal: AbortSignal;
  readonly handler: GuardedJobHandler<T>;
}): Promise<T> {
  if (params.runSignal.aborted) {
    throw toError(
      params.runSignal.reason ?? new JobAbortedError(params.jobName),
    );
  }

  const attemptController = new AbortController();
  const ctx = {
    jobName: params.jobName,
    runId: params.runId,
    workerId: params.workerId,
    attempt: params.attempt,
    signal: attemptController.signal,
  };

  let timeoutTimer: ReturnType<typeof setTimeout> | undefined;
  let onRunAbort: (() => void) | undefined;

  const abortPromise = new Promise<never>((_, reject) => {
    onRunAbort = () => {
      const err = toError(
        params.runSignal.reason ?? new JobAbortedError(params.jobName),
      );
      if (!attemptController.signal.aborted) {
        attemptController.abort(err);
      }
      reject(err);
    };
    params.runSignal.addEventListener('abort', onRunAbort, { once: true });
  });

  const racers: Array<Promise<T>> = [
    Promise.resolve().then(() => params.handler(ctx)),
    abortPromise,
  ];

  if (params.timeoutMs && params.timeoutMs > 0) {
    const timeoutMs = params.timeoutMs;
    const timeoutPromise = new Promise<never>((_, reject) => {
      timeoutTimer = setTimeout(() => {
        const err = new JobTimeoutError({
          jobName: params.jobName,
          timeoutMs,
          attempt: params.attempt,
        });
        if (!attemptController.signal.aborted) {
          attemptController.abort(err);
        }
        reject(err);
      }, timeoutMs);

      if (typeof timeoutTimer.unref === 'function') {
        timeoutTimer.unref();
      }
    });
    racers.push(timeoutPromise);
  }

  try {
    return await Promise.race(racers);
  } finally {
    if (timeoutTimer) clearTimeout(timeoutTimer);
    if (onRunAbort) {
      params.runSignal.removeEventListener('abort', onRunAbort);
    }
  }
}

interface PendingRun<T = unknown> {
  readonly handler: GuardedJobHandler<T>;
  readonly options?: JobRunOptions;
}

interface ActiveExecution {
  readonly jobName: string;
  readonly runId: string;
  readonly workerId: string;
  readonly startedAt: string;
  readonly startedAtMs: number;
  readonly controller: AbortController;
  readonly promise: Promise<unknown>;
}

/**
 * Coordinates overlap prevention, Redis/memory distributed locking, lock renewal,
 * job timeouts, retries with backoff, circuit breaking, cooldowns, graceful shutdown,
 * and execution telemetry across workers.
 */
export class CronGuard {
  readonly workerId: string;
  private readonly keyPrefix: string;
  private readonly lockAdapter: LockAdapter;
  private readonly statusStore: StatusStore;
  private readonly defaultOptions: JobRunOptions;
  private readonly hooks: CronGuardHooks;
  private readonly circuitBreaker = new CircuitBreakerManager();
  private readonly queuedFollowUps = new Map<string, PendingRun>();
  private readonly activeExecutions = new Map<string, ActiveExecution>();
  private readonly scheduledHandles = new Set<ScheduledJobHandle>();
  private readonly pausedJobs = new Set<string>();
  private readonly cooldownExpiries = new Map<string, number>();
  private shuttingDown = false;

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
      signal: options.signal,
      abortOnLockLost: options.abortOnLockLost ?? false,
      cooldownMs: options.cooldownMs,
      cooldownApplyOn: options.cooldownApplyOn ?? 'success',
      circuitBreaker: options.circuitBreaker,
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
      circuitBreaker: jobOptions?.circuitBreaker ?? this.defaultOptions.circuitBreaker,
    };

    const runId = randomUUID();

    if (this.shuttingDown) {
      return this.recordSkip({
        jobName,
        runId,
        error: new CronGuardShutdownError(jobName),
        reason: 'shutdown',
      });
    }

    if (this.pausedJobs.has(jobName)) {
      return this.recordSkip({
        jobName,
        runId,
        error: new JobPausedError(jobName),
        reason: 'paused',
      });
    }

    if (merged.signal?.aborted) {
      const reason = merged.signal.reason ? toError(merged.signal.reason).message : undefined;
      return this.recordSkip({
        jobName,
        runId,
        error: new JobAbortedError(jobName, reason),
        reason: 'aborted',
      });
    }

    const circuitCheck = this.circuitBreaker.canExecute(jobName, merged.circuitBreaker);
    if (!circuitCheck.allowed) {
      const nextAttemptAt = circuitCheck.nextAttemptAt ?? new Date().toISOString();
      return this.recordSkip({
        jobName,
        runId,
        error: new CircuitOpenError(jobName, nextAttemptAt),
        reason: 'circuit-open',
      });
    }

    const cooldownMs = Math.max(0, merged.cooldownMs ?? 0);
    const cooldownKey = buildCooldownKey(this.keyPrefix, jobName);
    if (cooldownMs > 0 && (await this.isCooldownActive(jobName, cooldownKey))) {
      if (circuitCheck.isHalfOpenProbe) {
        this.circuitBreaker.releaseHalfOpenProbe(jobName);
      }
      return this.recordSkip({
        jobName,
        runId,
        error: new JobCooldownError(jobName, cooldownMs),
        reason: 'cooldown',
      });
    }

    const lockKey = buildLockKey(this.keyPrefix, jobName);
    const lockToken = buildLockToken(this.workerId, runId);
    const timeoutMs = merged.timeoutMs;
    const lockTtlMs =
      merged.lockTtlMs ??
      (timeoutMs && timeoutMs > 0
        ? Math.max(DEFAULT_LOCK_TTL_MS, timeoutMs + LOCK_TTL_BUFFER_MS)
        : DEFAULT_LOCK_TTL_MS);

    const lockRes = await this.lockAdapter.acquire(lockKey, lockToken, lockTtlMs);
    if (!lockRes.acquired) {
      if (circuitCheck.isHalfOpenProbe) {
        this.circuitBreaker.releaseHalfOpenProbe(jobName);
      }
      return this.handleOverlap(jobName, runId, handler, merged, lockRes.currentHolder);
    }

    if (this.shuttingDown) {
      if (circuitCheck.isHalfOpenProbe) {
        this.circuitBreaker.releaseHalfOpenProbe(jobName);
      }
      await this.lockAdapter.release(lockKey, lockToken).catch(() => false);
      return this.recordSkip({
        jobName,
        runId,
        error: new CronGuardShutdownError(jobName),
        reason: 'shutdown',
      });
    }

    const executionPromise = this.executeLockedRun({
      jobName,
      runId,
      lockKey,
      lockToken,
      lockTtlMs,
      cooldownMs,
      cooldownKey,
      merged,
      handler,
    });

    return executionPromise;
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
    let active = !this.shuttingDown;
    let timer: ReturnType<typeof setInterval> | undefined;

    const handle: ScheduledJobHandle = {
      stop: () => {
        active = false;
        if (timer) {
          clearInterval(timer);
          timer = undefined;
        }
        this.scheduledHandles.delete(handle);
      },
      triggerNow: () => this.run(jobName, handler, jobOptions),
      isActive: () => active,
    };

    if (active) {
      timer = setInterval(() => {
        if (!active || this.shuttingDown) return;
        void this.run(jobName, handler, jobOptions).catch(() => undefined);
      }, Math.max(MIN_SCHEDULE_INTERVAL_MS, intervalMs));

      if (typeof timer.unref === 'function') {
        timer.unref();
      }
      this.scheduledHandles.add(handle);
    }

    return handle;
  }

  pauseJob(jobName: string): void {
    this.pausedJobs.add(jobName);
    this.queuedFollowUps.delete(jobName);
  }

  resumeJob(jobName: string): void {
    this.pausedJobs.delete(jobName);
  }

  isJobPaused(jobName: string): boolean {
    return this.pausedJobs.has(jobName);
  }

  getCircuitState(jobName: string): CircuitBreakerStatus | null {
    return this.circuitBreaker.getStatus(jobName);
  }

  resetCircuit(jobName: string): void {
    this.circuitBreaker.reset(jobName);
  }

  abortJob(jobName: string, reason?: string): boolean {
    let aborted = false;
    for (const execution of this.activeExecutions.values()) {
      if (execution.jobName !== jobName) continue;
      if (!execution.controller.signal.aborted) {
        execution.controller.abort(new JobAbortedError(jobName, reason));
        this.hooks.onAbort?.({
          jobName,
          runId: execution.runId,
          workerId: this.workerId,
          reason,
        });
        aborted = true;
      }
    }
    return aborted;
  }

  getActiveJobs(): ReadonlyArray<ActiveJobInfo> {
    const nowMs = Date.now();
    return Array.from(this.activeExecutions.values()).map((entry) => ({
      jobName: entry.jobName,
      runId: entry.runId,
      workerId: this.workerId,
      startedAt: entry.startedAt,
      elapsedMs: Math.max(0, nowMs - entry.startedAtMs),
    }));
  }

  isShuttingDown(): boolean {
    return this.shuttingDown;
  }

  async shutdown(options: ShutdownOptions = {}): Promise<ShutdownResult> {
    this.shuttingDown = true;
    for (const handle of [...this.scheduledHandles]) {
      handle.stop();
    }
    this.queuedFollowUps.clear();

    const initialActive = Array.from(this.activeExecutions.values());
    if (initialActive.length === 0) {
      return { completed: 0, aborted: 0, timedOut: false, remainingJobs: [] };
    }

    const gracePeriodMs = Math.max(0, options.gracePeriodMs ?? DEFAULT_SHUTDOWN_GRACE_MS);
    const abortOnTimeout = options.abortOnTimeout ?? true;
    const allDone = Promise.allSettled(initialActive.map((item) => item.promise));

    if (gracePeriodMs > 0) {
      let graceTimer: ReturnType<typeof setTimeout> | undefined;
      const gracePromise = new Promise<'timeout'>((resolve) => {
        graceTimer = setTimeout(() => resolve('timeout'), gracePeriodMs);
        if (typeof graceTimer.unref === 'function') {
          graceTimer.unref();
        }
      });
      await Promise.race([allDone.then(() => 'done' as const), gracePromise]);
      if (graceTimer) clearTimeout(graceTimer);
    }

    const remainingBeforeAbort = Array.from(this.activeExecutions.values());
    if (remainingBeforeAbort.length === 0) {
      return {
        completed: initialActive.length,
        aborted: 0,
        timedOut: false,
        remainingJobs: [],
      };
    }

    if (!abortOnTimeout) {
      return {
        completed: initialActive.length - remainingBeforeAbort.length,
        aborted: 0,
        timedOut: true,
        remainingJobs: remainingBeforeAbort.map((item) => item.jobName),
      };
    }

    let abortedCount = 0;
    for (const execution of remainingBeforeAbort) {
      if (!execution.controller.signal.aborted) {
        execution.controller.abort(new CronGuardShutdownError(execution.jobName));
        this.hooks.onAbort?.({
          jobName: execution.jobName,
          runId: execution.runId,
          workerId: this.workerId,
          reason: 'shutdown',
        });
        abortedCount += 1;
      }
    }

    await Promise.allSettled(remainingBeforeAbort.map((item) => item.promise));
    const stillRemaining = Array.from(this.activeExecutions.values()).map((e) => e.jobName);

    return {
      completed: initialActive.length - abortedCount,
      aborted: abortedCount,
      timedOut: true,
      remainingJobs: stillRemaining,
    };
  }

  getJobStatus(jobName: string): JobMetrics | null | Promise<JobMetrics | null> {
    return mapMaybePromise(this.statusStore.getJobMetrics(jobName), (metrics) =>
      metrics ? this.enrichJobMetrics(metrics) : null,
    );
  }

  getAllStatuses(): ReadonlyArray<JobMetrics> | Promise<ReadonlyArray<JobMetrics>> {
    return mapMaybePromise(this.statusStore.getAllMetrics(), (list) =>
      list.map((metrics) => this.enrichJobMetrics(metrics)),
    );
  }

  async checkHealth(options?: HealthCheckOptions): Promise<HealthReport> {
    const metrics = await this.getAllStatuses();
    return evaluateHealth({
      metrics,
      shuttingDown: this.shuttingDown,
      activeJobs: this.activeExecutions.size,
      options,
    });
  }

  async getPrometheusMetrics(options?: PrometheusFormatOptions): Promise<string> {
    const metrics = await this.getAllStatuses();
    return formatPrometheusMetrics(metrics, {
      workerId: this.workerId,
      ...options,
    });
  }

  private enrichJobMetrics(metrics: JobMetrics): JobMetrics {
    const circuit = this.circuitBreaker.getStatus(metrics.jobName);
    return {
      ...metrics,
      paused: this.pausedJobs.has(metrics.jobName),
      circuitState: circuit?.state ?? 'closed',
    };
  }

  private async isCooldownActive(jobName: string, cooldownKey: string): Promise<boolean> {
    const localExpiry = this.cooldownExpiries.get(jobName);
    if (localExpiry !== undefined) {
      if (localExpiry > Date.now()) {
        return true;
      }
      this.cooldownExpiries.delete(jobName);
    }

    if (this.lockAdapter.getHolder) {
      const holder = await this.lockAdapter.getHolder(cooldownKey).catch(() => null);
      return holder !== null;
    }

    return false;
  }

  private async applyCooldown(params: {
    readonly jobName: string;
    readonly cooldownKey: string;
    readonly lockToken: string;
    readonly cooldownMs: number;
  }): Promise<void> {
    this.cooldownExpiries.set(params.jobName, Date.now() + params.cooldownMs);
    await this.lockAdapter
      .acquire(params.cooldownKey, params.lockToken, params.cooldownMs)
      .catch(() => undefined);
  }

  private async executeLockedRun<TResult>(params: {
    readonly jobName: string;
    readonly runId: string;
    readonly lockKey: string;
    readonly lockToken: string;
    readonly lockTtlMs: number;
    readonly cooldownMs: number;
    readonly cooldownKey: string;
    readonly merged: JobRunOptions;
    readonly handler: GuardedJobHandler<TResult>;
  }): Promise<RunResult<TResult>> {
    const {
      jobName,
      runId,
      lockKey,
      lockToken,
      lockTtlMs,
      cooldownMs,
      cooldownKey,
      merged,
      handler,
    } = params;

    const startedAtMs = Date.now();
    const startedAtIso = new Date(startedAtMs).toISOString();
    const runController = new AbortController();
    const unlinkExternal = linkExternalSignal(merged.signal, runController, jobName);

    let resolveExecution!: () => void;
    const executionGate = new Promise<void>((resolve) => {
      resolveExecution = resolve;
    });

    this.activeExecutions.set(runId, {
      jobName,
      runId,
      workerId: this.workerId,
      startedAt: startedAtIso,
      startedAtMs,
      controller: runController,
      promise: executionGate,
    });

    await this.statusStore.markRunning(jobName, this.workerId, startedAtIso);
    this.hooks.onStart?.({ jobName, runId, workerId: this.workerId });

    const stopHeartbeat = startLockHeartbeat({
      adapter: this.lockAdapter,
      key: lockKey,
      token: lockToken,
      ttlMs: lockTtlMs,
      renewIntervalMs: merged.renewIntervalMs,
      onLockLost: () => {
        this.hooks.onLockLost?.({ jobName, runId, workerId: this.workerId });
        if (merged.abortOnLockLost && !runController.signal.aborted) {
          runController.abort(
            new LockLostError({ jobName, runId, workerId: this.workerId }),
          );
        }
      },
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
            timeoutMs: merged.timeoutMs,
            runSignal: runController.signal,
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
          this.handleCircuitTransition(jobName, 'success', merged);
          if (cooldownMs > 0) {
            await this.applyCooldown({ jobName, cooldownKey, lockToken, cooldownMs });
          }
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
          if (runController.signal.aborted) {
            break;
          }
          const canRetry =
            attempts <= maxRetries &&
            (merged.retry?.retryIf ? merged.retry.retryIf(err, attempts) : true);
          if (!canRetry) break;

          const delay = computeRetryDelayMs(merged.retry ?? {}, attempts);
          this.hooks.onRetry?.({ jobName, runId, attempt: attempts, delayMs: delay, error: err });
          try {
            await sleepWithAbort(delay, runController.signal);
          } catch (sleepErr) {
            lastErr = runController.signal.reason ?? sleepErr;
            break;
          }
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
      this.handleCircuitTransition(jobName, outcome, merged);
      if (cooldownMs > 0 && merged.cooldownApplyOn === 'always') {
        await this.applyCooldown({ jobName, cooldownKey, lockToken, cooldownMs });
      }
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
      unlinkExternal();
      this.activeExecutions.delete(runId);
      await this.lockAdapter.release(lockKey, lockToken).catch(() => false);
      resolveExecution();

      const followUp = this.queuedFollowUps.get(jobName);
      if (followUp && !this.shuttingDown && !this.pausedJobs.has(jobName)) {
        this.queuedFollowUps.delete(jobName);
        void this.run(jobName, followUp.handler, followUp.options).catch(() => undefined);
      }
    }
  }

  private handleCircuitTransition(
    jobName: string,
    outcome: 'success' | 'error' | 'timeout',
    options: JobRunOptions,
  ): void {
    const transition = this.circuitBreaker.recordOutcome({
      jobName,
      outcome,
      options: options.circuitBreaker,
    });
    if (transition.closed) {
      this.hooks.onCircuitClose?.({ jobName });
    }
    if (transition.opened) {
      this.hooks.onCircuitOpen?.({
        jobName,
        ...transition.opened,
      });
    }
  }

  private async recordSkip<TResult>(params: {
    readonly jobName: string;
    readonly runId: string;
    readonly error: Error;
    readonly holder?: string;
    readonly reason?: string;
  }): Promise<RunResult<TResult>> {
    const nowIso = new Date().toISOString();
    const skipRecord: JobRunRecord = {
      runId: params.runId,
      jobName: params.jobName,
      workerId: this.workerId,
      outcome: 'skipped',
      startedAt: nowIso,
      finishedAt: nowIso,
      durationMs: 0,
      attempts: 0,
      errorMessage: params.error.message,
    };
    await this.statusStore.recordRun(skipRecord, 0);
    this.hooks.onSkip?.({
      jobName: params.jobName,
      workerId: this.workerId,
      holder: params.holder,
      reason: params.reason,
    });

    return {
      executed: false,
      outcome: 'skipped',
      runId: params.runId,
      jobName: params.jobName,
      workerId: this.workerId,
      attempts: 0,
      durationMs: 0,
      error: params.error,
    };
  }

  private async handleOverlap<TResult>(
    jobName: string,
    runId: string,
    handler: GuardedJobHandler<TResult>,
    merged: JobRunOptions,
    holder?: string,
  ): Promise<RunResult<TResult>> {
    if (merged.overlapStrategy === 'queue-latest' && !this.shuttingDown) {
      this.queuedFollowUps.set(jobName, {
        handler: handler as GuardedJobHandler<unknown>,
        options: merged,
      });
    }

    const lockedErr = new JobLockedError(jobName, holder);
    const result = await this.recordSkip<TResult>({
      jobName,
      runId,
      error: lockedErr,
      holder,
      reason: 'locked',
    });

    if (merged.throwOnLockConflict) {
      throw lockedErr;
    }

    return result;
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
