export type JobStatus = 'idle' | 'running';

export type ExecutionOutcome = 'success' | 'error' | 'timeout' | 'skipped';

export type BackoffStrategy = 'fixed' | 'exponential' | 'linear';

export type OverlapStrategy = 'skip' | 'queue-latest';

export type CircuitState = 'closed' | 'open' | 'half-open';

export type HealthStatus = 'healthy' | 'degraded' | 'unhealthy';

export type CooldownTrigger = 'success' | 'always';

export interface LockAcquireResult {
  readonly acquired: boolean;
  readonly token: string;
  readonly currentHolder?: string;
}

export interface LockAdapter {
  acquire(key: string, token: string, ttlMs: number): Promise<LockAcquireResult>;
  renew(key: string, token: string, ttlMs: number): Promise<boolean>;
  release(key: string, token: string): Promise<boolean>;
  getHolder?(key: string): Promise<string | null>;
}

export interface JobExecutionContext {
  readonly jobName: string;
  readonly runId: string;
  readonly workerId: string;
  readonly attempt: number;
  readonly signal: AbortSignal;
}

export type GuardedJobHandler<TResult = unknown> = (
  ctx: JobExecutionContext,
) => Promise<TResult> | TResult;

export interface RetryOptions {
  readonly maxRetries?: number;
  readonly delayMs?: number;
  readonly maxDelayMs?: number;
  readonly backoff?: BackoffStrategy;
  readonly jitter?: boolean;
  readonly retryIf?: (error: unknown, attempt: number) => boolean;
}

export interface CircuitBreakerOptions {
  readonly failureThreshold: number;
  readonly resetTimeoutMs: number;
  readonly countTimeouts?: boolean;
}

export interface CircuitBreakerStatus {
  readonly jobName: string;
  readonly state: CircuitState;
  readonly consecutiveFailures: number;
  readonly openedAt: string | null;
  readonly nextAttemptAt: string | null;
}

export interface JobRunRecord {
  readonly runId: string;
  readonly jobName: string;
  readonly workerId: string;
  readonly outcome: ExecutionOutcome;
  readonly startedAt: string;
  readonly finishedAt: string;
  readonly durationMs: number;
  readonly attempts: number;
  readonly errorMessage: string | null;
}

export interface JobMetrics {
  readonly jobName: string;
  readonly status: JobStatus;
  readonly totalRuns: number;
  readonly successCount: number;
  readonly errorCount: number;
  readonly timeoutCount: number;
  readonly skippedCount: number;
  readonly totalRetries: number;
  readonly consecutiveFailures?: number;
  readonly activeWorkerId: string | null;
  readonly lastOutcome: ExecutionOutcome | null;
  readonly lastRunStartedAt: string | null;
  readonly lastFinishedAt: string | null;
  readonly lastSuccessAt?: string | null;
  readonly lastDurationMs: number | null;
  readonly lastErrorMessage: string | null;
  readonly paused?: boolean;
  readonly circuitState?: CircuitState;
  readonly history: ReadonlyArray<JobRunRecord>;
}

export interface StatusStore {
  markRunning(jobName: string, workerId: string, startedAt: string): Promise<void> | void;
  recordRun(record: JobRunRecord, retriesUsed: number): Promise<void> | void;
  getJobMetrics(jobName: string): Promise<JobMetrics | null> | JobMetrics | null;
  getAllMetrics(): Promise<ReadonlyArray<JobMetrics>> | ReadonlyArray<JobMetrics>;
}

export interface CronGuardHooks {
  readonly onStart?: (ctx: { jobName: string; runId: string; workerId: string }) => void;
  readonly onSkip?: (info: { jobName: string; workerId: string; holder?: string; reason?: string }) => void;
  readonly onRetry?: (info: {
    jobName: string;
    runId: string;
    attempt: number;
    delayMs: number;
    error: unknown;
  }) => void;
  readonly onSuccess?: (record: JobRunRecord, result: unknown) => void;
  readonly onTimeout?: (record: JobRunRecord, error: Error) => void;
  readonly onError?: (record: JobRunRecord, error: unknown) => void;
  readonly onLockLost?: (info: { jobName: string; runId: string; workerId: string }) => void;
  readonly onCircuitOpen?: (info: {
    jobName: string;
    consecutiveFailures: number;
    resetTimeoutMs: number;
    nextAttemptAt: string;
  }) => void;
  readonly onCircuitClose?: (info: { jobName: string }) => void;
  readonly onAbort?: (info: { jobName: string; runId: string; workerId: string; reason?: string }) => void;
}

export interface JobRunOptions {
  readonly lockTtlMs?: number;
  readonly renewIntervalMs?: number;
  readonly timeoutMs?: number;
  readonly overlapStrategy?: OverlapStrategy;
  readonly throwOnLockConflict?: boolean;
  readonly retry?: RetryOptions;
  readonly signal?: AbortSignal;
  readonly abortOnLockLost?: boolean;
  readonly cooldownMs?: number;
  readonly cooldownApplyOn?: CooldownTrigger;
  readonly circuitBreaker?: CircuitBreakerOptions;
  readonly metadata?: Readonly<Record<string, unknown>>;
}

export interface CronGuardOptions extends JobRunOptions {
  readonly workerId?: string;
  readonly keyPrefix?: string;
  readonly lockAdapter?: LockAdapter;
  readonly statusStore?: StatusStore;
  readonly maxHistoryPerJob?: number;
  readonly hooks?: CronGuardHooks;
}

export interface RunResult<TResult = unknown> {
  readonly executed: boolean;
  readonly outcome: ExecutionOutcome;
  readonly runId: string;
  readonly jobName: string;
  readonly workerId: string;
  readonly attempts: number;
  readonly durationMs: number;
  readonly result?: TResult;
  readonly error?: Error;
}

export interface ScheduledJobHandle {
  readonly stop: () => void;
  readonly triggerNow: () => Promise<RunResult<unknown>>;
  readonly isActive: () => boolean;
}

export interface ActiveJobInfo {
  readonly jobName: string;
  readonly runId: string;
  readonly workerId: string;
  readonly startedAt: string;
  readonly elapsedMs: number;
}

export interface ShutdownOptions {
  readonly gracePeriodMs?: number;
  readonly abortOnTimeout?: boolean;
}

export interface ShutdownResult {
  readonly completed: number;
  readonly aborted: number;
  readonly timedOut: boolean;
  readonly remainingJobs: ReadonlyArray<string>;
}

export interface HealthCheckOptions {
  readonly jobs?: ReadonlyArray<string>;
  readonly maxConsecutiveFailures?: number;
  readonly maxErrorRate?: number;
  readonly minRunsForErrorRate?: number;
  readonly maxStaleMs?: number | Readonly<Record<string, number>>;
  readonly treatOpenCircuitAsUnhealthy?: boolean;
}

export interface JobHealthSummary {
  readonly jobName: string;
  readonly status: HealthStatus;
  readonly runStatus: JobStatus;
  readonly paused: boolean;
  readonly circuitState: CircuitState;
  readonly consecutiveFailures: number;
  readonly errorRate: number;
  readonly lastSuccessAt: string | null;
  readonly issues: ReadonlyArray<string>;
}

export interface HealthReport {
  readonly status: HealthStatus;
  readonly timestamp: string;
  readonly shuttingDown: boolean;
  readonly activeJobs: number;
  readonly jobs: ReadonlyArray<JobHealthSummary>;
}

export interface PrometheusFormatOptions {
  readonly prefix?: string;
  readonly workerId?: string;
}
