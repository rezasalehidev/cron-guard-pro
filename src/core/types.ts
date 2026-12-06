export type JobStatus = 'idle' | 'running';

export type ExecutionOutcome = 'success' | 'error' | 'timeout' | 'skipped';

export type BackoffStrategy = 'fixed' | 'exponential' | 'linear';

export type OverlapStrategy = 'skip' | 'queue-latest';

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
  readonly activeWorkerId: string | null;
  readonly lastOutcome: ExecutionOutcome | null;
  readonly lastRunStartedAt: string | null;
  readonly lastFinishedAt: string | null;
  readonly lastDurationMs: number | null;
  readonly lastErrorMessage: string | null;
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
  readonly onSkip?: (info: { jobName: string; workerId: string; holder?: string }) => void;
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
}

export interface JobRunOptions {
  readonly lockTtlMs?: number;
  readonly renewIntervalMs?: number;
  readonly timeoutMs?: number;
  readonly overlapStrategy?: OverlapStrategy;
  readonly throwOnLockConflict?: boolean;
  readonly retry?: RetryOptions;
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
