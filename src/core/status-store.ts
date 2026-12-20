import type { JobMetrics, JobRunRecord, StatusStore } from './types';

const DEFAULT_MAX_HISTORY = 50;

interface MutableMetrics {
  jobName: string;
  status: 'idle' | 'running';
  totalRuns: number;
  successCount: number;
  errorCount: number;
  timeoutCount: number;
  skippedCount: number;
  totalRetries: number;
  consecutiveFailures: number;
  activeWorkerId: string | null;
  lastOutcome: JobRunRecord['outcome'] | null;
  lastRunStartedAt: string | null;
  lastFinishedAt: string | null;
  lastSuccessAt: string | null;
  lastDurationMs: number | null;
  lastErrorMessage: string | null;
  history: JobRunRecord[];
}

function createEmptyMetrics(jobName: string): MutableMetrics {
  return {
    jobName,
    status: 'idle',
    totalRuns: 0,
    successCount: 0,
    errorCount: 0,
    timeoutCount: 0,
    skippedCount: 0,
    totalRetries: 0,
    consecutiveFailures: 0,
    activeWorkerId: null,
    lastOutcome: null,
    lastRunStartedAt: null,
    lastFinishedAt: null,
    lastSuccessAt: null,
    lastDurationMs: null,
    lastErrorMessage: null,
    history: [],
  };
}

/**
 * In-memory execution status and history tracker with bounded ring-buffer history per job.
 */
export class MemoryStatusStore implements StatusStore {
  private readonly store = new Map<string, MutableMetrics>();

  constructor(private readonly maxHistoryPerJob = DEFAULT_MAX_HISTORY) {}

  private getOrCreate(jobName: string): MutableMetrics {
    let entry = this.store.get(jobName);
    if (!entry) {
      entry = createEmptyMetrics(jobName);
      this.store.set(jobName, entry);
    }
    return entry;
  }

  markRunning(jobName: string, workerId: string, startedAt: string): void {
    const entry = this.getOrCreate(jobName);
    entry.status = 'running';
    entry.activeWorkerId = workerId;
    entry.lastRunStartedAt = startedAt;
  }

  recordRun(record: JobRunRecord, retriesUsed: number): void {
    const entry = this.getOrCreate(record.jobName);
    entry.totalRuns += 1;
    entry.totalRetries += retriesUsed;
    entry.lastOutcome = record.outcome;
    entry.lastFinishedAt = record.finishedAt;

    if (record.outcome !== 'skipped') {
      entry.status = 'idle';
      entry.activeWorkerId = null;
      entry.lastRunStartedAt = record.startedAt;
      entry.lastDurationMs = record.durationMs;
    }

    switch (record.outcome) {
      case 'success':
        entry.successCount += 1;
        entry.consecutiveFailures = 0;
        entry.lastSuccessAt = record.finishedAt;
        entry.lastErrorMessage = null;
        break;
      case 'timeout':
        entry.timeoutCount += 1;
        entry.consecutiveFailures += 1;
        entry.lastErrorMessage = record.errorMessage;
        break;
      case 'error':
        entry.errorCount += 1;
        entry.consecutiveFailures += 1;
        entry.lastErrorMessage = record.errorMessage;
        break;
      case 'skipped':
        entry.skippedCount += 1;
        break;
    }

    if (this.maxHistoryPerJob > 0) {
      entry.history.unshift(record);
      if (entry.history.length > this.maxHistoryPerJob) {
        entry.history.length = this.maxHistoryPerJob;
      }
    }
  }

  getJobMetrics(jobName: string): JobMetrics | null {
    const entry = this.store.get(jobName);
    if (!entry) return null;
    return {
      ...entry,
      history: [...entry.history],
    };
  }

  getAllMetrics(): ReadonlyArray<JobMetrics> {
    return Array.from(this.store.values()).map((entry) => ({
      ...entry,
      history: [...entry.history],
    }));
  }
}
