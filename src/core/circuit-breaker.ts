import type {
  CircuitBreakerOptions,
  CircuitBreakerStatus,
  CircuitState,
  ExecutionOutcome,
} from './types';

interface MutableCircuitEntry {
  state: CircuitState;
  consecutiveFailures: number;
  openedAtMs: number | null;
  nextAttemptAtMs: number | null;
  halfOpenInFlight: boolean;
}

export interface CircuitCheckResult {
  readonly allowed: boolean;
  readonly state: CircuitState;
  readonly isHalfOpenProbe: boolean;
  readonly nextAttemptAt: string | null;
}

export interface CircuitTransitionResult {
  readonly opened?: {
    readonly consecutiveFailures: number;
    readonly resetTimeoutMs: number;
    readonly nextAttemptAt: string;
  };
  readonly closed?: boolean;
}

/**
 * Per-job circuit breaker state machine supporting closed, open, and half-open states.
 */
export class CircuitBreakerManager {
  private readonly circuits = new Map<string, MutableCircuitEntry>();

  private getOrCreate(jobName: string): MutableCircuitEntry {
    let entry = this.circuits.get(jobName);
    if (!entry) {
      entry = {
        state: 'closed',
        consecutiveFailures: 0,
        openedAtMs: null,
        nextAttemptAtMs: null,
        halfOpenInFlight: false,
      };
      this.circuits.set(jobName, entry);
    }
    return entry;
  }

  canExecute(
    jobName: string,
    options?: CircuitBreakerOptions,
    nowMs = Date.now(),
  ): CircuitCheckResult {
    const entry = this.circuits.get(jobName);
    if (!options || options.failureThreshold <= 0) {
      return {
        allowed: true,
        state: entry?.state ?? 'closed',
        isHalfOpenProbe: false,
        nextAttemptAt: null,
      };
    }

    if (!entry || entry.state === 'closed') {
      return { allowed: true, state: 'closed', isHalfOpenProbe: false, nextAttemptAt: null };
    }

    if (entry.state === 'open') {
      const nextAttemptAtMs = entry.nextAttemptAtMs ?? nowMs;
      if (nowMs < nextAttemptAtMs) {
        return {
          allowed: false,
          state: 'open',
          isHalfOpenProbe: false,
          nextAttemptAt: new Date(nextAttemptAtMs).toISOString(),
        };
      }
      entry.state = 'half-open';
      entry.halfOpenInFlight = true;
      return { allowed: true, state: 'half-open', isHalfOpenProbe: true, nextAttemptAt: null };
    }

    // Only permit one local probe while in half-open state.
    if (entry.halfOpenInFlight) {
      const nextAttemptAt = entry.nextAttemptAtMs
        ? new Date(entry.nextAttemptAtMs).toISOString()
        : new Date(nowMs + Math.max(1, options.resetTimeoutMs)).toISOString();
      return { allowed: false, state: 'half-open', isHalfOpenProbe: false, nextAttemptAt };
    }

    entry.halfOpenInFlight = true;
    return { allowed: true, state: 'half-open', isHalfOpenProbe: true, nextAttemptAt: null };
  }

  releaseHalfOpenProbe(jobName: string): void {
    const entry = this.circuits.get(jobName);
    if (entry) {
      entry.halfOpenInFlight = false;
    }
  }

  recordSuccess(jobName: string): CircuitTransitionResult {
    const entry = this.circuits.get(jobName);
    if (!entry) return {};
    const wasNotClosed = entry.state !== 'closed';
    entry.state = 'closed';
    entry.consecutiveFailures = 0;
    entry.openedAtMs = null;
    entry.nextAttemptAtMs = null;
    entry.halfOpenInFlight = false;
    return wasNotClosed ? { closed: true } : {};
  }

  recordOutcome(params: {
    readonly jobName: string;
    readonly outcome: ExecutionOutcome;
    readonly options?: CircuitBreakerOptions;
    readonly nowMs?: number;
  }): CircuitTransitionResult {
    if (params.outcome === 'success') {
      return this.recordSuccess(params.jobName);
    }

    if (params.outcome === 'skipped') {
      return {};
    }

    const countTimeouts = params.options?.countTimeouts ?? true;
    if (params.outcome === 'timeout' && !countTimeouts) {
      return {};
    }

    const entry = this.getOrCreate(params.jobName);
    entry.consecutiveFailures += 1;
    entry.halfOpenInFlight = false;

    const threshold = params.options?.failureThreshold ?? 0;
    if (threshold <= 0) {
      return {};
    }

    const shouldOpen = entry.state === 'half-open' || entry.consecutiveFailures >= threshold;
    if (!shouldOpen) {
      return {};
    }

    const nowMs = params.nowMs ?? Date.now();
    const resetTimeoutMs = Math.max(1, params.options?.resetTimeoutMs ?? 30_000);
    const nextAttemptAtMs = nowMs + resetTimeoutMs;
    const nextAttemptAt = new Date(nextAttemptAtMs).toISOString();

    entry.state = 'open';
    entry.openedAtMs = nowMs;
    entry.nextAttemptAtMs = nextAttemptAtMs;

    return {
      opened: {
        consecutiveFailures: entry.consecutiveFailures,
        resetTimeoutMs,
        nextAttemptAt,
      },
    };
  }

  getStatus(jobName: string): CircuitBreakerStatus | null {
    const entry = this.circuits.get(jobName);
    if (!entry) return null;
    return {
      jobName,
      state: entry.state,
      consecutiveFailures: entry.consecutiveFailures,
      openedAt: entry.openedAtMs !== null ? new Date(entry.openedAtMs).toISOString() : null,
      nextAttemptAt: entry.nextAttemptAtMs !== null ? new Date(entry.nextAttemptAtMs).toISOString() : null,
    };
  }

  reset(jobName: string): void {
    this.circuits.delete(jobName);
  }
}
