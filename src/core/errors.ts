export class JobTimeoutError extends Error {
  readonly jobName: string;
  readonly timeoutMs: number;
  readonly attempt: number;

  constructor(params: { jobName: string; timeoutMs: number; attempt: number }) {
    super(`Job "${params.jobName}" timed out after ${params.timeoutMs}ms (attempt ${params.attempt}).`);
    this.name = 'JobTimeoutError';
    this.jobName = params.jobName;
    this.timeoutMs = params.timeoutMs;
    this.attempt = params.attempt;
  }
}

export class JobLockedError extends Error {
  readonly jobName: string;
  readonly holderWorkerId?: string;

  constructor(jobName: string, holderWorkerId?: string) {
    const holderNote = holderWorkerId ? ` by "${holderWorkerId}"` : '';
    super(`Job "${jobName}" is already running${holderNote}.`);
    this.name = 'JobLockedError';
    this.jobName = jobName;
    this.holderWorkerId = holderWorkerId;
  }
}

export class LockLostError extends Error {
  readonly jobName: string;
  readonly runId: string;
  readonly workerId: string;

  constructor(params: { jobName: string; runId: string; workerId: string }) {
    super(`Lock lost for job "${params.jobName}" on worker "${params.workerId}" (run ${params.runId}).`);
    this.name = 'LockLostError';
    this.jobName = params.jobName;
    this.runId = params.runId;
    this.workerId = params.workerId;
  }
}

export class CronGuardShutdownError extends Error {
  readonly jobName: string;

  constructor(jobName: string) {
    super(`CronGuard is shutting down; job "${jobName}" cannot execute.`);
    this.name = 'CronGuardShutdownError';
    this.jobName = jobName;
  }
}

export class CircuitOpenError extends Error {
  readonly jobName: string;
  readonly nextAttemptAt: string;

  constructor(jobName: string, nextAttemptAt: string) {
    super(`Circuit breaker is open for job "${jobName}" until ${nextAttemptAt}.`);
    this.name = 'CircuitOpenError';
    this.jobName = jobName;
    this.nextAttemptAt = nextAttemptAt;
  }
}

export class JobPausedError extends Error {
  readonly jobName: string;

  constructor(jobName: string) {
    super(`Job "${jobName}" is currently paused.`);
    this.name = 'JobPausedError';
    this.jobName = jobName;
  }
}

export class JobCooldownError extends Error {
  readonly jobName: string;
  readonly cooldownMs: number;

  constructor(jobName: string, cooldownMs: number) {
    super(`Job "${jobName}" is in cooldown (${cooldownMs}ms window).`);
    this.name = 'JobCooldownError';
    this.jobName = jobName;
    this.cooldownMs = cooldownMs;
  }
}

export class JobAbortedError extends Error {
  readonly jobName: string;
  readonly reason?: string;

  constructor(jobName: string, reason?: string) {
    const suffix = reason ? `: ${reason}` : '.';
    super(`Job "${jobName}" was aborted${suffix}`);
    this.name = 'JobAbortedError';
    this.jobName = jobName;
    this.reason = reason;
  }
}
