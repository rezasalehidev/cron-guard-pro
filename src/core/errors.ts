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
