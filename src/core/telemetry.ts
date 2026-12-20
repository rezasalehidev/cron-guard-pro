import type {
  CircuitState,
  HealthCheckOptions,
  HealthReport,
  HealthStatus,
  JobHealthSummary,
  JobMetrics,
  PrometheusFormatOptions,
} from './types';

const DEFAULT_MAX_CONSECUTIVE_FAILURES = 3;
const DEFAULT_MAX_ERROR_RATE = 0.5;
const DEFAULT_MIN_RUNS_FOR_ERROR_RATE = 5;
const DEFAULT_METRICS_PREFIX = 'cron_guard_';

function resolveStaleThresholdMs(
  jobName: string,
  maxStaleMs?: number | Readonly<Record<string, number>>,
): number | undefined {
  if (typeof maxStaleMs === 'number') return maxStaleMs;
  if (maxStaleMs && typeof maxStaleMs === 'object') return maxStaleMs[jobName];
  return undefined;
}

function computeJobErrorRate(metrics: JobMetrics): number {
  const executedRuns = metrics.successCount + metrics.errorCount + metrics.timeoutCount;
  if (executedRuns === 0) return 0;
  return (metrics.errorCount + metrics.timeoutCount) / executedRuns;
}

function worstStatus(current: HealthStatus, candidate: HealthStatus): HealthStatus {
  if (current === 'unhealthy' || candidate === 'unhealthy') return 'unhealthy';
  if (current === 'degraded' || candidate === 'degraded') return 'degraded';
  return 'healthy';
}

function evaluateJobHealth(params: {
  readonly metrics: JobMetrics;
  readonly options: HealthCheckOptions;
  readonly nowMs: number;
}): JobHealthSummary {
  const { metrics, options, nowMs } = params;
  const issues: string[] = [];
  let status: HealthStatus = 'healthy';

  const maxConsecutive = options.maxConsecutiveFailures ?? DEFAULT_MAX_CONSECUTIVE_FAILURES;
  const maxErrorRate = options.maxErrorRate ?? DEFAULT_MAX_ERROR_RATE;
  const minRuns = options.minRunsForErrorRate ?? DEFAULT_MIN_RUNS_FOR_ERROR_RATE;
  const treatOpenAsUnhealthy = options.treatOpenCircuitAsUnhealthy ?? true;

  const circuitState: CircuitState = metrics.circuitState ?? 'closed';
  const paused = Boolean(metrics.paused);
  const consecutiveFailures = metrics.consecutiveFailures ?? 0;
  const executedRuns = metrics.successCount + metrics.errorCount + metrics.timeoutCount;
  const errorRate = computeJobErrorRate(metrics);
  const lastSuccessAt = metrics.lastSuccessAt ?? null;

  if (circuitState === 'open') {
    issues.push('Circuit breaker is open.');
    status = worstStatus(status, treatOpenAsUnhealthy ? 'unhealthy' : 'degraded');
  } else if (circuitState === 'half-open') {
    issues.push('Circuit breaker is half-open (probing).');
    status = worstStatus(status, 'degraded');
  }

  if (maxConsecutive > 0 && consecutiveFailures >= maxConsecutive) {
    issues.push(
      `Consecutive failures (${consecutiveFailures}) reached threshold (${maxConsecutive}).`,
    );
    status = worstStatus(status, 'unhealthy');
  } else if (consecutiveFailures > 0) {
    issues.push(`Recent failure streak (${consecutiveFailures} consecutive).`);
    status = worstStatus(status, 'degraded');
  }

  if (executedRuns >= minRuns && errorRate > maxErrorRate) {
    const pct = Math.round(errorRate * 100);
    const maxPct = Math.round(maxErrorRate * 100);
    issues.push(`Error rate (${pct}%) exceeded threshold (${maxPct}%).`);
    status = worstStatus(status, 'unhealthy');
  }

  const staleThresholdMs = resolveStaleThresholdMs(metrics.jobName, options.maxStaleMs);
  if (staleThresholdMs !== undefined && staleThresholdMs > 0) {
    const referenceIso = lastSuccessAt ?? metrics.lastFinishedAt;
    if (!referenceIso) {
      if (metrics.status !== 'running') {
        issues.push('No completed runs recorded yet.');
        status = worstStatus(status, 'degraded');
      }
    } else {
      const ageMs = nowMs - Date.parse(referenceIso);
      if (Number.isFinite(ageMs) && ageMs > staleThresholdMs) {
        issues.push(`Job is stale (${Math.round(ageMs)}ms since last success > ${staleThresholdMs}ms).`);
        status = worstStatus(status, 'unhealthy');
      }
    }
  }

  return {
    jobName: metrics.jobName,
    status,
    runStatus: metrics.status,
    paused,
    circuitState,
    consecutiveFailures,
    errorRate,
    lastSuccessAt,
    issues,
  };
}

/**
 * Evaluates health across all tracked cron jobs against failure, error-rate, circuit, and staleness thresholds.
 */
export function evaluateHealth(params: {
  readonly metrics: ReadonlyArray<JobMetrics>;
  readonly shuttingDown: boolean;
  readonly activeJobs: number;
  readonly options?: HealthCheckOptions;
  readonly nowMs?: number;
}): HealthReport {
  const options = params.options ?? {};
  const nowMs = params.nowMs ?? Date.now();
  const filterSet = options.jobs ? new Set(options.jobs) : null;
  const filteredMetrics = filterSet
    ? params.metrics.filter((item) => filterSet.has(item.jobName))
    : params.metrics;

  const jobs = filteredMetrics.map((metrics) =>
    evaluateJobHealth({ metrics, options, nowMs }),
  );

  let overall: HealthStatus = params.shuttingDown ? 'degraded' : 'healthy';
  for (const job of jobs) {
    overall = worstStatus(overall, job.status);
  }

  return {
    status: overall,
    timestamp: new Date(nowMs).toISOString(),
    shuttingDown: params.shuttingDown,
    activeJobs: params.activeJobs,
    jobs,
  };
}

function escapePromLabel(value: string): string {
  return value.replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n');
}

function formatLabels(labels: Readonly<Record<string, string>>): string {
  const entries = Object.entries(labels);
  if (entries.length === 0) return '';
  const body = entries
    .map(([key, value]) => `${key}="${escapePromLabel(value)}"`)
    .join(',');
  return `{${body}}`;
}

function circuitStateToGauge(state?: CircuitState): number {
  switch (state) {
    case 'open':
      return 2;
    case 'half-open':
      return 1;
    case 'closed':
    default:
      return 0;
  }
}

/**
 * Formats JobMetrics snapshots into Prometheus text exposition format (0.0.4).
 */
export function formatPrometheusMetrics(
  metrics: ReadonlyArray<JobMetrics>,
  options: PrometheusFormatOptions = {},
): string {
  const prefix = options.prefix ?? DEFAULT_METRICS_PREFIX;
  const baseLabels: Record<string, string> = options.workerId
    ? { worker: options.workerId }
    : {};

  const lines: string[] = [
    `# HELP ${prefix}runs_total Total cron job runs by job and outcome.`,
    `# TYPE ${prefix}runs_total counter`,
    `# HELP ${prefix}retries_total Total retry attempts performed per job.`,
    `# TYPE ${prefix}retries_total counter`,
    `# HELP ${prefix}job_running Whether the job is currently running (1) or idle (0).`,
    `# TYPE ${prefix}job_running gauge`,
    `# HELP ${prefix}last_duration_ms Duration of the last non-skipped run in milliseconds.`,
    `# TYPE ${prefix}last_duration_ms gauge`,
    `# HELP ${prefix}circuit_state Circuit breaker state (0=closed, 1=half-open, 2=open).`,
    `# TYPE ${prefix}circuit_state gauge`,
  ];

  for (const job of metrics) {
    const jobLabels = { ...baseLabels, job: job.jobName };
    const outcomes: ReadonlyArray<readonly [string, number]> = [
      ['success', job.successCount],
      ['error', job.errorCount],
      ['timeout', job.timeoutCount],
      ['skipped', job.skippedCount],
    ];

    for (const [outcome, count] of outcomes) {
      lines.push(`${prefix}runs_total${formatLabels({ ...jobLabels, outcome })} ${count}`);
    }

    lines.push(`${prefix}retries_total${formatLabels(jobLabels)} ${job.totalRetries}`);
    lines.push(`${prefix}job_running${formatLabels(jobLabels)} ${job.status === 'running' ? 1 : 0}`);
    lines.push(`${prefix}last_duration_ms${formatLabels(jobLabels)} ${job.lastDurationMs ?? 0}`);
    lines.push(
      `${prefix}circuit_state${formatLabels(jobLabels)} ${circuitStateToGauge(job.circuitState)}`,
    );
  }

  return `${lines.join('\n')}\n`;
}
