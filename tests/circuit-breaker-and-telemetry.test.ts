import { describe, expect, it, vi } from 'vitest';
import {
  CircuitOpenError,
  CronGuard,
  formatPrometheusMetrics,
  JobPausedError,
} from '../src/index';

describe('Circuit breaker, pause/resume, health checks, and Prometheus metrics', () => {
  it('opens circuit after consecutive failures, skips runs while open, and recovers via half-open', async () => {
    const onCircuitOpen = vi.fn();
    const onCircuitClose = vi.fn();
    const guard = new CronGuard({
      circuitBreaker: { failureThreshold: 2, resetTimeoutMs: 60 },
      hooks: { onCircuitOpen, onCircuitClose },
    });

    let shouldFail = true;
    let executions = 0;
    const handler = () => {
      executions += 1;
      if (shouldFail) throw new Error('downstream unavailable');
      return 'ok';
    };

    const r1 = await guard.run('erp-sync', handler);
    const r2 = await guard.run('erp-sync', handler);
    expect(r1.outcome).toBe('error');
    expect(r2.outcome).toBe('error');
    expect(onCircuitOpen).toHaveBeenCalledTimes(1);
    expect(guard.getCircuitState('erp-sync')?.state).toBe('open');

    // While open, handler must not be invoked
    const skipped = await guard.run('erp-sync', handler);
    expect(skipped.executed).toBe(false);
    expect(skipped.outcome).toBe('skipped');
    expect(skipped.error).toBeInstanceOf(CircuitOpenError);
    expect(executions).toBe(2);

    // Wait for resetTimeoutMs -> half-open probe fails -> re-opens
    await new Promise((r) => setTimeout(r, 70));
    const probeFail = await guard.run('erp-sync', handler);
    expect(probeFail.outcome).toBe('error');
    expect(onCircuitOpen).toHaveBeenCalledTimes(2);
    expect(guard.getCircuitState('erp-sync')?.state).toBe('open');

    // Wait again -> half-open probe succeeds -> closes circuit
    await new Promise((r) => setTimeout(r, 70));
    shouldFail = false;
    const probeOk = await guard.run('erp-sync', handler);
    expect(probeOk.outcome).toBe('success');
    expect(probeOk.result).toBe('ok');
    expect(onCircuitClose).toHaveBeenCalledTimes(1);
    expect(guard.getCircuitState('erp-sync')?.state).toBe('closed');
    expect(guard.getCircuitState('erp-sync')?.consecutiveFailures).toBe(0);
  });

  it('respects countTimeouts: false and manual resetCircuit()', async () => {
    const guard = new CronGuard({
      timeoutMs: 15,
      circuitBreaker: { failureThreshold: 1, resetTimeoutMs: 5_000, countTimeouts: false },
    });

    const timeoutRes = await guard.run('slow-job', async () => {
      await new Promise((r) => setTimeout(r, 60));
    });
    expect(timeoutRes.outcome).toBe('timeout');
    expect(guard.getCircuitState('slow-job')).toBeNull();

    // Trip with error and reset manually
    await guard.run(
      'err-job',
      () => {
        throw new Error('bad');
      },
      { circuitBreaker: { failureThreshold: 1, resetTimeoutMs: 5_000 } },
    );
    expect(guard.getCircuitState('err-job')?.state).toBe('open');

    guard.resetCircuit('err-job');
    expect(guard.getCircuitState('err-job')).toBeNull();
    const recovered = await guard.run('err-job', () => 'fine');
    expect(recovered.outcome).toBe('success');
  });

  it('supports pauseJob() and resumeJob() with JobPausedError and enriched status', async () => {
    const guard = new CronGuard();
    await guard.run('cleanup', () => 'initial');

    guard.pauseJob('cleanup');
    expect(guard.isJobPaused('cleanup')).toBe(true);

    const skipped = await guard.run('cleanup', () => 'should-not-run');
    expect(skipped.executed).toBe(false);
    expect(skipped.outcome).toBe('skipped');
    expect(skipped.error).toBeInstanceOf(JobPausedError);

    const pausedStatus = await guard.getJobStatus('cleanup');
    expect(pausedStatus?.paused).toBe(true);
    expect(pausedStatus?.circuitState).toBe('closed');

    guard.resumeJob('cleanup');
    expect(guard.isJobPaused('cleanup')).toBe(false);
    const resumed = await guard.run('cleanup', () => 'ran');
    expect(resumed.outcome).toBe('success');
    expect(resumed.result).toBe('ran');
  });

  it('evaluates job health across consecutive failures, error rates, open circuits, and staleness', async () => {
    const guard = new CronGuard({
      circuitBreaker: { failureThreshold: 2, resetTimeoutMs: 10_000 },
    });

    await guard.run('healthy-job', () => 'ok');
    await guard.run('degraded-job', () => 'ok');
    await guard.run('degraded-job', () => {
      throw new Error('single blip');
    });

    await guard.run('unhealthy-job', () => {
      throw new Error('fail 1');
    });
    await guard.run('unhealthy-job', () => {
      throw new Error('fail 2');
    });

    const fullReport = await guard.checkHealth({ maxConsecutiveFailures: 2 });
    expect(fullReport.status).toBe('unhealthy');
    expect(fullReport.jobs).toHaveLength(3);

    const healthyOnly = await guard.checkHealth({ jobs: ['healthy-job'] });
    expect(healthyOnly.status).toBe('healthy');
    expect(healthyOnly.jobs[0]?.errorRate).toBe(0);

    const degradedOnly = await guard.checkHealth({
      jobs: ['degraded-job'],
      maxConsecutiveFailures: 3,
      maxErrorRate: 0.8,
    });
    expect(degradedOnly.status).toBe('degraded');
    expect(degradedOnly.jobs[0]?.consecutiveFailures).toBe(1);

    // Staleness check
    await new Promise((r) => setTimeout(r, 30));
    const staleReport = await guard.checkHealth({
      jobs: ['healthy-job'],
      maxStaleMs: { 'healthy-job': 10 },
    });
    expect(staleReport.status).toBe('unhealthy');
    expect(staleReport.jobs[0]?.issues[0]).toContain('stale');
  });

  it('exports valid Prometheus exposition text with escaped labels', async () => {
    const guard = new CronGuard({
      workerId: 'node-"1"\\east',
      circuitBreaker: { failureThreshold: 1, resetTimeoutMs: 5_000 },
    });

    await guard.run('sync\norders', () => 'ok');
    await guard.run('fail-job', () => {
      throw new Error('boom');
    });

    const promText = await guard.getPrometheusMetrics({ prefix: 'my_cron_' });
    expect(promText).toContain('# TYPE my_cron_runs_total counter');
    expect(promText).toContain(
      'my_cron_runs_total{worker="node-\\"1\\"\\\\east",job="sync\\norders",outcome="success"} 1',
    );
    expect(promText).toContain(
      'my_cron_circuit_state{worker="node-\\"1\\"\\\\east",job="fail-job"} 2',
    );

    const standalone = formatPrometheusMetrics([]);
    expect(standalone).toContain('# HELP cron_guard_runs_total');
  });

  it('allows only one half-open probe at a time and reports degraded health during shutdown', async () => {
    const guard = new CronGuard({
      circuitBreaker: { failureThreshold: 1, resetTimeoutMs: 25 },
    });

    await guard.run('probe-job', () => {
      throw new Error('initial failure');
    });
    expect(guard.getCircuitState('probe-job')?.state).toBe('open');

    await new Promise((r) => setTimeout(r, 35));

    let releaseProbe!: () => void;
    const probePromise = guard.run('probe-job', async () => {
      await new Promise<void>((resolve) => {
        releaseProbe = resolve;
      });
      return 'probe-ok';
    });

    await new Promise((r) => setTimeout(r, 5));
    const secondWhileProbing = await guard.run('probe-job', () => 'should-skip');
    expect(secondWhileProbing.executed).toBe(false);
    expect(secondWhileProbing.outcome).toBe('skipped');
    expect(secondWhileProbing.error).toBeInstanceOf(CircuitOpenError);

    releaseProbe();
    const probeResult = await probePromise;
    expect(probeResult.outcome).toBe('success');
    expect(guard.getCircuitState('probe-job')?.state).toBe('closed');

    // Open circuit treated as degraded when treatOpenCircuitAsUnhealthy is false, and shutdown sets degraded
    await guard.run('probe-job', () => {
      throw new Error('trip again');
    });
    const degradedCircuit = await guard.checkHealth({
      jobs: ['probe-job'],
      maxConsecutiveFailures: 5,
      treatOpenCircuitAsUnhealthy: false,
    });
    expect(degradedCircuit.status).toBe('degraded');

    await guard.shutdown({ gracePeriodMs: 0 });
    const shutdownHealth = await guard.checkHealth({ jobs: [] });
    expect(shutdownHealth.shuttingDown).toBe(true);
    expect(shutdownHealth.status).toBe('degraded');
  });
});
