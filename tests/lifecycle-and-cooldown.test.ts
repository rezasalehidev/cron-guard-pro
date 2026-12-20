import { describe, expect, it, vi } from 'vitest';
import {
  CronGuard,
  CronGuardShutdownError,
  JobAbortedError,
  JobCooldownError,
  LockLostError,
  MemoryLockAdapter,
  RedisLockAdapter,
  type LockAdapter,
  type RedisLikeClient,
} from '../src/index';

function createSharedMockRedis(): RedisLikeClient {
  const map = new Map<string, { value: string; expiresAt: number }>();
  const getLive = (k: string) => {
    const entry = map.get(k);
    if (!entry || entry.expiresAt <= Date.now()) {
      map.delete(k);
      return null;
    }
    return entry;
  };
  return {
    get: async (k) => getLive(k)?.value ?? null,
    set: async (k, v, _px, ttl, _nx) => {
      const key = String(k);
      if (getLive(key)) return null;
      map.set(key, { value: String(v), expiresAt: Date.now() + Number(ttl) });
      return 'OK';
    },
    eval: async (script, _numKeys, k, tok, ttl) => {
      const entry = getLive(String(k));
      if (!entry || entry.value !== String(tok)) return 0;
      if (String(script).includes('pexpire')) {
        entry.expiresAt = Date.now() + Number(ttl);
        return 1;
      }
      map.delete(String(k));
      return 1;
    },
  };
}

describe('CronGuard lifecycle, signals, cooldown, and lock-loss', () => {
  it('coalesces overlapping ticks into a single follow-up when overlapStrategy is queue-latest', async () => {
    const guard = new CronGuard();
    const calls: string[] = [];
    let releaseFirst!: () => void;

    const first = guard.run(
      'sync-cache',
      async () => {
        calls.push('first');
        await new Promise<void>((resolve) => {
          releaseFirst = resolve;
        });
      },
      { overlapStrategy: 'queue-latest' },
    );

    await new Promise((r) => setTimeout(r, 5));

    const skip1 = await guard.run(
      'sync-cache',
      async () => {
        calls.push('overlap-1');
      },
      { overlapStrategy: 'queue-latest' },
    );
    const skip2 = await guard.run(
      'sync-cache',
      async () => {
        calls.push('overlap-2');
      },
      { overlapStrategy: 'queue-latest' },
    );

    expect(skip1.outcome).toBe('skipped');
    expect(skip2.outcome).toBe('skipped');

    releaseFirst();
    await first;
    // Allow queued follow-up microtask/async lock acquisition to finish
    await new Promise((r) => setTimeout(r, 20));

    expect(calls).toEqual(['first', 'overlap-2']);
  });

  it('gracefully shuts down, stops intervals, waits within gracePeriod, and aborts hung jobs', async () => {
    const lockAdapter = new MemoryLockAdapter();
    const onAbort = vi.fn();
    const guard = new CronGuard({ lockAdapter, hooks: { onAbort } });

    const intervalRuns: number[] = [];
    const handle = guard.scheduleInterval('heartbeat', 15, () => {
      intervalRuns.push(Date.now());
    });
    expect(handle.isActive()).toBe(true);

    let signalAborted = false;
    const hungPromise = guard.run('hung-job', async (ctx) => {
      expect(guard.getActiveJobs()).toHaveLength(1);
      expect(guard.getActiveJobs()[0]?.jobName).toBe('hung-job');
      ctx.signal.addEventListener('abort', () => {
        signalAborted = true;
      });
      await new Promise((resolve) => setTimeout(resolve, 500));
    });

    await new Promise((r) => setTimeout(r, 10));

    const shutdownResult = await guard.shutdown({ gracePeriodMs: 25, abortOnTimeout: true });
    const hungResult = await hungPromise;

    expect(guard.isShuttingDown()).toBe(true);
    expect(handle.isActive()).toBe(false);
    expect(shutdownResult.timedOut).toBe(true);
    expect(shutdownResult.aborted).toBe(1);
    expect(shutdownResult.remainingJobs).toEqual([]);
    expect(signalAborted).toBe(true);
    expect(hungResult.outcome).toBe('error');
    expect(hungResult.error).toBeInstanceOf(CronGuardShutdownError);
    expect(onAbort).toHaveBeenCalledTimes(1);

    // Lock must be released cleanly after forced shutdown
    expect(await lockAdapter.getHolder('cron-guard:lock:hung-job')).toBeNull();

    // New runs during/after shutdown are rejected cleanly
    const postShutdown = await guard.run('after-shutdown', () => 'nope');
    expect(postShutdown.executed).toBe(false);
    expect(postShutdown.outcome).toBe('skipped');
    expect(postShutdown.error).toBeInstanceOf(CronGuardShutdownError);
  });

  it('completes in-flight jobs without aborting when they finish inside gracePeriodMs', async () => {
    const guard = new CronGuard();
    const runPromise = guard.run('fast-job', async () => {
      await new Promise((r) => setTimeout(r, 20));
      return 'done';
    });

    await new Promise((r) => setTimeout(r, 5));
    const shutdownRes = await guard.shutdown({ gracePeriodMs: 200 });
    const runRes = await runPromise;

    expect(shutdownRes).toEqual({
      completed: 1,
      aborted: 0,
      timedOut: false,
      remainingJobs: [],
    });
    expect(runRes.outcome).toBe('success');
    expect(runRes.result).toBe('done');
  });

  it('supports manual abortJob() and external AbortSignal cancellation including during retry sleep', async () => {
    const onAbort = vi.fn();
    const guard = new CronGuard({ hooks: { onAbort } });

    // Manual abortJob
    const running = guard.run('manual-cancel', async (ctx) => {
      await new Promise((_, reject) => {
        ctx.signal.addEventListener('abort', () => reject(ctx.signal.reason));
      });
    });

    await new Promise((r) => setTimeout(r, 10));
    expect(guard.abortJob('manual-cancel', 'operator requested')).toBe(true);
    expect(guard.abortJob('non-existent')).toBe(false);

    const abortedRes = await running;
    expect(abortedRes.outcome).toBe('error');
    expect(abortedRes.error).toBeInstanceOf(JobAbortedError);
    expect(abortedRes.error?.message).toContain('operator requested');
    expect(onAbort).toHaveBeenCalledTimes(1);

    // External signal interrupts retry backoff sleep immediately
    const externalController = new AbortController();
    const retryPromise = guard.run(
      'retry-cancel',
      async () => {
        throw new Error('fail first attempt');
      },
      {
        signal: externalController.signal,
        retry: { maxRetries: 3, delayMs: 5_000, jitter: false },
      },
    );

    await new Promise((r) => setTimeout(r, 15));
    externalController.abort(new Error('caller cancelled'));
    const retryRes = await retryPromise;

    expect(retryRes.outcome).toBe('error');
    expect(retryRes.attempts).toBe(1);
    expect(retryRes.error?.message).toBe('caller cancelled');

    // Already-aborted external signal skips before acquiring lock
    const preAborted = await guard.run('pre-aborted', () => 'never', {
      signal: externalController.signal,
    });
    expect(preAborted.executed).toBe(false);
    expect(preAborted.outcome).toBe('skipped');
    expect(preAborted.error).toBeInstanceOf(JobAbortedError);
  });

  it('aborts job with LockLostError when heartbeat detects lost distributed lock', async () => {
    const onLockLost = vi.fn();
    const flakyAdapter: LockAdapter = {
      acquire: async (_k, token) => ({ acquired: true, token }),
      renew: async () => false, // Simulate Redis failover / expired lease
      release: async () => true,
    };

    const guard = new CronGuard({
      workerId: 'worker-flaky',
      lockAdapter: flakyAdapter,
      renewIntervalMs: 100,
      abortOnLockLost: true,
      hooks: { onLockLost },
    });

    const result = await guard.run('lease-sensitive', async () => {
      await new Promise((resolve) => setTimeout(resolve, 400));
      return 'should-not-finish';
    });

    expect(onLockLost).toHaveBeenCalledTimes(1);
    expect(result.outcome).toBe('error');
    expect(result.error).toBeInstanceOf(LockLostError);
  });

  it('enforces distributed cooldownMs across workers to prevent clock-skew duplicate runs', async () => {
    const sharedRedis = createSharedMockRedis();
    const worker1 = new CronGuard({
      workerId: 'pod-1',
      lockAdapter: new RedisLockAdapter(sharedRedis),
      cooldownMs: 80,
    });
    const worker2 = new CronGuard({
      workerId: 'pod-2',
      lockAdapter: new RedisLockAdapter(sharedRedis),
      cooldownMs: 80,
    });

    let runCount = 0;
    const r1 = await worker1.run('minute-tick', async () => {
      runCount += 1;
      return 'ok';
    });
    expect(r1.outcome).toBe('success');

    // Pod 2 wakes up 10ms later for the same minute tick -> skipped due to distributed cooldown
    const r2 = await worker2.run('minute-tick', async () => {
      runCount += 1;
      return 'duplicate';
    });
    expect(r2.executed).toBe(false);
    expect(r2.outcome).toBe('skipped');
    expect(r2.error).toBeInstanceOf(JobCooldownError);
    expect(runCount).toBe(1);

    // Wait for cooldown to expire, then worker2 can run
    await new Promise((r) => setTimeout(r, 95));
    const r3 = await worker2.run('minute-tick', async () => {
      runCount += 1;
      return 'next-tick';
    });
    expect(r3.outcome).toBe('success');
    expect(r3.result).toBe('next-tick');
    expect(runCount).toBe(2);
  });

  it('supports shutdown with abortOnTimeout: false without aborting in-flight jobs', async () => {
    const guard = new CronGuard();
    let releaseJob!: () => void;

    const jobPromise = guard.run('slow-no-abort', async () => {
      await new Promise<void>((resolve) => {
        releaseJob = resolve;
      });
      return 'finished-later';
    });

    await new Promise((r) => setTimeout(r, 10));
    const shutdownRes = await guard.shutdown({ gracePeriodMs: 15, abortOnTimeout: false });
    expect(shutdownRes).toEqual({
      completed: 0,
      aborted: 0,
      timedOut: true,
      remainingJobs: ['slow-no-abort'],
    });

    releaseJob();
    const jobRes = await jobPromise;
    expect(jobRes.outcome).toBe('success');
    expect(jobRes.result).toBe('finished-later');
    expect(guard.getActiveJobs()).toEqual([]);
  });

  it('respects cooldownApplyOn option for failed runs', async () => {
    const guard = new CronGuard();

    // Default cooldownApplyOn='success' does not apply cooldown after an error
    const failDefault = await guard.run(
      'err-job',
      () => {
        throw new Error('boom');
      },
      { cooldownMs: 100 },
    );
    expect(failDefault.outcome).toBe('error');

    const immediateRetry = await guard.run('err-job', () => 'recovered', { cooldownMs: 100 });
    expect(immediateRetry.outcome).toBe('success');

    // cooldownApplyOn='always' applies cooldown even after failure
    const failAlways = await guard.run(
      'err-always',
      () => {
        throw new Error('boom');
      },
      { cooldownMs: 100, cooldownApplyOn: 'always' },
    );
    expect(failAlways.outcome).toBe('error');

    const blockedAfterFailure = await guard.run('err-always', () => 'blocked', {
      cooldownMs: 100,
      cooldownApplyOn: 'always',
    });
    expect(blockedAfterFailure.outcome).toBe('skipped');
    expect(blockedAfterFailure.error).toBeInstanceOf(JobCooldownError);
  });
});
