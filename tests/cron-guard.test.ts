import { describe, expect, it, vi } from 'vitest';
import { CronGuard, JobTimeoutError, MemoryLockAdapter, RedisLockAdapter, type RedisLikeClient } from '../src/index';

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

describe('CronGuard orchestration', () => {
  it('prevents overlapping runs of the same job and tracks status/history', async () => {
    const guard = new CronGuard({ workerId: 'api-node-1' });
    let executionCount = 0;
    let releaseJob!: () => void;

    const firstPromise = guard.run('sync-orders', async () => {
      executionCount += 1;
      expect((await guard.getJobStatus('sync-orders'))?.status).toBe('running');
      await new Promise<void>((resolve) => {
        releaseJob = resolve;
      });
      return 'synced';
    });

    // Wait microtask so lock is acquired before firing overlapping ticks
    await new Promise((r) => setTimeout(r, 10));
    const overlap1 = await guard.run('sync-orders', async () => 'overlap-1');
    const overlap2 = await guard.run('sync-orders', async () => 'overlap-2');

    expect(overlap1.executed).toBe(false);
    expect(overlap1.outcome).toBe('skipped');
    expect(overlap2.outcome).toBe('skipped');

    releaseJob();
    const first = await firstPromise;

    expect(first.executed).toBe(true);
    expect(first.outcome).toBe('success');
    expect(first.result).toBe('synced');
    expect(executionCount).toBe(1);

    const status = await guard.getJobStatus('sync-orders');
    expect(status?.status).toBe('idle');
    expect(status?.totalRuns).toBe(3);
    expect(status?.successCount).toBe(1);
    expect(status?.skippedCount).toBe(2);
    expect(status?.history).toHaveLength(3);
  });

  it('aborts hung jobs cleanly on timeoutMs and releases the lock', async () => {
    const guard = new CronGuard({ workerId: 'worker-timeout' });
    let signalAborted = false;

    const timedOut = await guard.run(
      'slow-report',
      async (ctx) => {
        ctx.signal.addEventListener('abort', () => {
          signalAborted = true;
        });
        await new Promise((resolve) => setTimeout(resolve, 250));
      },
      { timeoutMs: 25 },
    );

    expect(timedOut.outcome).toBe('timeout');
    expect(timedOut.error).toBeInstanceOf(JobTimeoutError);
    expect(signalAborted).toBe(true);

    // Subsequent run must succeed immediately because lock was released on timeout
    const nextRun = await guard.run('slow-report', () => 'ok');
    expect(nextRun.outcome).toBe('success');
    expect(nextRun.result).toBe('ok');
  });

  it('retries transient failures with backoff hooks and succeeds cleanly', async () => {
    const onRetry = vi.fn();
    const guard = new CronGuard({ hooks: { onRetry } });
    let attempts = 0;

    const res = await guard.run(
      'billing-sync',
      async () => {
        attempts += 1;
        if (attempts < 3) {
          throw new Error(`Transient DB failure #${attempts}`);
        }
        return { settled: 14 };
      },
      {
        retry: { maxRetries: 3, delayMs: 5, backoff: 'linear', jitter: false },
      },
    );

    expect(res.outcome).toBe('success');
    expect(res.attempts).toBe(3);
    expect(res.result).toEqual({ settled: 14 });
    expect(onRetry).toHaveBeenCalledTimes(2);

    const metrics = await guard.getJobStatus('billing-sync');
    expect(metrics?.totalRetries).toBe(2);
  });

  it('prevents multiple distributed workers from executing the same cron tick simultaneously', async () => {
    const sharedRedis = createSharedMockRedis();
    const worker1 = new CronGuard({
      workerId: 'pod-east-1',
      lockAdapter: new RedisLockAdapter(sharedRedis),
    });
    const worker2 = new CronGuard({
      workerId: 'pod-west-2',
      lockAdapter: new RedisLockAdapter(sharedRedis),
    });

    let ranBy: string[] = [];
    const p1 = worker1.run('nightly-cleanup', async (ctx) => {
      ranBy.push(ctx.workerId);
      await new Promise((r) => setTimeout(r, 30));
    });

    await new Promise((r) => setTimeout(r, 5));
    const r2 = await worker2.run('nightly-cleanup', async (ctx) => {
      ranBy.push(ctx.workerId);
    });

    const r1 = await p1;
    expect(r1.outcome).toBe('success');
    expect(r2.outcome).toBe('skipped');
    expect(r2.error?.message).toContain('pod-east-1');
    expect(ranBy).toEqual(['pod-east-1']);
  });
});
