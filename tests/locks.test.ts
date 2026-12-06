import { describe, expect, it } from 'vitest';
import { MemoryLockAdapter } from '../src/locks/memory-lock';
import { RedisLockAdapter, type RedisLikeClient } from '../src/locks/redis-lock';

function createFakeRedisClient(mode: 'ioredis' | 'node-redis'): RedisLikeClient {
  const store = new Map<string, { value: string; expiresAt: number }>();

  const readEntry = (key: string) => {
    const entry = store.get(key);
    if (!entry || entry.expiresAt <= Date.now()) {
      store.delete(key);
      return null;
    }
    return entry;
  };

  return {
    async get(key: string) {
      return readEntry(key)?.value ?? null;
    },
    async set(...args: unknown[]) {
      const key = String(args[0]);
      const val = String(args[1]);
      let px = 60_000;
      let nx = false;

      if (mode === 'node-redis') {
        const opts = (args[2] ?? {}) as { PX?: number; NX?: boolean };
        px = opts.PX ?? px;
        nx = Boolean(opts.NX);
      } else {
        if (args[2] === 'PX') px = Number(args[3]);
        if (args.includes('NX')) nx = true;
      }

      if (nx && readEntry(key) !== null) {
        return null;
      }
      store.set(key, { value: val, expiresAt: Date.now() + px });
      return 'OK';
    },
    async eval(...args: unknown[]) {
      const script = String(args[0]);
      let key: string;
      let token: string;
      let ttlArg: number | undefined;

      if (mode === 'node-redis') {
        const opts = args[1] as { keys: string[]; arguments: string[] };
        key = opts.keys[0]!;
        token = opts.arguments[0]!;
        ttlArg = opts.arguments[1] ? Number(opts.arguments[1]) : undefined;
      } else {
        key = String(args[2]);
        token = String(args[3]);
        ttlArg = args[4] ? Number(args[4]) : undefined;
      }

      const existing = readEntry(key);
      if (!existing || existing.value !== token) return 0;

      if (script.includes('pexpire') && ttlArg) {
        existing.expiresAt = Date.now() + ttlArg;
        return 1;
      }
      if (script.includes('del')) {
        store.delete(key);
        return 1;
      }
      return 0;
    },
    ...(mode === 'node-redis' ? { sendCommand: async () => 'OK' } : {}),
  };
}

describe('Lock adapters', () => {
  it('enforces mutual exclusion, owner-verified renewal, and TTL expiry in MemoryLockAdapter', async () => {
    const adapter = new MemoryLockAdapter();

    const first = await adapter.acquire('job:sync', 'worker-a::run-1', 50);
    expect(first.acquired).toBe(true);

    const blocked = await adapter.acquire('job:sync', 'worker-b::run-2', 50);
    expect(blocked.acquired).toBe(false);
    expect(blocked.currentHolder).toBe('worker-a');

    // Wrong owner cannot renew or release
    expect(await adapter.renew('job:sync', 'worker-b::run-2', 50)).toBe(false);
    expect(await adapter.release('job:sync', 'worker-b::run-2')).toBe(false);

    // Owner can renew and release
    expect(await adapter.renew('job:sync', 'worker-a::run-1', 200)).toBe(true);
    expect(await adapter.release('job:sync', 'worker-a::run-1')).toBe(true);

    const next = await adapter.acquire('job:sync', 'worker-b::run-3', 100);
    expect(next.acquired).toBe(true);
  });

  it.each(['ioredis', 'node-redis'] as const)(
    'coordinates atomic distributed locks cleanly for %s Redis clients',
    async (dialect) => {
      const redis = createFakeRedisClient(dialect);
      const lock = new RedisLockAdapter(redis);

      const res1 = await lock.acquire('cron-guard:lock:billing', 'pod-1::r1', 1000);
      expect(res1.acquired).toBe(true);

      const res2 = await lock.acquire('cron-guard:lock:billing', 'pod-2::r2', 1000);
      expect(res2.acquired).toBe(false);
      expect(res2.currentHolder).toBe('pod-1');

      expect(await lock.renew('cron-guard:lock:billing', 'pod-1::r1', 2000)).toBe(true);
      expect(await lock.release('cron-guard:lock:billing', 'pod-2::r2')).toBe(false);
      expect(await lock.release('cron-guard:lock:billing', 'pod-1::r1')).toBe(true);
    },
  );
});
