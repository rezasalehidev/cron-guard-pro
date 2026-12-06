<div align="center">

# cron-guard-pro

**Zero-dependency Cron Job Overlap Prevention & Distributed Lock Guard**

Prevent Concurrent Cron Runs · Atomic Redis Distributed Locks · Automatic Heartbeat Renewal · `AbortSignal` Timeouts · Exponential Retry Backoff · Execution History · Multi-Worker Safe

[![npm version](https://img.shields.io/badge/npm-cron--guard--pro-4f46e5?style=flat-square)](https://www.npmjs.com/package/cron-guard-pro)
[![Zero Dependencies](https://img.shields.io/badge/dependencies-0-10b981?style=flat-square)](#-features)
[![Node.js](https://img.shields.io/badge/Node.js-18.18%2B-0f172a?style=flat-square)](https://nodejs.org)
[![License: MIT](https://img.shields.io/badge/License-MIT-slate?style=flat-square)](./LICENSE)

</div>

---

## Visual Preview

![Multi-Worker Redis Distributed Lock Architecture](./docs/screenshots/cron-guard-architecture.jpg)

![Drop-In node-cron + Redis Usage & Live Status Output](./docs/screenshots/cron-guard-code-and-status.jpg)

---

## Why `cron-guard-pro`?

If a cron job runs every minute (`* * * * *`), and one execution takes **75 seconds**—or your app runs across **3 Kubernetes pods**—concurrent ticks collide, duplicate invoices/emails fire, or databases deadlock.

`cron-guard-pro` guarantees **at-most-one active execution** across processes or distributed workers:

- **Overlap Prevention** — Skips overlapping ticks immediately (`overlapStrategy: 'skip'`) or coalesces them cleanly (`'queue-latest'`).
- **Redis Distributed Lock** — Uses atomic Lua `SET ... PX ... NX`, owner-verified `DEL`, and periodic `PEXPIRE` heartbeat renewal so long-running jobs never lose their lock prematurely. Works with **ioredis**, **node-redis (v4/v5)**, or custom Redis adapters.
- **Job Timeouts (`AbortSignal`)** — Aborts slow jobs automatically after `timeoutMs`, emits `JobTimeoutError`, and releases the lock immediately.
- **Retry & Backoff** — Retries transient failures with `'fixed'`, `'linear'`, or `'exponential'` backoff, optional jitter, and `retryIf` predicates.
- **Execution Telemetry** — Tracks live `running` / `idle` status, `successCount`, `errorCount`, `timeoutCount`, `skippedCount`, `totalRetries`, `durationMs`, and bounded run history per job.
- **Scheduler Agnostic** — Drop-in `guard.wrap()` works with `node-cron`, `cron`, `croner`, `@nestjs/schedule`, BullMQ, or built-in `guard.scheduleInterval()`.

---

## Installation

```bash
npm install cron-guard-pro
```

---

## Quick Start (Single Instance)

```typescript
import cron from 'node-cron';
import { createCronGuard } from 'cron-guard-pro';

const guard = createCronGuard({
  timeoutMs: 45_000,
  retry: { maxRetries: 2, delayMs: 1000, backoff: 'exponential' },
});

// Even if this runs > 60s, the next minute's tick is skipped safely!
cron.schedule('* * * * *', guard.wrap('sync-inventory', async ({ signal }) => {
  await syncFromErp({ signal });
}));
```

---

## Distributed Multi-Worker Lock (Redis + `ioredis` / `node-redis`)

Share a `RedisLockAdapter` across PM2 cluster workers or multiple servers/pods:

```typescript
import Redis from 'ioredis';
import cron from 'node-cron';
import { CronGuard, RedisLockAdapter } from 'cron-guard-pro';

const guard = new CronGuard({
  workerId: process.env.POD_NAME,
  lockAdapter: new RedisLockAdapter(new Redis(process.env.REDIS_URL!)),
  lockTtlMs: 30_000,      // Lease TTL
  renewIntervalMs: 8_000, // Heartbeat renews lease automatically while job runs
  timeoutMs: 120_000,     // Hard timeout via AbortSignal
  hooks: {
    onSkip: ({ jobName, holder }) => console.log(`[SKIP] ${jobName} held by ${holder}`),
    onTimeout: (record) => console.error(`[TIMEOUT] ${record.jobName} (${record.durationMs}ms)`),
  },
});

cron.schedule('* * * * *', guard.wrap('nightly-billing', async ({ workerId, signal }) => {
  console.log(`Executing billing on ${workerId}`);
  await runBillingBatch({ signal });
}));
```

---

## Querying Execution Status & History

Expose live cron health to `/health` or admin dashboards:

```typescript
const syncStats = await guard.getJobStatus('nightly-billing');
// {
//   jobName: 'nightly-billing',
//   status: 'idle',
//   totalRuns: 14,
//   successCount: 12,
//   skippedCount: 2,
//   timeoutCount: 0,
//   totalRetries: 1,
//   lastDurationMs: 1840,
//   history: [...]
// }
```

---

## Documentation Guides

- [**Getting Started & Overlap Strategies**](./docs/getting-started.md) — `skip` vs `queue-latest`, `guard.run()`, `guard.wrap()`, `scheduleInterval()`
- [**Redis Distributed Lock Guide**](./docs/redis-distributed-lock.md) — `ioredis`, `node-redis` v4/v5, Lua atomicity, lease heartbeat renewal
- [**Timeouts, Retries & Status Tracking**](./docs/timeout-retry-and-status.md) — `AbortSignal`, `JobTimeoutError`, backoff strategies, lifecycle hooks, `MemoryStatusStore`
- [**Multi-Worker & Scheduler Integrations**](./docs/multi-worker-and-schedulers.md) — PM2 clusters, Kubernetes pods, `node-cron`, NestJS `@Cron`

---

## Development

```bash
pnpm install
pnpm run typecheck
pnpm test
pnpm run build
```

## License

MIT © [Reza Salehi](./LICENSE)
