# Getting Started & Overlap Strategies

## 1. Install

```bash
npm install cron-guard-pro
```

## 2. Three Ways to Guard Any Scheduled Task

### `guard.run(jobName, handler, options?)`
Execute immediately with full lock protection and inspect the `RunResult`:

```typescript
import { createCronGuard } from 'cron-guard-pro';

const guard = createCronGuard();
const res = await guard.run('reindex-search', async ({ signal, runId }) => {
  return await reindexCatalog({ signal, runId });
});

console.log(res.executed, res.outcome, res.durationMs);
```

### `guard.wrap(jobName, handler, options?)`
Returns a callback ready for `node-cron`, `cron`, `croner`, or `setInterval`:

```typescript
import cron from 'node-cron';

cron.schedule('*/5 * * * *', guard.wrap('cleanup-sessions', async () => {
  await purgeExpiredSessions();
}));
```

### `guard.scheduleInterval(jobName, intervalMs, handler, options?)`
Built-in zero-dep interval scheduler with `stop()` and `triggerNow()`:

```typescript
const handle = guard.scheduleInterval('heartbeat-metrics', 30_000, async () => {
  await flushMetrics();
});
```

## 3. Overlap Strategies (`skip` vs `queue-latest`)

- **`'skip'` (Default):** Any tick that fires while the job already holds the lock is immediately skipped without queuing or stacking memory.
- **`'queue-latest'`:** Coalesces overlapping ticks into a **single** follow-up run triggered right after the active run finishes (if 10 ticks occur during a long job, only 1 follow-up executes).
