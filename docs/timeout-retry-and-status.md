# Timeouts, Retries & Execution Status

## 1. Enforcing Hard Job Timeouts (`timeoutMs` + `AbortSignal`)

Pass `timeoutMs` globally or per job. `cron-guard-pro` passes a fresh `AbortSignal` into `ctx.signal`, races against a timer, aborts hung requests, logs `outcome: 'timeout'`, and releases the lock:

```typescript
const result = await guard.run(
  'fetch-exchange-rates',
  async ({ signal }) => {
    const res = await fetch('https://rates.example.com/latest', { signal });
    return res.json();
  },
  { timeoutMs: 8_000 },
);
```

## 2. Retry Backoff & `retryIf` Predicates

```typescript
await guard.run('webhook-dispatcher', dispatchBatch, {
  retry: {
    maxRetries: 3,
    delayMs: 500,
    maxDelayMs: 10_000,
    backoff: 'exponential', // 'fixed' | 'linear' | 'exponential'
    jitter: true,
    retryIf: (err) => !(err instanceof TypeError),
  },
});
```

## 3. Lifecycle Hooks & Telemetry

```typescript
const guard = new CronGuard({
  maxHistoryPerJob: 100,
  hooks: {
    onStart: ({ jobName, workerId }) => metrics.inc('cron.start', { jobName, workerId }),
    onSkip: ({ jobName, holder }) => logger.warn({ jobName, holder }, 'Overlap prevented'),
    onRetry: ({ jobName, attempt, delayMs }) => logger.warn({ jobName, attempt, delayMs }, 'Retrying'),
    onSuccess: (rec) => metrics.timing('cron.duration', rec.durationMs, { jobName: rec.jobName }),
    onTimeout: (rec) => pagerduty.alert(`Cron timeout: ${rec.jobName}`),
    onError: (rec, err) => sentry.captureException(err, { extra: rec }),
  },
});
```
