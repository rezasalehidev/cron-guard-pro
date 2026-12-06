# Multi-Worker Clusters & Frameworks

## 1. PM2 / Node Cluster / Kubernetes Pods

Set `workerId` (defaults automatically to `<hostname>-<pid>-<uuid>`) and wire `RedisLockAdapter`:

```typescript
const guard = new CronGuard({
  workerId: process.env.HOSTNAME ?? `worker-${process.pid}`,
  lockAdapter: new RedisLockAdapter(redis),
});
```

## 2. NestJS (`@nestjs/schedule`) Pattern

```typescript
@Injectable()
export class BillingCronService {
  constructor(private readonly cronGuard: CronGuard) {}

  @Cron('0 * * * *')
  async handleHourlyBilling(): Promise<void> {
    await this.cronGuard.run('hourly-billing', async ({ signal }) => {
      await this.billingService.processPending({ signal });
    });
  }
}
```

## 3. Custom Shared Status Store (`StatusStore`)

Need cluster-wide shared execution metrics in Redis or PostgreSQL? Implement the tiny `StatusStore` interface (`markRunning`, `recordRun`, `getJobMetrics`, `getAllMetrics`) and pass it to `new CronGuard({ statusStore })`.
