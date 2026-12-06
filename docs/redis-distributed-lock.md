# Distributed Lock with Redis

![Multi-Worker Redis Distributed Lock Architecture](./screenshots/cron-guard-architecture.jpg)

`RedisLockAdapter` guarantees only **one** worker across servers or containers executes each scheduled job at a time.

## How Atomicity & Lease Renewal Work

1. **Acquire (`SET key token PX ttl NX`)**: Atomic Redis command ensures two workers racing at `:00` cannot both enter the critical section.
2. **Heartbeat Renewal (`LUA PEXPIRE`)**: Every `renewIntervalMs` (default `lockTtlMs / 3`), the active worker extends the lease only if `GET key == token`.
3. **Owner-Verified Release (`LUA DEL`)**: On completion, timeout, or error, Lua checks ownership before deleting so an expired Worker A never deletes Worker B's fresh lock.

## Using with `ioredis`

```typescript
import Redis from 'ioredis';
import { CronGuard, RedisLockAdapter } from 'cron-guard-pro';

const redis = new Redis(process.env.REDIS_URL!);
const guard = new CronGuard({
  lockAdapter: new RedisLockAdapter(redis),
  keyPrefix: 'myapp:cron:',
});
```

## Using with `node-redis` (v4 / v5)

`RedisLockAdapter` detects `node-redis` automatically (via `sendCommand`) or you can pass `'node-redis'` explicitly:

```typescript
import { createClient } from 'redis';
import { CronGuard, RedisLockAdapter } from 'cron-guard-pro';

const client = createClient({ url: process.env.REDIS_URL });
await client.connect();

const guard = new CronGuard({
  lockAdapter: new RedisLockAdapter(client, 'node-redis'),
});
```
