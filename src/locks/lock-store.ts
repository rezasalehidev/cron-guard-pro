import type { LockAdapter } from '../core/types';

export const DEFAULT_LOCK_PREFIX = 'cron-guard:lock:';
export const DEFAULT_LOCK_TTL_MS = 60_000;

export function buildLockKey(prefix: string, jobName: string): string {
  return `${prefix}${jobName}`;
}

export function buildCooldownKey(prefix: string, jobName: string): string {
  return `${prefix}cooldown:${jobName}`;
}

export function buildLockToken(workerId: string, runId: string): string {
  return `${workerId}::${runId}`;
}

export function extractWorkerFromToken(token: string | null | undefined): string | undefined {
  if (!token) return undefined;
  const sep = token.indexOf('::');
  return sep > 0 ? token.slice(0, sep) : token;
}

/**
 * Starts a periodic TTL renewal timer while a job executes so valid long jobs do not lose their lock.
 */
export function startLockHeartbeat(params: {
  readonly adapter: LockAdapter;
  readonly key: string;
  readonly token: string;
  readonly ttlMs: number;
  readonly renewIntervalMs?: number;
  readonly onLockLost?: () => void;
}): () => void {
  const interval = Math.max(
    100,
    params.renewIntervalMs ?? Math.floor(params.ttlMs / 3),
  );
  let stopped = false;

  const timer = setInterval(() => {
    if (stopped) return;
    void params.adapter
      .renew(params.key, params.token, params.ttlMs)
      .then((stillOwned) => {
        if (!stillOwned && !stopped) {
          params.onLockLost?.();
        }
      })
      .catch(() => {
        // Ignore transient renewal errors until next tick or TTL expiration.
      });
  }, interval);

  if (typeof timer.unref === 'function') {
    timer.unref();
  }

  return () => {
    stopped = true;
    clearInterval(timer);
  };
}
