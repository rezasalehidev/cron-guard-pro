import type { BackoffStrategy, RetryOptions } from './types';

const DEFAULT_BASE_DELAY_MS = 500;
const DEFAULT_MAX_DELAY_MS = 30_000;
const JITTER_SPREAD = 0.2;

export function computeRetryDelayMs(options: RetryOptions, failedAttempt: number): number {
  const base = Math.max(0, options.delayMs ?? DEFAULT_BASE_DELAY_MS);
  const maxDelay = Math.max(base, options.maxDelayMs ?? DEFAULT_MAX_DELAY_MS);
  const strategy: BackoffStrategy = options.backoff ?? 'exponential';

  let rawDelay: number;
  switch (strategy) {
    case 'fixed':
      rawDelay = base;
      break;
    case 'linear':
      rawDelay = base * Math.max(1, failedAttempt);
      break;
    case 'exponential':
    default:
      rawDelay = base * 2 ** Math.max(0, failedAttempt - 1);
      break;
  }

  const capped = Math.min(maxDelay, rawDelay);
  if (!options.jitter || capped <= 0) return Math.round(capped);

  const delta = capped * JITTER_SPREAD;
  const randomized = capped + (Math.random() * 2 - 1) * delta;
  return Math.max(0, Math.round(randomized));
}

export function sleepWithAbort(ms: number, signal?: AbortSignal): Promise<void> {
  if (ms <= 0) return Promise.resolve();
  return new Promise<void>((resolve, reject) => {
    if (signal?.aborted) {
      reject(new DOMException('Sleep aborted', 'AbortError'));
      return;
    }

    const onAbort = (): void => {
      clearTimeout(timer);
      reject(new DOMException('Sleep aborted', 'AbortError'));
    };

    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);

    signal?.addEventListener('abort', onAbort, { once: true });
  });
}
