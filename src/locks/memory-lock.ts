import { extractWorkerFromToken } from './lock-store';
import type { LockAcquireResult, LockAdapter } from '../core/types';

interface MemoryLockEntry {
  readonly token: string;
  expiresAt: number;
}

/**
 * Single-process in-memory mutex with TTL expiration and owner-verified release/renewal.
 */
export class MemoryLockAdapter implements LockAdapter {
  private readonly locks = new Map<string, MemoryLockEntry>();

  async acquire(key: string, token: string, ttlMs: number): Promise<LockAcquireResult> {
    const now = Date.now();
    const existing = this.locks.get(key);
    if (existing && existing.expiresAt > now) {
      return {
        acquired: false,
        token,
        currentHolder: extractWorkerFromToken(existing.token),
      };
    }

    this.locks.set(key, {
      token,
      expiresAt: now + Math.max(1, ttlMs),
    });
    return { acquired: true, token };
  }

  async renew(key: string, token: string, ttlMs: number): Promise<boolean> {
    const now = Date.now();
    const existing = this.locks.get(key);
    if (!existing || existing.expiresAt <= now || existing.token !== token) {
      return false;
    }
    existing.expiresAt = now + Math.max(1, ttlMs);
    return true;
  }

  async release(key: string, token: string): Promise<boolean> {
    const existing = this.locks.get(key);
    if (!existing || existing.token !== token) {
      return false;
    }
    this.locks.delete(key);
    return true;
  }

  async getHolder(key: string): Promise<string | null> {
    const now = Date.now();
    const existing = this.locks.get(key);
    if (!existing || existing.expiresAt <= now) return null;
    return existing.token;
  }
}
