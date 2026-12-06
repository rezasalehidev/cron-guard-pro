import { extractWorkerFromToken } from './lock-store';
import type { LockAcquireResult, LockAdapter } from '../core/types';

const RENEW_LUA = `
if redis.call("get", KEYS[1]) == ARGV[1] then
  return redis.call("pexpire", KEYS[1], ARGV[2])
else
  return 0
end`;

const RELEASE_LUA = `
if redis.call("get", KEYS[1]) == ARGV[1] then
  return redis.call("del", KEYS[1])
else
  return 0
end`;

export interface RedisLikeClient {
  get(key: string): Promise<string | null>;
  set(...args: unknown[]): Promise<unknown>;
  eval(...args: unknown[]): Promise<unknown>;
  sendCommand?: (args: ReadonlyArray<string>) => Promise<unknown>;
}

export type RedisClientDialect = 'auto' | 'ioredis' | 'node-redis';

function isNodeRedisClient(client: RedisLikeClient, dialect: RedisClientDialect): boolean {
  if (dialect === 'node-redis') return true;
  if (dialect === 'ioredis') return false;
  return typeof client.sendCommand === 'function';
}

/**
 * Atomic Lua-backed distributed Redis lock compatible with ioredis, node-redis (v4/v5),
 * or any minimal Redis client interface for multi-worker cron coordination.
 */
export class RedisLockAdapter implements LockAdapter {
  private readonly useNodeRedis: boolean;

  constructor(
    private readonly client: RedisLikeClient,
    dialect: RedisClientDialect = 'auto',
  ) {
    this.useNodeRedis = isNodeRedisClient(client, dialect);
  }

  async acquire(key: string, token: string, ttlMs: number): Promise<LockAcquireResult> {
    const safeTtl = Math.max(1, Math.floor(ttlMs));
    const result = this.useNodeRedis
      ? await this.client.set(key, token, { PX: safeTtl, NX: true })
      : await this.client.set(key, token, 'PX', safeTtl, 'NX');

    if (result === 'OK') {
      return { acquired: true, token };
    }

    const holderToken = await this.getHolder(key);
    return {
      acquired: false,
      token,
      currentHolder: extractWorkerFromToken(holderToken),
    };
  }

  async renew(key: string, token: string, ttlMs: number): Promise<boolean> {
    const safeTtl = String(Math.max(1, Math.floor(ttlMs)));
    const result = this.useNodeRedis
      ? await this.client.eval(RENEW_LUA, { keys: [key], arguments: [token, safeTtl] })
      : await this.client.eval(RENEW_LUA, 1, key, token, safeTtl);

    return Number(result) === 1;
  }

  async release(key: string, token: string): Promise<boolean> {
    const result = this.useNodeRedis
      ? await this.client.eval(RELEASE_LUA, { keys: [key], arguments: [token] })
      : await this.client.eval(RELEASE_LUA, 1, key, token);

    return Number(result) === 1;
  }

  async getHolder(key: string): Promise<string | null> {
    try {
      return await this.client.get(key);
    } catch {
      return null;
    }
  }
}
