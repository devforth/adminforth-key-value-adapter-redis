import type { KeyValueAdapter } from "adminforth";
import { createClient } from 'redis';
import { afLogger } from "adminforth";
import { AdapterOptions } from "./types.js";

// Reserved namespace for the adapter's own bookkeeping keys (lex indexes and
// backfill markers). These must never collide with user data and are excluded
// from any backfill scan.
const RESERVED_PREFIX = '__afkv:';
const INDEX_CHECK_SIZE = 10;

export default class RedisKeyValueAdapter implements KeyValueAdapter {
  private redis: ReturnType<typeof createClient>;
  private connecting?: Promise<unknown>;
  options: AdapterOptions;

  constructor(options: AdapterOptions) {
    // redis v6 defaults to RESP3, whose HELLO handshake fails on Redis < 6; RESP2 keeps those servers working.
    // rejectInFlight: the client's 5 s limit also covers commands that were sent but got no answer.
    this.redis = createClient({ url: options.redisUrl, RESP: 2, commandOptions: { rejectInFlight: true } });

    this.redis.on('error', (err) => afLogger.error(`Redis error: ${err}`));

    this.options = options;
  }

  // Connects on first use, so importing the config (e.g. in `adminforth bundle`) doesn't open a Redis connection.
  // connect() is not awaited: it retries until Redis is up, while a waiting command fails after the client's 5 s limit.
  private async client() {
    this.connecting ??= this.redis.connect().catch(() => {
      this.connecting = undefined; // the error is logged by the handler above, the next call connects again
    });
    return this.redis;
  }

  validate() {

  }

  protected getActualKey(key: string, collection?: string): string {
    if (collection) {
      return `${collection}:${key}`;
    }
    return key;
  }

  private indexKey(collection?: string): string {
    return collection ? `${RESERVED_PREFIX}idx:${collection}` : `${RESERVED_PREFIX}idx`;
  }

  private lexPrefixRange(prefix: string): { min: string; max: string } {
    if (prefix === '') {
      return { min: '-', max: '+' };
    }
    const lastCode = prefix.charCodeAt(prefix.length - 1);
    const upper = `${prefix.slice(0, -1)}${String.fromCharCode(lastCode + 1)}`;
    // `[` = inclusive, `(` = exclusive.
    return { min: `[${prefix}`, max: `(${upper}` };
  }

  async set(key, value, expiresInSeconds?, collection?: string) {
    const actualKey = this.getActualKey(key, collection);
    const indexKey = this.indexKey(collection);

    const multi = (await this.client()).multi();
    if (expiresInSeconds) {
      multi.set(actualKey, value, { expiration: { type: 'EX', value: Math.ceil(expiresInSeconds) } });
    } else {
      multi.set(actualKey, value);
    }
    // Keep the lex index in sync with the write.
    multi.zAdd(indexKey, { score: 0, value: key });
    await multi.exec();
    this.pruneIndex(collection).catch((err) => afLogger.error(`Failed to prune expired keys from the index: ${err}`));
  }

  /**
   * A TTL removes the value but not its name in the index, and a collection may never be listed. So every write checks
   * a few names at a random place of the index, which keeps expired ones at about 1/INDEX_CHECK_SIZE of it.
   */
  private async pruneIndex(collection?: string) {
    const client = await this.client();
    const indexKey = this.indexKey(collection);
    const start = Math.floor(Math.random() * Number(await client.zCard(indexKey)));
    const members = await client.zRange(indexKey, start, start + INDEX_CHECK_SIZE - 1);
    const alive = await Promise.all(members.map((member) => client.exists(this.getActualKey(String(member), collection))));
    const expired = members.filter((_, index) => !alive[index]).map(String);
    await this.removeFromIndex(indexKey, expired, collection);
  }

  private async removeFromIndex(indexKey: string, members: string[], collection?: string) {
    if (!members.length) {
      return;
    }
    const client = await this.client();
    await client.zRem(indexKey, members);
    // a key can be written again after it was found expired, its name goes back
    const alive = await Promise.all(members.map((member) => client.exists(this.getActualKey(member, collection))));
    const back = members.filter((_, index) => alive[index]);
    if (back.length) {
      await client.zAdd(indexKey, back.map((value) => ({ score: 0, value })));
    }
  }

  async get(key, collection?: string) {
    const actualKey = this.getActualKey(key, collection);
    const redisValue = await (await this.client()).get(actualKey);
    if (redisValue !== null) {
      const valueStr = typeof redisValue === 'string' ? redisValue : redisValue.toString();
      return valueStr;
    }

    return null;
  }

  async delete(key, collection?: string) {
    const actualKey = this.getActualKey(key, collection);
    const indexKey = this.indexKey(collection);

    await (await this.client()).multi()
      .del(actualKey)
      .zRem(indexKey, key)
      .exec();
  }

  async listByPrefix(prefix: string, limit?: number, collection?: string): Promise<Record<string, string>[]> {
    if (typeof limit === 'number' && limit <= 0) {
      return [];
    }
    const indexKey = this.indexKey(collection);
    const range = this.lexPrefixRange(prefix);
    const page = typeof limit === 'number' ? { LIMIT: { offset: 0, count: limit } } : undefined;
    const result: Record<string, string>[] = [];

    // A key expired by TTL leaves its member in the index, so a page of `limit` members may hold
    // fewer live keys. Pages are read until `limit` live keys are found or the index runs out.
    let members: string[];
    do {
      // ZRANGEBYLEX returns members already sorted ASC, so ordering is
      // deterministic (e.g. ISO date keys come out in date order).
      const rawMembers = await (await this.client()).zRangeByLex(indexKey, range.min, range.max, page);
      members = rawMembers.map((member) => typeof member === 'string' ? member : member.toString());
      if (!members.length) {
        break;
      }

      const values = await (await this.client()).mGet(members.map((member) => this.getActualKey(member, collection)));

      const staleMembers: string[] = [];
      members.forEach((member, index) => {
        const value = values[index];
        if (value === null) {
          staleMembers.push(member);
        } else {
          result.push({ [member]: typeof value === 'string' ? value : value.toString() });
        }
      });

      if (staleMembers.length) {
        // Best-effort lazy cleanup; failures here must not affect the response.
        this.removeFromIndex(indexKey, staleMembers, collection).catch((err) => afLogger.error(`Failed to prune stale index members: ${err}`));
      }

      // the next page starts after the last member read, so it doesn't wait for the cleanup above
      range.min = `(${members[members.length - 1]}`;
    } while (members.length === limit && result.length < limit);

    return result.slice(0, limit);
  }

}
