import { test } from "node:test";
import assert from "node:assert/strict";
import { afLogger } from "adminforth";
import Adapter from "../dist/index.js";

// the commands of Redis which the adapter uses; `expireAll` does what a TTL does: removes values, not the index
function fakeRedis() {
  const values = new Map();
  const index = new Set();
  const sorted = () => [...index].sort();
  const client = {
    index,
    expireAll: () => values.clear(),
    set: async (key, value) => { values.set(key, value); },
    zAdd: async (_index, { value }) => { index.add(value); },
    zCard: async () => index.size,
    zRange: async (_index, start, stop) => sorted().slice(start, stop + 1),
    zRangeByLex: async () => sorted(),
    zRem: async (_index, members) => { members.forEach((member) => index.delete(member)); },
    exists: async (key) => Number(values.has(key)),
    mGet: async (keys) => keys.map((key) => values.get(key) ?? null),
    multi: () => {
      const replies = [];
      const queue = {
        set: (...args) => { replies.push(client.set(...args)); return queue; },
        zAdd: (...args) => { replies.push(client.zAdd(...args)); return queue; },
        exec: () => Promise.all(replies),
      };
      return queue;
    },
  };
  return client;
}

function createAdapter(redis = fakeRedis()) {
  const adapter = new Adapter({ redisUrl: "redis://localhost" });
  adapter.client = async () => redis;
  return { adapter, redis };
}

const cleanupDone = () => new Promise(setImmediate);

async function write(adapter, prefix, count) {
  for (let i = 0; i < count; i++) {
    await adapter.set(`${prefix}-${i}`, "1", 60, "tokens");
    await cleanupDone();
  }
}

test("writes remove names of expired keys from the index", async () => {
  const { adapter, redis } = createAdapter();
  await write(adapter, "old", 200);
  redis.expireAll();

  await write(adapter, "new", 300);

  // names are checked at random, so a few old ones may be left
  const old = [...redis.index].filter((name) => name.startsWith("old"));
  assert.ok(old.length < 20, `${old.length} of 200 expired names are left`);
});

test("live keys stay in the list", async () => {
  const { adapter } = createAdapter();

  await write(adapter, "live", 100);

  assert.equal((await adapter.listByPrefix("", undefined, "tokens")).length, 100);
});

test("a failed cleanup does not fail the write", async (t) => {
  const redis = fakeRedis();
  redis.zCard = async () => { throw new Error("connection lost"); };
  const { adapter } = createAdapter(redis);
  const logged = t.mock.method(afLogger, "error", () => {});

  await adapter.set("key", "1", 60, "tokens");
  await cleanupDone();

  assert.ok(redis.index.has("key"));
  assert.equal(logged.mock.callCount(), 1);
});
