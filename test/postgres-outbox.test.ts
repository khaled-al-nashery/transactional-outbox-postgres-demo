import assert from "node:assert/strict";
import test from "node:test";
import {
  compensateHoldIdempotent,
  consumeOrderCreatedIdempotent,
  createOrderWithOutbox,
  createPool,
  DEFAULT_DATABASE_URL,
  relayBatchSkipLocked,
  resetDatabase,
  type OutboxEvent,
} from "../src/postgres/outbox-repository.ts";

test("atomic rollback leaves neither order nor outbox row on duplicate event_id", async () => {
  const pool = createPool(DEFAULT_DATABASE_URL);
  try {
    await resetDatabase(pool, "SKU-GPU-1", 10);
    await createOrderWithOutbox(pool, { id: "ord-1", sku: "SKU-GPU-1", qty: 1 }, "evt-dup");

    await assert.rejects(() =>
      createOrderWithOutbox(pool, { id: "ord-2", sku: "SKU-GPU-1", qty: 1 }, "evt-dup")
    );

    const orders = await pool.query<{ count: string }>("SELECT count(*)::text AS count FROM orders");
    const outbox = await pool.query<{ count: string }>("SELECT count(*)::text AS count FROM outbox");
    assert.equal(orders.rows[0].count, "1");
    assert.equal(outbox.rows[0].count, "1");
  } finally {
    await pool.end();
  }
});

test("concurrent SKIP LOCKED workers claim disjoint batches without blocking", async () => {
  const pool = createPool(DEFAULT_DATABASE_URL);
  try {
    await resetDatabase(pool, "SKU-GPU-1", 50);
    for (let i = 1; i <= 20; i++) {
      await createOrderWithOutbox(
        pool,
        { id: `ord-c-${i}`, sku: "SKU-GPU-1", qty: 1 },
        `evt-c-${i}`
      );
    }

    const published: OutboxEvent[] = [];
    const [r1, r2] = await Promise.all([
      relayBatchSkipLocked(pool, "worker-1", async (e) => {
        published.push(e);
      }, { batchSize: 10, holdLockMs: 60 }),
      relayBatchSkipLocked(pool, "worker-2", async (e) => {
        published.push(e);
      }, { batchSize: 10, holdLockMs: 60 }),
    ]);

    assert.equal(r1.claimedCount, 10);
    assert.equal(r2.claimedCount, 10);
    const set1 = new Set(r1.claimedEventIds);
    const overlap = r2.claimedEventIds.filter((id) => set1.has(id));
    assert.equal(overlap.length, 0);
    assert.equal(published.length, 20);
  } finally {
    await pool.end();
  }
});

test("at-least-once replay and 3x compensation retries preserve exact inventory", async () => {
  const pool = createPool(DEFAULT_DATABASE_URL);
  try {
    await resetDatabase(pool, "SKU-GPU-1", 10);
    await createOrderWithOutbox(pool, { id: "ord-idem", sku: "SKU-GPU-1", qty: 2 }, "evt-idem");

    const delivered: OutboxEvent[] = [];
    const crashed = await relayBatchSkipLocked(
      pool,
      "worker-crash",
      async (e) => {
        delivered.push(e);
      },
      { batchSize: 10, simulateCrashBeforeAck: true }
    );
    assert.equal(crashed.simulatedAckCrash, true);

    const retried = await relayBatchSkipLocked(pool, "worker-retry", async (e) => {
      delivered.push(e);
    });
    assert.equal(retried.publishedCount, 1);
    assert.equal(delivered.length, 2);

    const c1 = await consumeOrderCreatedIdempotent(pool, "inventory", delivered[0]);
    const c2 = await consumeOrderCreatedIdempotent(pool, "inventory", delivered[1]);
    assert.equal(c1.applied, true);
    assert.equal(c2.applied, false);

    const afterConsume = await pool.query<{ available_qty: number }>(
      "SELECT available_qty FROM inventory WHERE sku = 'SKU-GPU-1'"
    );
    assert.equal(afterConsume.rows[0].available_qty, 8);

    const comp1 = await compensateHoldIdempotent(pool, "reserve-ord-idem");
    const comp2 = await compensateHoldIdempotent(pool, "reserve-ord-idem");
    const comp3 = await compensateHoldIdempotent(pool, "reserve-ord-idem");
    assert.equal(comp1.released, true);
    assert.equal(comp2.released, false);
    assert.equal(comp3.released, false);

    const afterComp = await pool.query<{ available_qty: number }>(
      "SELECT available_qty FROM inventory WHERE sku = 'SKU-GPU-1'"
    );
    assert.equal(afterComp.rows[0].available_qty, 10);
  } finally {
    await pool.end();
  }
});
