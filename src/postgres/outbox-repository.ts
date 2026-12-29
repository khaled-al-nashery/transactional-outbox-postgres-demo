import { Pool } from "pg";

export const DEFAULT_DATABASE_URL =
  process.env.DATABASE_URL ?? "postgres://outbox:outbox@127.0.0.1:5439/outbox_demo";

export interface OrderInput {
  id: string;
  sku: string;
  qty: number;
}

export interface OutboxEvent {
  id: string;
  eventId: string;
  aggregateId: string;
  eventType: string;
  payload: {
    orderId: string;
    sku: string;
    qty: number;
  };
}

export interface RelayResult {
  workerId: string;
  claimedCount: number;
  publishedCount: number;
  simulatedAckCrash: boolean;
  claimedEventIds: string[];
}

export function createPool(connectionString: string = DEFAULT_DATABASE_URL): Pool {
  return new Pool({
    connectionString,
    max: 10,
  });
}

export async function resetDatabase(
  pool: Pool,
  sku: string = "SKU-GPU-1",
  initialStock: number = 150
): Promise<void> {
  await pool.query(
    "TRUNCATE TABLE orders, outbox, processed_events, inventory_holds, inventory RESTART IDENTITY"
  );
  await pool.query(
    "INSERT INTO inventory (sku, available_qty) VALUES ($1, $2)",
    [sku, initialStock]
  );
}

/**
 * ANTI-PATTERN: Dual-write commits to PostgreSQL first, then publishes to the broker outside
 * the transaction. A crash between the two creates an orphaned order with no emitted event.
 */
export async function createOrderNaive(
  pool: Pool,
  brokerPublish: (event: OutboxEvent) => Promise<void>,
  order: OrderInput,
  eventId: string,
  shouldCrashAfterCommit: boolean
): Promise<{ committed: boolean; published: boolean }> {
  await pool.query(
    "INSERT INTO orders (id, sku, qty, status) VALUES ($1, $2, $3, 'PENDING')",
    [order.id, order.sku, order.qty]
  );

  if (shouldCrashAfterCommit) {
    return { committed: true, published: false };
  }

  await brokerPublish({
    id: "0",
    eventId,
    aggregateId: order.id,
    eventType: "OrderCreated",
    payload: {
      orderId: order.id,
      sku: order.sku,
      qty: order.qty,
    },
  });

  return { committed: true, published: true };
}

/**
 * HARDENED: Business state and outbox event share one atomic ACID transaction.
 * Either both rows exist permanently, or neither does.
 */
export async function createOrderWithOutbox(
  pool: Pool,
  order: OrderInput,
  eventId: string
): Promise<void> {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    await client.query(
      "INSERT INTO orders (id, sku, qty, status) VALUES ($1, $2, $3, 'PENDING')",
      [order.id, order.sku, order.qty]
    );
    await client.query(
      `INSERT INTO outbox (event_id, aggregate_id, event_type, payload, published)
       VALUES ($1, $2, 'OrderCreated', $3::jsonb, FALSE)`,
      [
        eventId,
        order.id,
        JSON.stringify({
          orderId: order.id,
          sku: order.sku,
          qty: order.qty,
        }),
      ]
    );
    await client.query("COMMIT");
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
}

/**
 * Claims a disjoint batch of unpublished outbox rows using `FOR UPDATE SKIP LOCKED`,
 * allowing multiple relay workers to poll concurrently without blocking or duplicating locks.
 * Delivery semantics are at-least-once: crashing after broker publish leaves rows unpublished
 * so the next sweep replays them safely.
 */
export async function relayBatchSkipLocked(
  pool: Pool,
  workerId: string,
  brokerPublish: (event: OutboxEvent) => Promise<void>,
  options: {
    batchSize?: number;
    simulateCrashBeforeAck?: boolean;
    holdLockMs?: number;
  } = {}
): Promise<RelayResult> {
  const batchSize = options.batchSize ?? 10;
  const simulateCrashBeforeAck = options.simulateCrashBeforeAck ?? false;
  const holdLockMs = options.holdLockMs ?? 0;

  const client = await pool.connect();
  try {
    await client.query("BEGIN");

    const { rows } = await client.query<{
      id: string;
      event_id: string;
      aggregate_id: string;
      event_type: string;
      payload: { orderId: string; sku: string; qty: number };
    }>(
      `SELECT id::text, event_id, aggregate_id, event_type, payload
       FROM outbox
       WHERE published = FALSE
       ORDER BY id ASC
       LIMIT $1
       FOR UPDATE SKIP LOCKED`,
      [batchSize]
    );

    if (rows.length === 0) {
      await client.query("COMMIT");
      return {
        workerId,
        claimedCount: 0,
        publishedCount: 0,
        simulatedAckCrash: false,
        claimedEventIds: [],
      };
    }

    if (holdLockMs > 0) {
      await new Promise((resolve) => setTimeout(resolve, holdLockMs));
    }

    const events: OutboxEvent[] = rows.map((row) => ({
      id: row.id,
      eventId: row.event_id,
      aggregateId: row.aggregate_id,
      eventType: row.event_type,
      payload: row.payload,
    }));

    for (const event of events) {
      await brokerPublish(event);
    }

    if (simulateCrashBeforeAck) {
      // Simulate worker dying after broker accepted messages, before updating published=TRUE.
      await client.query("ROLLBACK");
      return {
        workerId,
        claimedCount: events.length,
        publishedCount: 0,
        simulatedAckCrash: true,
        claimedEventIds: events.map((event) => event.eventId),
      };
    }

    const ids = events.map((event) => event.id);
    await client.query(
      `UPDATE outbox
       SET published = TRUE, published_at = now()
       WHERE id = ANY($1::bigint[])`,
      [ids]
    );

    await client.query("COMMIT");
    return {
      workerId,
      claimedCount: events.length,
      publishedCount: events.length,
      simulatedAckCrash: false,
      claimedEventIds: events.map((event) => event.eventId),
    };
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
}

/**
 * Deduplicates at-least-once broker deliveries by inserting (event_id, consumer) into
 * `processed_events` inside the same local transaction as the inventory mutation.
 */
export async function consumeOrderCreatedIdempotent(
  pool: Pool,
  consumer: string,
  event: OutboxEvent
): Promise<{ applied: boolean }> {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");

    const inserted = await client.query<{ event_id: string }>(
      `INSERT INTO processed_events (event_id, consumer)
       VALUES ($1, $2)
       ON CONFLICT (event_id, consumer) DO NOTHING
       RETURNING event_id`,
      [event.eventId, consumer]
    );

    if (inserted.rowCount === 0) {
      await client.query("COMMIT");
      return { applied: false };
    }

    const { orderId, sku, qty } = event.payload;
    const commandId = `reserve-${orderId}`;

    await client.query(
      "UPDATE inventory SET available_qty = available_qty - $1 WHERE sku = $2",
      [qty, sku]
    );
    await client.query(
      `INSERT INTO inventory_holds (command_id, order_id, sku, qty, status)
       VALUES ($1, $2, $3, $4, 'RESERVED')`,
      [commandId, orderId, sku, qty]
    );

    await client.query("COMMIT");
    return { applied: true };
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
}

/**
 * State-guarded idempotent compensation: stock is incremented ONLY when the hold
 * transitions from RESERVED -> RELEASED. Retried compensations update 0 rows cleanly.
 */
export async function compensateHoldIdempotent(
  pool: Pool,
  commandId: string
): Promise<{ released: boolean; qtyReleased: number }> {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");

    const updated = await client.query<{ sku: string; qty: number }>(
      `UPDATE inventory_holds
       SET status = 'RELEASED', updated_at = now()
       WHERE command_id = $1
         AND status = 'RESERVED'
       RETURNING sku, qty`,
      [commandId]
    );

    if (updated.rowCount === 0) {
      await client.query("COMMIT");
      return { released: false, qtyReleased: 0 };
    }

    const hold = updated.rows[0];
    await client.query(
      "UPDATE inventory SET available_qty = available_qty + $1 WHERE sku = $2",
      [hold.qty, hold.sku]
    );

    await client.query("COMMIT");
    return { released: true, qtyReleased: hold.qty };
  } catch (error) {
    await client.query("ROLLBACK");
    throw error;
  } finally {
    client.release();
  }
}
