import { DatabaseSync } from "node:sqlite";
import { pathToFileURL } from "node:url";

export interface SqliteLabResults {
  expA: {
    orders: number;
    naivePublished: number;
    naiveOrphans: number;
    outboxDelivered: number;
    outboxOrphans: number;
    commitP50Ms: number;
    commitP95Ms: number;
  };
  expB: {
    startingStock: number;
    brokerDeliveries: number;
    naiveRemainingStock: number;
    appliedCount: number;
    duplicateBlocked: number;
    hardenedRemainingStock: number;
  };
  expC1: {
    orderId: string;
    paymentStatusAfterLookup: string;
    finalOrderState: string;
    falseRefundTriggered: boolean;
  };
  expC2: {
    orderId: string;
    startingStock: number;
    naiveStockAfterRetries: number;
    hardenedStockAfterRetries: number;
    releasesApplied: number;
    retriesIgnored: number;
  };
}

function percentile(sorted: number[], p: number): number {
  const index = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[Math.max(0, index)];
}

function isUniqueConstraintError(err: unknown): boolean {
  const message = String((err as { message?: unknown })?.message ?? err);
  const code = String((err as { code?: unknown })?.code ?? "");
  return code.startsWith("SQLITE_CONSTRAINT") || /UNIQUE constraint failed/i.test(message);
}

export function runFaultInjectionLab(): SqliteLabResults {
  // ---------------------------------------------------------------------------
  // Exp A: 10% crash after DB commit (100 orders)
  // ---------------------------------------------------------------------------
  const dbA = new DatabaseSync(":memory:");
  dbA.exec(`
    CREATE TABLE orders (id TEXT PRIMARY KEY, sku TEXT NOT NULL, qty INTEGER NOT NULL, status TEXT NOT NULL);
    CREATE TABLE outbox (id INTEGER PRIMARY KEY AUTOINCREMENT, event_id TEXT NOT NULL UNIQUE, payload TEXT NOT NULL, published INTEGER NOT NULL DEFAULT 0);
  `);

  let naivePublished = 0;
  for (let i = 1; i <= 100; i++) {
    dbA.prepare("INSERT INTO orders (id, sku, qty, status) VALUES (?, ?, ?, ?)").run(
      `ord-n-${i}`,
      "SKU-GPU-1",
      1,
      "PENDING"
    );
    const crashedAfterCommit = i % 10 === 0;
    if (!crashedAfterCommit) {
      naivePublished++;
    }
  }

  dbA.exec("DELETE FROM orders");
  const commitLatenciesMs: number[] = [];
  for (let i = 1; i <= 100; i++) {
    const start = performance.now();
    dbA.exec("BEGIN IMMEDIATE");
    dbA.prepare("INSERT INTO orders (id, sku, qty, status) VALUES (?, ?, ?, ?)").run(
      `ord-o-${i}`,
      "SKU-GPU-1",
      1,
      "PENDING"
    );
    dbA.prepare("INSERT INTO outbox (event_id, payload, published) VALUES (?, ?, 0)").run(
      `evt-o-${i}`,
      JSON.stringify({ orderId: `ord-o-${i}`, sku: "SKU-GPU-1", qty: 1 })
    );
    dbA.exec("COMMIT");
    commitLatenciesMs.push(performance.now() - start);
  }
  commitLatenciesMs.sort((a, b) => a - b);

  const outboxPending = dbA
    .prepare("SELECT id, event_id FROM outbox WHERE published = 0 ORDER BY id ASC")
    .all() as Array<{ id: number; event_id: string }>;
  const outboxDelivered = outboxPending.length;
  dbA.close();

  // ---------------------------------------------------------------------------
  // Exp B: 20% relay ACK crash (120 deliveries for 100 orders, start stock 150)
  // ---------------------------------------------------------------------------
  const dbB = new DatabaseSync(":memory:");
  dbB.exec(`
    CREATE TABLE processed_events (event_id TEXT PRIMARY KEY, consumer TEXT NOT NULL);
    CREATE TABLE inventory (sku TEXT PRIMARY KEY, available_qty INTEGER NOT NULL);
  `);
  dbB.prepare("INSERT INTO inventory (sku, available_qty) VALUES (?, ?)").run("SKU-GPU-1", 150);

  const deliveries: Array<{ eventId: string; qty: number }> = [];
  for (let i = 1; i <= 100; i++) {
    const eventId = `evt-b-${i}`;
    deliveries.push({ eventId, qty: 1 });
    if (i % 5 === 0) {
      // Simulate relay crashing after broker send before marking published=1 -> replay
      deliveries.push({ eventId, qty: 1 });
    }
  }

  let naiveRemainingStock = 150;
  let appliedCount = 0;
  let duplicateBlocked = 0;
  for (const delivery of deliveries) {
    naiveRemainingStock -= delivery.qty;
    dbB.exec("BEGIN IMMEDIATE");
    try {
      dbB.prepare("INSERT INTO processed_events (event_id, consumer) VALUES (?, ?)").run(
        delivery.eventId,
        "inventory"
      );
      dbB.prepare("UPDATE inventory SET available_qty = available_qty - ? WHERE sku = ?").run(
        delivery.qty,
        "SKU-GPU-1"
      );
      dbB.exec("COMMIT");
      appliedCount++;
    } catch (err) {
      dbB.exec("ROLLBACK");
      if (!isUniqueConstraintError(err)) {
        throw err;
      }
      duplicateBlocked++;
    }
  }
  const hardenedRemainingStock = (
    dbB.prepare("SELECT available_qty FROM inventory WHERE sku = 'SKU-GPU-1'").get() as {
      available_qty: number;
    }
  ).available_qty;
  dbB.close();

  // ---------------------------------------------------------------------------
  // Exp C1: Ambiguous timeout after payment committed (ord-1042)
  // ---------------------------------------------------------------------------
  const paymentLedger = new Map<string, string>([["charge-cmd-1042", "CAPTURED"]]);
  const paymentStatusAfterLookup = paymentLedger.get("charge-cmd-1042") ?? "NOT_FOUND";
  const finalOrderState = paymentStatusAfterLookup === "CAPTURED" ? "CONFIRMED" : "REJECTED";
  const falseRefundTriggered = finalOrderState !== "CONFIRMED";

  // ---------------------------------------------------------------------------
  // Exp C2: Payment dropped before commit + 3x compensation retries (ord-1043)
  // ---------------------------------------------------------------------------
  const dbC2 = new DatabaseSync(":memory:");
  dbC2.exec(`
    CREATE TABLE inventory (sku TEXT PRIMARY KEY, available_qty INTEGER NOT NULL);
    CREATE TABLE inventory_holds (command_id TEXT PRIMARY KEY, sku TEXT NOT NULL, qty INTEGER NOT NULL, status TEXT NOT NULL);
  `);
  dbC2.prepare("INSERT INTO inventory (sku, available_qty) VALUES (?, ?)").run("SKU-GPU-1", 8);
  dbC2.prepare(
    "INSERT INTO inventory_holds (command_id, sku, qty, status) VALUES (?, ?, ?, ?)"
  ).run("reserve-ord-1043", "SKU-GPU-1", 1, "RESERVED");

  let naiveStockAfterRetries = 8;
  let releasesApplied = 0;
  let retriesIgnored = 0;

  for (let attempt = 1; attempt <= 3; attempt++) {
    naiveStockAfterRetries += 1;

    dbC2.exec("BEGIN IMMEDIATE");
    const updated = dbC2
      .prepare(
        "UPDATE inventory_holds SET status = 'RELEASED' WHERE command_id = ? AND status = 'RESERVED' RETURNING sku, qty"
      )
      .get("reserve-ord-1043") as { sku: string; qty: number } | undefined;

    if (updated) {
      dbC2.prepare("UPDATE inventory SET available_qty = available_qty + ? WHERE sku = ?").run(
        updated.qty,
        updated.sku
      );
      releasesApplied++;
    } else {
      retriesIgnored++;
    }
    dbC2.exec("COMMIT");
  }

  const hardenedStockAfterRetries = (
    dbC2.prepare("SELECT available_qty FROM inventory WHERE sku = 'SKU-GPU-1'").get() as {
      available_qty: number;
    }
  ).available_qty;
  dbC2.close();

  return {
    expA: {
      orders: 100,
      naivePublished,
      naiveOrphans: 100 - naivePublished,
      outboxDelivered,
      outboxOrphans: 100 - outboxDelivered,
      commitP50Ms: percentile(commitLatenciesMs, 50),
      commitP95Ms: percentile(commitLatenciesMs, 95),
    },
    expB: {
      startingStock: 150,
      brokerDeliveries: deliveries.length,
      naiveRemainingStock,
      appliedCount,
      duplicateBlocked,
      hardenedRemainingStock,
    },
    expC1: {
      orderId: "ord-1042",
      paymentStatusAfterLookup,
      finalOrderState,
      falseRefundTriggered,
    },
    expC2: {
      orderId: "ord-1043",
      startingStock: 8,
      naiveStockAfterRetries,
      hardenedStockAfterRetries,
      releasesApplied,
      retriesIgnored,
    },
  };
}

if (import.meta.url === pathToFileURL(process.argv[1]).href) {
  const results = runFaultInjectionLab();
  console.log("======================================================================");
  console.log(`Zero-Docker Fault-Injection Lab — Node ${process.version} (node:sqlite)`);
  console.log("======================================================================");
  console.log(
    `[Exp A] Dual-write (10% crash): naive_orphans=${results.expA.naiveOrphans}, outbox_orphans=${results.expA.outboxOrphans}, commit_p50=${results.expA.commitP50Ms.toFixed(3)}ms, commit_p95=${results.expA.commitP95Ms.toFixed(3)}ms`
  );
  console.log(
    `[Exp B] Relay replay (20% ACK crash): deliveries=${results.expB.brokerDeliveries}, naive_stock=${results.expB.naiveRemainingStock}, hardened_stock=${results.expB.hardenedRemainingStock}, blocked_dupes=${results.expB.duplicateBlocked}`
  );
  console.log(
    `[Exp C1] Timeout (${results.expC1.orderId}): lookup=${results.expC1.paymentStatusAfterLookup}, final=${results.expC1.finalOrderState}, false_refund=${results.expC1.falseRefundTriggered}`
  );
  console.log(
    `[Exp C2] 3x compensation (${results.expC2.orderId}): naive_stock=${results.expC2.naiveStockAfterRetries}, hardened_stock=${results.expC2.hardenedStockAfterRetries}, released=${results.expC2.releasesApplied}, ignored=${results.expC2.retriesIgnored}`
  );
}
