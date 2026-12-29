import assert from "node:assert/strict";
import test from "node:test";
import { runFaultInjectionLab } from "../src/sqlite/fault-injection-lab.ts";

test("Exp A: transactional outbox eliminates dual-write orphans", () => {
  const { expA } = runFaultInjectionLab();
  assert.equal(expA.orders, 100);
  assert.equal(expA.naivePublished, 90);
  assert.equal(expA.naiveOrphans, 10);
  assert.equal(expA.outboxDelivered, 100);
  assert.equal(expA.outboxOrphans, 0);
});

test("Exp B: idempotent consumer deduplicates 20% replayed broker deliveries", () => {
  const { expB } = runFaultInjectionLab();
  assert.equal(expB.brokerDeliveries, 120);
  assert.equal(expB.naiveRemainingStock, 30);
  assert.equal(expB.appliedCount, 100);
  assert.equal(expB.duplicateBlocked, 20);
  assert.equal(expB.hardenedRemainingStock, 50);
});

test("Exp C1: ambiguous timeout resolves via status lookup before compensating", () => {
  const { expC1 } = runFaultInjectionLab();
  assert.equal(expC1.paymentStatusAfterLookup, "CAPTURED");
  assert.equal(expC1.finalOrderState, "CONFIRMED");
  assert.equal(expC1.falseRefundTriggered, false);
});

test("Exp C2: state-guarded inventory hold prevents phantom stock on 3x retries", () => {
  const { expC2 } = runFaultInjectionLab();
  assert.equal(expC2.naiveStockAfterRetries, 11);
  assert.equal(expC2.hardenedStockAfterRetries, 9);
  assert.equal(expC2.releasesApplied, 1);
  assert.equal(expC2.retriesIgnored, 2);
});
