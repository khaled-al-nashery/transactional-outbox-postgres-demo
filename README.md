# transactional-outbox-postgres-demo

[![CI](https://github.com/khaled-al-nashery/transactional-outbox-postgres-demo/actions/workflows/ci.yml/badge.svg)](https://github.com/khaled-al-nashery/transactional-outbox-postgres-demo/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Reproducible **Transactional Outbox** (`PostgreSQL 16` + `FOR UPDATE SKIP LOCKED`), **idempotent consumer deduplication**, and **state-guarded compensation** lab written in strict TypeScript for Node.js 24 (zero transpiler overhead).

Companion repository for **[Distributed Transactions in Microservices: Sagas & Outbox](https://alnashiri.dev/posts/distributed-transactions-in-microservices/)** on [Alnashiri.dev](https://alnashiri.dev/).

---

## Architecture

```mermaid
flowchart LR
    API["Order Command"] --> TX["Single ACID Transaction\nBEGIN ... COMMIT"]
    TX --> ORD[("orders")]
    TX --> OBX[("outbox\n(published = FALSE)")]
    OBX --> W1["Relay Worker 1\nFOR UPDATE SKIP LOCKED"]
    OBX --> W2["Relay Worker 2\nFOR UPDATE SKIP LOCKED"]
    W1 -->|"at-least-once"| BRK["Message Broker"]
    W2 -->|"at-least-once"| BRK
    BRK --> CON["Idempotent Consumer\nprocessed_events PK"]
    CON --> INV[("inventory &\ninventory_holds")]
```

---

## Verified Execution Output (PostgreSQL 16.16 + SQLite)

All invariants below were executed and verified locally against real `postgres:16-alpine` (Docker) and Node.js `v24.16.0` built-in `node:sqlite`, and are re-verified on every push by GitHub Actions CI:

![Verified PostgreSQL 16 Demo Output](docs/demo-output.png)

### Key Invariants Demonstrated

| Experiment | Naive Implementation | Hardened Architecture |
| :--- | :--- | :--- |
| **Dual-write gap** (`100` orders, `10%` crash after DB commit) | `90` delivered, **`10` orphaned orders lost** | `100` committed, `100` outbox rows, **`0` orphans** |
| **Concurrent `SKIP LOCKED` relays + ACK crashes** (start stock `150`) | `120` deliveries drop stock to **`30`** (`drift = -20`) | `worker-1` (`60`) + `worker-2` (`40`) disjoint batches; `20` replays blocked; stock **`50`** |
| **Ambiguous timeout** (`ord-1042` payment committed, reply dropped) | Blind refund reverses a paid order | Status lookup finds `CAPTURED` → confirms order (`false_refund = false`) |
| **3× compensation retries** (`reserve-ord-outbox-1`) | Naive `available + 1` inflates stock by **`+2` phantom units** | Conditional `status = 'RESERVED' → 'RELEASED'` releases **`1×`** only |

---

## Quickstart

### Prerequisites
- **Node.js `>= 22.5.0`** (tested on `v24.16.0`)
- **Docker** with Compose (only for the real PostgreSQL 16 lab)

### 1. Zero-Docker Fault-Injection Lab (`node:sqlite`)
Runs all 4 deterministic fault scenarios from the article directly in memory:

```bash
npm ci
npm run typecheck
npm test
npm run lab:sqlite
```

### 2. Real PostgreSQL 16 Lab (`FOR UPDATE SKIP LOCKED`)
Spins up `postgres:16-alpine` on port `5439`, applies `sql/001-schema.sql`, runs integration tests and the concurrent relay demo:

```bash
docker compose up -d --wait
npm run test:postgres
npm run demo:postgres
docker compose down -v
```

---

## Project Structure

| Path | Purpose |
| :--- | :--- |
| `sql/001-schema.sql` | PostgreSQL 16 schema (`orders`, `outbox` partial index, `processed_events`, `inventory`, `inventory_holds`) |
| `src/postgres/outbox-repository.ts` | Naive dual-write, atomic outbox write, `SKIP LOCKED` relay, idempotent consumer & compensation |
| `src/postgres/demo.ts` | End-to-end PostgreSQL 16 demo spawning 2 concurrent relay workers with simulated ACK crashes |
| `src/sqlite/fault-injection-lab.ts` | Zero-Docker `node:sqlite` lab covering Exp A, B, C1, and C2 |
| `test/postgres-outbox.test.ts` | Integration tests for atomic rollback, disjoint batch locking, replay & retry safety |
| `test/sqlite-lab.test.ts` | Deterministic unit tests for all 4 fault-injection experiments |
| `.github/workflows/ci.yml` | GitHub Actions CI running typecheck, SQLite tests, and PostgreSQL 16 service container tests |

---

## Author & References

- **Author:** [Khaled Al-Nashery](https://alnashiri.dev/about/) · [GitHub](https://github.com/khaled-al-nashery) · [LinkedIn](https://www.linkedin.com/in/khaled-al-nashery/)
- **Article:** [Distributed Transactions in Microservices: Sagas & Outbox](https://alnashiri.dev/posts/distributed-transactions-in-microservices/)
- **Pattern reference:** [Microservices.io — Transactional Outbox](https://microservices.io/patterns/data/transactional-outbox.html)
- **License:** [MIT](LICENSE)
