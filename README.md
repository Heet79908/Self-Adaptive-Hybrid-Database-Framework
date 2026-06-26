# Hybrid Database Framework

A session-scoped middleware layer that automatically classifies schema fields and routes them between relational (SQLite) and document (MongoDB) backends — without the application layer knowing which backend holds which data. A Two-Phase Commit coordinator enforces cross-database ACID compliance, with compensating transactions handling partial failures. Built for workloads where data has mixed structure (some fields relational, some deeply nested) and consistency across backends is non-negotiable.
 
> **Key results:**
> - 12/12 ACID reliability tests passed; zero cross-database inconsistencies across 4 simulated backend failure scenarios and 28 concurrent write rounds
> - Metadata-driven field router classifies and routes 35 schema fields across 4 backend targets (SQL tables, MongoDB collections, document fields, buffer) with 0.0002ms per-field lookup latency

---

## Table of Contents

1. [System Architecture](#system-architecture)
2. [Why This Is Hard](#why-this-is-hard)
3. [Benchmark Results](#benchmark-results)
4. [Reliability](#reliability)
5. [Performance Benchmarks](#performance-benchmarks)
6. [Prerequisites](#prerequisites)
7. [Installation](#installation)
8. [Configure SQL and MongoDB Backends](#configure-sql-and-mongodb-backends)
9. [Run the Ingestion API (Simulation Server)](#run-the-ingestion-api-simulation-server)
10. [Run the Full Pipeline](#run-the-full-pipeline)
11. [Run the Logical Query Interface](#run-the-logical-query-interface)
12. [Launch the Dashboard](#launch-the-dashboard)
13. [Run Performance Benchmarks](#run-performance-benchmarks)
14. [Project Structure](#project-structure)
15. [Design Tradeoffs](#design-tradeoffs)
16. [Troubleshooting](#troubleshooting)

---

## System Architecture

```
Simulation API (FastAPI)
↓
Phase 1: Schema Registration → metadata_store.json
↓
Phase 2: Data Ingestion → staging buffer + metadata stats
↓
Phase 3-6: Classification → routes fields to SQL / MongoDB / Buffer
↓
DB Init → creates SQLite tables + MongoDB collections
↓
┌───────────────────────────────────────┐
│ Hybrid Storage Layer                  │
│ SQLite (scalar/relational fields)     │
│ MongoDB (nested/document fields)      │
│ Buffer (low-frequency/unknown fields) │
└───────────────────────────────────────┘
↓
Transaction Coordinator → unified insert/read/update/delete
↓
Dashboard (Flask + SocketIO) → logical view, no backend details exposed
```

---

## Why This Is Hard

- **Cross-database atomicity:** Standard 2PC assumes a single transaction manager;
  here the coordinator must handle partial failures where SQL commits but MongoDB
  doesn't (or vice versa).
- **Schema-driven routing:** Field classification must be stable across sessions —
  reclassification triggers live migration without downtime.
- **Unified query interface:** Read operations spanning both backends require
  result merging and conflict resolution when the same logical field exists in
  both stores.
- **Rollback correctness:** MongoDB has no native rollback for committed writes;
  the coordinator implements compensating transactions.
- **Buffer store consistency:** Low-frequency fields in the buffer must be
  reconciled on reclassification without data loss.

---

## Benchmark Results

Measured on localhost (`benchmark_runner.py` + `comparative_analysis.py`, run
2026-06-22). Latencies are per-operation averages.

> Note: overhead figures compare against direct single-database access — an unfair baseline for any system enforcing cross-database consistency. The coordination cost buys ACID guarantees that neither SQLite nor MongoDB can provide alone.

| Operation | Hybrid Framework | Direct SQLite | Direct MongoDB | Overhead |
|-----------|------------------|---------------|----------------|----------|
| Read (cross-DB join) | 55.1 ms | 0.15 ms | 1.14 ms | 374× vs SQLite |
| Write (2PC commit) | 162.4 ms | 12.2 ms | 2.8 ms | +147.4 ms (+980%) |
| Update (atomic) | 497.8 ms | 9.1 ms | 2.2 ms | 54× vs SQLite |
| Delete (coordinated) | 406.9 ms | 10.8 ms | 4.1 ms | +391.9 ms (27×) |

> **2PC coordination overhead:** 147ms avg write, 55ms avg read; **ACID compliance:** 100% — 12/12 reliability tests passed across 4 failure scenarios and 28 concurrent write rounds.

Delete latency was measured with the same transaction-coordinator harness used
by `benchmark_runner.py` (coordinated delete is not yet a separate benchmark
step in the runner output).

---

## Reliability

Run the adversarial ACID suite:

```bash
python -m tests.reliability_test_runner
```

Latest run (2026-06-22): **12/12 PASS**. Configuration: 8 duplicate-insert race
rounds, 4 update/delete race rounds, 16 parallel unique inserts.

| Test | Result | Verifies |
|------|--------|----------|
| Atomicity insert Mongo fail no residue | PASS | Simulated Mongo failure on insert rolls back SQL — no partial write residue |
| Atomicity delete Mongo fail restores SQL | PASS | Simulated Mongo failure on delete restores SQL from snapshot |
| Atomicity update insert fail restores snapshot | PASS | Simulated insert-phase failure on update restores pre-update state |
| Consistency duplicate insert rejected | PASS | Second insert with same primary key is rejected; row count stays 1 |
| Consistency unknown update data rejected | PASS | Updates with schema-unknown fields are rejected without mutation |
| Consistency unknown where rejected | PASS | Updates with schema-unknown `where` keys are rejected without mutation |
| Consistency bulk delete mixed keys aborts | PASS | Bulk delete with missing keys aborts entirely — existing rows preserved |
| Isolation duplicate insert race repeated | PASS | Concurrent duplicate inserts yield exactly one success (8 rounds) |
| Isolation update/delete race | PASS | Concurrent update vs delete never produces torn or duplicate state |
| Isolation parallel unique inserts | PASS | 16 parallel inserts to distinct keys — cardinality ≤ 1 per key |
| Durability reopen reader | PASS | Committed data visible from a fresh `TransactionCoordinator` instance |
| API contract rolled_back flag | PASS | Failed operations set `rolled_back=True` when compensation runs |

> **12/12 reliability tests passed;** zero cross-database inconsistencies detected
> across **4 simulated backend failure scenarios** (Mongo unavailable, coordinated
> insert/update phase failures) and **28 concurrent write rounds**.

See `docs/tc_test_results.txt` for a prior transaction-coordinator smoke-test log.

---

## Performance Benchmarks

Benchmarks were run on a local Windows development machine (SQLite + MongoDB on
localhost). Raw results are saved to `benchmarks/benchmark_results.json` after
each run.

### Insert coordination overhead

| Component | Avg latency |
|-----------|-------------|
| Direct SQL insert | 23.5 ms |
| Direct MongoDB insert | 6.8 ms |
| Combined direct (SQL + Mongo) | 30.3 ms |
| **Framework coordinated insert** | **200.0 ms** |
| Coordination overhead | 169.7 ms (+560%) |

### Read latency (framework vs direct)

| Query type | Framework | Direct SQL | Direct MongoDB | Overhead vs SQL |
|------------|-----------|------------|----------------|-----------------|
| Single record (by PK) | 72.5 ms | 0.11 ms | 1.19 ms | 648× |
| All records | 126.4 ms | 0.55 ms | 2.01 ms | 231× |
| Specific fields only | 6.0 ms | 0.11 ms | 1.19 ms | 54× |

### Update latency

| Method | Avg latency | vs Direct SQL |
|--------|-------------|---------------|
| Framework (coordinated delete + insert) | 630.1 ms | 72× |
| Direct SQL `UPDATE` | 8.7 ms | baseline |
| Direct MongoDB `updateOne` | 1.2 ms | — |

### Metadata and ingestion

| Operation | Avg latency |
|-----------|-------------|
| Load `metadata_store.json` | 0.32 ms |
| Single field routing lookup | 0.0002 ms |
| Framework insert (per record, during ingestion) | 217.2 ms |

### Field routing distribution

| Backend | Fields routed | Share |
|---------|---------------|-------|
| SQL (customers, orders, addresses) | 14 | 40% |
| MongoDB embedded | 9 | 26% |
| MongoDB reference collections | 8 | 23% |
| MongoDB document fields | 2 | 6% |
| Buffer (low-frequency) | 2 | 6% |

### Charts

After running benchmarks, comparison charts are written to `charts/`:

- `latency_comparison.png` — framework vs direct read/update
- `coordination_overhead.png` — insert overhead breakdown
- `comparative_read_latency.png` — read comparison (from comparative analysis)
- `comparative_update_latency.png` — update comparison
- `overhead_breakdown.png` — insert cost components

> **Takeaway:** The framework trades raw speed for a unified API, schema-driven
> routing, and cross-database atomicity. Single-record reads carry significant
> overhead vs direct SQLite; coordinated inserts add ~170 ms per operation.
> Metadata parsing is negligible (~0.3 ms) and should be cached in a production
> deployment.

---

## Prerequisites

- Python 3.10 or higher
- MongoDB Community Edition (running locally on port 27017)
- Git

---

## Installation

### 1. Clone the Repository

```bash
git clone <your-github-repository-url>
cd <repository-folder>
```

### 2. Create a Virtual Environment

```bash
python -m venv venv

# Activate on Mac/Linux:
source venv/bin/activate

# Activate on Windows:
venv\Scripts\activate
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

---

## Configure SQL and MongoDB Backends

### MongoDB

Ensure MongoDB is installed and running before anything else:

```bash
# Start MongoDB (Mac/Linux)
mongod

# Or if installed as a service (Windows)
net start MongoDB
```

MongoDB does not need any manual setup. The framework will
automatically create the `hybrid_db` database, collections,
and indexes when the pipeline runs.

### SQLite

No manual setup is needed. The framework creates `hybrid_db.db`
automatically at the project root. To reset manually:

```bash
# Delete the existing database (pipeline will recreate it)
rm hybrid_db.db        # Mac/Linux
del hybrid_db.db       # Windows
```

---

## Run the Ingestion API (Simulation Server)

The simulation server generates realistic fake customer records
and streams them to the ingestion pipeline. It must be running
before you run Phase 2 ingestion.

```bash
# In a separate terminal window:
uvicorn hybrid_db.simulation_code:app --reload
```

The server starts at: `http://localhost:8000`

Available endpoint:

```
GET /record/{count}    → streams {count} fake customer records via SSE
```

Keep this terminal open while running the pipeline.

---

## Run the Full Pipeline

The recommended way to set up the system is through `main.py`,
which provides an interactive menu and a non-interactive pipeline mode.

### Option A — Non-interactive (Recommended for first run)

```bash
python main.py --pipeline
```

This runs the entire pipeline automatically in sequence:

1. Schema registration (reads `config/schema.json`)
2. Data ingestion (streams records from simulation server)
3. Classification (routes fields to SQL / MongoDB / Buffer)
4. DB initialization (creates tables, collections, loads data)

### Option B — Interactive Menu

```bash
python main.py
```

Menu options:

```
1. Run schema registration (Phase 1)
2. Run ingestion + classification + DB init (Phase 2 onwards)
3. CRUD query interface (read/insert/update/delete via JSON)
4. Reset everything (wipe all data and metadata)
```

### What Gets Created After the Pipeline

```
metadata_store.json      ← field routing rules (project root)
hybrid_db.db             ← SQLite database with tables and data
MongoDB hybrid_db        ← collections with document data
```

### Running Individual Phases Manually

```bash
# Phase 1: Register schema from config/schema.json
python -m hybrid_db.phase1_schema_registration

# Phase 2: Ingest data from simulation server
# (simulation server must be running first)
python -m hybrid_db.phase2_data_ingestion

# DB Init: Create tables/collections and load staged data
python -m hybrid_db.db_init
```

---

## Run the Logical Query Interface

### Interactive Mode

```bash
python -m hybrid_db.read_operation
```

You will be prompted to enter a JSON query:

```
Query> {"operation": "read", "fields": ["*"], "where": {"customer_id": 1}}
```

### Inline Mode

```bash
python -m hybrid_db.read_operation '{"operation": "read", "fields": ["*"], "where": {"customer_id": 1}}'
```

### Query Format

```json
{
  "operation": "read",
  "fields": ["*"],
  "where": {
    "customer_id": 1
  }
}
```

| Key | Description |
|-----|-------------|
| `operation` | Always `"read"` for this interface |
| `fields` | List of field names, or `["*"]` for all fields |
| `where` | Filter conditions (empty `{}` returns all records) |

### Full CRUD via Transaction Coordinator

For insert, update, and delete operations use `main.py` option 3
or the dashboard. Example query formats are documented in
`docs/sample_operations.md`.

---

## Launch the Dashboard

```bash
python -m hybrid_db.dashboard_app
```

Open your browser at: `http://localhost:5001`

### Dashboard Pages

| Page | URL | Description |
|------|-----|-------------|
| Home | `/` | Session info, query stats, field distribution |
| Sessions | `/sessions` | Active session details, system status |
| Entities | `/entities` | Logical schema overview |
| Records | `/records` | Browse all records with search and pagination |
| Query | `/query` | Run JSON read queries |
| Insert | `/insert` | Insert new records |
| Update | `/update` | Update existing records |
| Delete | `/delete` | Delete records |
| History | `/query-history` | Full query execution log |
| Routing Map | `/routing-map` | Field-to-backend routing (developer mode) |
| Reliability | `/reliability-test` | Run ACID reliability test suite |

### Developer Mode

Toggle **Developer Mode** in the top navigation bar to reveal
backend routing details (which fields are stored in SQL vs MongoDB).
Developer mode is hidden by default so the logical view is clean.

### Notes

- The dashboard requires `metadata_store.json` to exist.
  Run the pipeline first if you see "Schema not registered".
- MongoDB must be running for Mongo-backed fields to load.
- Real-time updates use SocketIO — keep the dashboard tab open.

---

## Run Performance Benchmarks

After the pipeline has run and data exists in the database:

```bash
# Step 1: Run benchmarks
python benchmarks/benchmark_runner.py
```

Output:

```
benchmarks/benchmark_results.json   ← raw metrics
benchmarks/benchmark_report.md      ← summary report
charts/                             ← PNG charts
```

```bash
# Step 2: Run comparative analysis
python benchmarks/comparative_analysis.py
```

Output:

```
benchmarks/comparative_analysis.md  ← framework vs direct DB comparison
charts/comparative_*.png            ← comparison charts
```

> **Note:** The benchmark freezes `metadata_store.json` during the run
> and restores it afterwards. Your schema will not be affected.

---

## Project Structure

```
.
├── main.py                         # Interactive hub: pipeline + CRUD
├── requirements.txt
├── README.md
│
├── config/
│   ├── schema.json                 # Logical schema definition (input)
│   └── users.json                  # Dashboard user accounts
│
├── hybrid_db/                      # Core framework package
│   ├── paths.py                    # Centralized file paths
│   ├── classification.py           # Phases 3-6: field routing
│   ├── buffer_store.py             # Staging + persistent buffer
│   ├── audit_store.py              # created_at / last_updated_at
│   ├── query_history_store.py      # Query log and sessions
│   ├── strict_json.py              # Strict JSON parser
│   ├── phase1_schema_registration.py
│   ├── phase2_data_ingestion.py
│   ├── db_init.py                  # SQLite + MongoDB setup
│   ├── reclassify_migrate.py       # Post-CRUD reclassification
│   ├── read_operation.py           # Logical read + merge
│   ├── insert_operation.py
│   ├── update_operation.py
│   ├── delete_operation.py
│   ├── transaction_coordinator.py  # Unified CRUD with 2PC
│   ├── simulation_code.py          # FastAPI fake-record server
│   └── dashboard_app.py            # Flask + SocketIO dashboard
│
├── benchmarks/
│   ├── benchmark_runner.py         # Performance benchmarking
│   └── comparative_analysis.py     # Framework vs direct DB analysis
│
├── tests/
│   ├── acid_test_runner.py         # ACID reliability tests
│   └── reliability_test_runner.py
│
├── scripts/
│   └── init_users.py               # Seed dashboard users
│
└── docs/
    ├── sample_operations.md        # Example CRUD query snippets
    ├── errors.md                   # Error reference
    └── tc_test_results.txt         # Latest ACID test log
```

Generated at runtime (gitignored): `metadata_store.json`, `hybrid_db.db`,
`buffer.json`, `charts/`, and files under `benchmarks/` produced by the
benchmark scripts.

---

## Design Tradeoffs

- **Correctness over speed:** The 2PC coordinator adds ~150–500ms per write operation — this is the known cost of cross-database atomicity. The right comparison is not raw SQLite (which has no cross-DB consistency) but distributed transaction systems like XA or Saga, which carry similar overhead. Read latency is high at prototype scale due to sequential backend merging — a production version would parallelise backend fetches.
- **Why not just use PostgreSQL?** PostgreSQL handles mixed workloads well but forces a fixed schema. This framework is designed for ingestion pipelines where field structure is discovered at runtime — some fields are always scalar (go to SQL), some are always nested (go to MongoDB), and some are unknown until data arrives (go to buffer). The routing is automatic and adapts as data evolves.
- **Sequential coordination:** Current implementation coordinates backends sequentially for correctness guarantees; parallelising backend fetches with asyncio is the primary performance improvement on the roadmap.
- **Stateless per-request:** The coordinator holds no in-memory state between requests, so the architecture scales horizontally — multiple coordinator instances can run in parallel without shared state.
- **Metadata overhead is negligible:** Routing lookup adds 0.0002ms per field — the overhead is entirely in network I/O to two local DB processes, not in the classification logic.

---

## Troubleshooting

**"Schema not registered" on dashboard**

Run the pipeline first: `python main.py --pipeline`

**MongoDB connection error**

Start MongoDB: `mongod`

**Phase 2 fails with connection error**

Start the simulation server first:
`uvicorn hybrid_db.simulation_code:app --reload`

**`ModuleNotFoundError: No module named 'hybrid_db'`**

Run commands from the project root directory, not from inside `hybrid_db/` or
`benchmarks/`.

**Benchmark fails with "no updatable column"**

Your schema routes all scalar fields to Buffer.
The SQL update benchmark will be skipped automatically — this is expected.

**`metadata_store_benchmark_backup.json` left behind**

The benchmark crashed before restoring metadata. Run:

```bash
# Mac/Linux
cp metadata_store_benchmark_backup.json metadata_store.json
rm metadata_store_benchmark_backup.json

# Windows
copy metadata_store_benchmark_backup.json metadata_store.json
del metadata_store_benchmark_backup.json
```

**Reset everything**

```bash
python main.py
# Choose option 4: Reset everything
```
