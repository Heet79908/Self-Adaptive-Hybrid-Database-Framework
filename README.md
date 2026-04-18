# Hybrid Database Framework

A metadata-driven hybrid database framework that automatically
classifies and routes data between SQLite and MongoDB based on
field frequency and structure. Provides a unified logical query
interface and a web dashboard — without exposing backend details
to the application layer.

---

## Table of Contents

1. [System Architecture](#system-architecture)
2. [Prerequisites](#prerequisites)
3. [Installation](#installation)
4. [Configure SQL and MongoDB Backends](#configure-sql-and-mongodb-backends)
5. [Run the Ingestion API (Simulation Server)](#run-the-ingestion-api-simulation-server)
6. [Run the Full Pipeline](#run-the-full-pipeline)
7. [Run the Logical Query Interface](#run-the-logical-query-interface)
8. [Launch the Dashboard](#launch-the-dashboard)
9. [Run Performance Benchmarks](#run-performance-benchmarks)
10. [Project Structure](#project-structure)
11. [Limitations](#limitations)
12. [Troubleshooting](#troubleshooting)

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
automatically. If you want to reset the SQLite database manually:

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
uvicorn simulation_code:app --reload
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

1. Schema registration (reads `schema.json`)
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
metadata_store.json      ← field routing rules
hybrid_db.db             ← SQLite database with tables and data
MongoDB hybrid_db        ← collections with document data
```

### Running Individual Phases Manually

If you need to run phases separately:

```bash
# Phase 1: Register schema from schema.json
python phase1_schema_registration.py

# Phase 2: Ingest data from simulation server
# (simulation_code.py must be running first)
python phase2_data_ingestion.py

# DB Init: Create tables/collections and load staged data
# (runs automatically after phase 2 in main.py)
python db_init.py
```

---

## Run the Logical Query Interface

You can run read queries directly from the command line without
the dashboard.

### Interactive Mode

```bash
python read_operation.py
```

You will be prompted to enter a JSON query:

```
Query> {"operation": "read", "fields": ["*"], "where": {"customer_id": 1}}
```

### Inline Mode

```bash
python read_operation.py '{"operation": "read", "fields": ["*"], "where": {"customer_id": 1}}'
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
`sample_operations.md`.

---

## Launch the Dashboard

```bash
python dashboard_app.py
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
python benchmark_runner.py
```

Output:

```
benchmark_results.json       ← raw metrics
benchmark_report.md          ← summary report
charts/                      ← PNG charts
```

```bash
# Step 2: Run comparative analysis
python comparative_analysis.py
```

Output:

```
comparative_analysis.md      ← framework vs direct DB comparison
charts/comparative_*.png     ← comparison charts
```

> **Note:** The benchmark freezes `metadata_store.json` during the run
> and restores it afterwards. Your schema will not be affected.

---

## Project Structure

```
.
├── simulation_code.py              # FastAPI server — generates fake records
│
├── schema.json                     # Logical schema definition (input)
├── phase1_schema_registration.py   # Reads schema.json → writes metadata_store.json
├── phase2_data_ingestion.py        # Streams records from simulation API → staging buffer
├── db_init.py                      # Creates SQLite tables + MongoDB collections from metadata
├── main.py                         # Interactive hub: runs full pipeline + CRUD interface
│
├── classification.py               # Phases 3-6: classifies and routes fields to backends
├── reclassify_migrate.py           # Reclassifies fields after new data arrives
│
├── transaction_coordinator.py      # Unified CRUD across SQL + MongoDB with 2PC + rollback
├── read_operation.py               # Logical read: routes query to backends and merges results
├── insert_operation.py             # Insert helpers: flatten, validate
├── update_operation.py             # Update helpers: merged record builder
├── delete_operation.py             # Delete helpers
│
├── buffer_store.py                 # MongoDB buffer collection interface
├── audit_store.py                  # created_at / last_updated_at tracking
├── query_history_store.py          # Query log and session management
├── strict_json.py                  # Strict JSON parser for query input
│
├── dashboard_app.py                # Flask + SocketIO web dashboard
├── reliability_test_runner.py      # ACID reliability test suite
│
├── benchmark_runner.py             # Performance benchmarking tool
├── comparative_analysis.py         # Framework vs direct DB comparison
│
├── sample_operations.md            # Example CRUD query snippets (reference)
├── requirements.txt                # Python dependencies
├── README.md                       # This file
└── .gitignore                      # Excludes generated files from git
```

---

## Limitations

- Designed for educational and prototype purposes — not production ready
- Performance overhead of 2-10x compared to direct database access
  (cost of abstraction, validation, and two-phase coordination)
- MongoDB must be running for write operations to succeed
- The simulation server must be running during Phase 2 ingestion
- Update is implemented as delete-then-insert, which is slower than
  an in-place UPDATE but provides cross-database atomicity
- No concurrent request handling — operations are sequential
- Dataset tested at prototype scale (~100-300 records)

---

## Troubleshooting

**"Schema not registered" on dashboard**

Run the pipeline first: `python main.py --pipeline`

**MongoDB connection error**

Start MongoDB: `mongod`

**Phase 2 fails with connection error**

Start the simulation server first: `python simulation_code.py`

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

Reset Everything

```bash
python main.py
# Choose option 4: Reset everything
```

---

requirements.txt

```text
# Web Framework
flask>=2.3.0
flask-socketio>=5.3.0

# Database
pymongo>=4.6.0

# Simulation Server
fastapi>=0.104.0
uvicorn>=0.24.0
faker>=20.0.0
httpx>=0.25.0

# Charts
matplotlib>=3.8.0
```
