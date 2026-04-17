# Hybrid Database Framework — Performance Evaluation Report

**Generated:** 2026-04-17T19:37:50.921293

---

## 1. Metadata Lookup Overhead

| Operation | Avg Time |
|-----------|----------|
| Load `metadata_store.json` from disk | `0.297` ms |
| Single field classification lookup | `0.000383` ms |
| Wildcard field expansion | `0.0077` ms |

---

## 2. Transaction Coordination Overhead

| Component | Avg Time (ms) |
|-----------|--------------|
| Direct SQL insert | `18.63` |
| Direct MongoDB insert | `6.65` |
| Combined direct (SQL + Mongo) | `25.28` |
| Framework coordinated insert | `181.28` |
| **Coordination overhead** | **`156.00`** (`617.1`%) |

---

## 3. Data Ingestion Latency

| Metric | Value |
|--------|-------|
| Avg ingestion time per record | `194.27` ms |

---

## 4. Query Response Time — Framework vs Direct Access

### 4a. Single Record Read

| Method | Latency (ms) |
|--------|-------------|
| Framework | `85.61` |
| Direct SQL | `0.21` |
| Direct MongoDB | `2.95` |

### 4b. All Records Read

| Method | Latency (ms) |
|--------|-------------|
| Framework | `182.81` |
| Direct SQL | `1.63` |
| Direct MongoDB | `8.34` |

### 4c. Update Latency

| Method | Latency (ms) |
|--------|-------------|
| Framework | `588.76` |
| Direct SQL | `17.40` |
| Direct MongoDB | `3.11` |

---

## 5. System Throughput

### 5a. Read Throughput Under Load

| Batch Size | Ops / sec |
|-----------|-----------|
| 10 | 6 |
| 25 | 6 |
| 50 | 7 |
| 100 | 6 |
| 200 | 6 |

### 5b. Write Throughput

| Metric | Value |
|--------|-------|
| Framework writes/sec | `5` |

---

## 6. Data Distribution

| Backend | Field Count | Percentage |
|---------|-------------|------------|
| SQL | `7` | `43.8%` |
| MongoDB (Embedded) | `5` | `31.2%` |
| MongoDB (Reference) | `2` | `12.5%` |
| Buffer | `2` | `12.5%` |

---

## 7. Key Observations

1. **Abstraction overhead is measurable but justified**: The framework adds
   `156.0` ms per insert for atomic cross-backend coordination.

2. **Metadata load cost is amortised**: At `0.30` ms per load,
   frequent requests should cache the metadata dict in memory.

3. **Read overhead is dominated by cross-backend merge**: A single logical read
   must hit SQLite, MongoDB, and the buffer, merge results, and coerce types.

4. **Update overhead is highest**: The framework implements update as
   delete-then-insert with full snapshot capture for atomicity across two databases.

5. **Throughput scales sub-linearly under load**: As batch size grows,
   per-operation cost rises due to the growing result-merge step.

---

## 8. Where Abstraction Introduces Overhead

- Every operation loads and parses `metadata_store.json`
- Insert performs duplicate-check read before writing
- Update captures pre-state snapshot before delete+re-insert
- All reads merge results from up to three backends

## 9. Where Abstraction Simplifies Development

- Single unified API for insert/read/update/delete regardless of backend
- Schema-driven field routing — adding a new backend requires only metadata change
- Automatic rollback on partial failure
- Query written once, executed across SQL and MongoDB transparently

---

## 10. Limitations

- Tests run on local development machine (single process, no network latency)
- Dataset size is small (prototype scale)
- No concurrent client load testing
- Reclassification cost not included in benchmarks (frozen during tests)

---

**Charts generated:**
- `charts/latency_comparison.png`
- `charts/throughput_under_load.png`
- `charts/data_distribution.png`
- `charts/coordination_overhead.png`
