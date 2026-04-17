# Comparative Analysis: Hybrid Framework vs Direct Database Access

**Generated:** 2026-04-17T20:19:49.821459

---

## 1. Overview

This document compares the performance of the hybrid database framework
against direct SQL (SQLite) and direct MongoDB access across three
dimensions: read queries, update operations, and throughput under load.

### How the Framework Works

Every operation through the framework goes through the following steps:

```
Client request
→ Load metadata_store.json (0.30 ms)
→ Route fields to backends
→ Execute SQL query (if needed)
→ Execute MongoDB query (if needed)
→ Query buffer (if needed)
→ Merge results by primary key
→ Coerce field types
→ Return unified result
```

Direct access skips all of this and talks to one backend only.

---

## 2. Read Query Comparison

### 2a. Single Record Retrieval (by Primary Key)

| Method | Latency (ms) | vs Direct SQL |
|--------|-------------|---------------|
| **Framework (Logical Query)** | `85.61` | `401.7x` |
| Direct SQL | `0.21` | baseline |
| Direct MongoDB | `2.95` | `13.9x` |

### 2b. All Records Retrieval

| Method | Latency (ms) | vs Direct SQL |
|--------|-------------|---------------|
| **Framework (Logical Query)** | `182.81` | `111.9x` |
| Direct SQL | `1.63` | baseline |
| Direct MongoDB | `8.34` | `5.1x` |

### 2c. Specific Fields Only

| Method | Latency (ms) | vs Direct SQL |
|--------|-------------|---------------|
| **Framework (Logical Query)** | `20.91` | `98.1x` |
| Direct SQL | `0.21` | baseline |
| Direct MongoDB | `2.95` | `13.9x` |

---

## 3. Update Operation Comparison

| Method | Latency (ms) | vs Direct SQL |
|--------|-------------|---------------|
| **Framework (Coordinated Update)** | `588.76` | `33.8x` |
| Direct SQL UPDATE | `17.40` | baseline |
| Direct MongoDB updateOne | `3.11` | `0.2x` |

---

## 4. Transaction Coordination Overhead (Insert)

| Component | Time (ms) | % of Framework Total |
|-----------|-----------|----------------------|
| Direct SQL insert | `18.63` | `10.3%` |
| Direct MongoDB insert | `6.65` | `3.7%` |
| Metadata load overhead | `0.30` | `0.2%` |
| Coordination logic | `155.70` | `85.9%` |
| **Framework total** | `181.28` | 100% |
| Overhead over direct | `156.00` | `617.1%` |

---

## 5. Throughput Under Increasing Workload

### 5a. Read Throughput Curve

| Batch Size | Framework (ops/sec) |
|------------|---------------------|
| 10 | 6 |
| 25 | 6 |
| 50 | 7 |
| 100 | 6 |
| 200 | 6 |

### 5b. Write Throughput

| Method | Throughput (ops/sec) |
|--------|----------------------|
| Framework (coordinated insert) | `5` |

---

## 6. Data Distribution

| Backend | Fields | Percentage |
|---------|--------|------------|
| SQL | `7` | `43.8%` |
| MongoDB (Embedded) | `5` | `31.2%` |
| MongoDB (Reference) | `2` | `12.5%` |
| Buffer | `2` | `12.5%` |

---

## 7. Summary

| Operation | Overhead Factor | Primary Cause |
|-----------|----------------|---------------|
| Single record read | `401.7x` vs SQL | Metadata load + routing + merge |
| All records read | `111.9x` vs SQL | Merge scales with record count |
| Insert | `617.1%` over direct | Validation + 2PC + snapshot |
| Update | `33.8x` vs SQL | Delete-then-insert with snapshot |

---

## 8. Conclusion

The hybrid framework introduces measurable latency overhead —
`617.1%` for inserts and `401.7x` for single-record reads —
compared to direct database access. This cost covers abstraction,
safety (automatic cross-database rollback), and flexibility
(metadata-driven routing without code changes).

Charts generated:
- `charts/comparative_read_latency.png`
- `charts/comparative_update_latency.png`
- `charts/overhead_breakdown.png`
- `charts/comparative_throughput.png`
