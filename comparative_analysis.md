# Comparative Analysis: Hybrid Framework vs Direct Database Access

**Generated:** 2026-04-18T09:38:30.174694

---

## 1. Overview

This document compares the performance of the hybrid database framework
against direct SQL (SQLite) and direct MongoDB access across three
dimensions: read queries, update operations, and throughput under load.

### How the Framework Works

Every operation through the framework goes through the following steps:

```
Client request
→ Load metadata_store.json (0.43 ms)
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
| **Framework (Logical Query)** | `82.25` | `373.7x` |
| Direct SQL | `0.22` | baseline |
| Direct MongoDB | `2.23` | `10.1x` |

### 2b. All Records Retrieval

| Method | Latency (ms) | vs Direct SQL |
|--------|-------------|---------------|
| **Framework (Logical Query)** | `267.23` | `288.5x` |
| Direct SQL | `0.93` | baseline |
| Direct MongoDB | `7.82` | `8.4x` |

### 2c. Specific Fields Only

| Method | Latency (ms) | vs Direct SQL |
|--------|-------------|---------------|
| **Framework (Logical Query)** | `9.29` | `42.2x` |
| Direct SQL | `0.22` | baseline |
| Direct MongoDB | `2.23` | `10.1x` |

---

## 3. Update Operation Comparison

| Method | Latency (ms) | vs Direct SQL |
|--------|-------------|---------------|
| **Framework (Coordinated Update)** | `631.12` | `39.7x` |
| Direct SQL UPDATE | `15.89` | baseline |
| Direct MongoDB updateOne | `2.84` | `0.2x` |

---

## 4. Transaction Coordination Overhead (Insert)

| Component | Time (ms) | % of Framework Total |
|-----------|-----------|----------------------|
| Direct SQL insert | `16.42` | `8.8%` |
| Direct MongoDB insert | `6.56` | `3.5%` |
| Metadata load overhead | `0.43` | `0.2%` |
| Coordination logic | `164.06` | `87.5%` |
| **Framework total** | `187.47` | 100% |
| Overhead over direct | `164.49` | `716.0%` |

---

## 5. Throughput Under Increasing Workload

### 5a. Read Throughput Curve

| Batch Size | Framework (ops/sec) |
|------------|---------------------|
| 10 | 4 |
| 25 | 4 |
| 50 | 4 |
| 100 | 4 |
| 200 | 4 |

### 5b. Write Throughput

| Method | Throughput (ops/sec) |
|--------|----------------------|
| Framework (coordinated insert) | `4` |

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
| Single record read | `373.7x` vs SQL | Metadata load + routing + merge |
| All records read | `288.5x` vs SQL | Merge scales with record count |
| Insert | `716.0%` over direct | Validation + 2PC + snapshot |
| Update | `39.7x` vs SQL | Delete-then-insert with snapshot |

---

## 8. Conclusion

The hybrid framework introduces measurable latency overhead —
`716.0%` for inserts and `373.7x` for single-record reads —
compared to direct database access. This cost covers abstraction,
safety (automatic cross-database rollback), and flexibility
(metadata-driven routing without code changes).

Charts generated:
- `charts/comparative_read_latency.png`
- `charts/comparative_update_latency.png`
- `charts/overhead_breakdown.png`
- `charts/comparative_throughput.png`
