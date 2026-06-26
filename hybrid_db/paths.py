"""Centralized project paths. Run all entry points from the repository root."""
import os

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
CONFIG_DIR = os.path.join(PROJECT_ROOT, "config")
BENCHMARKS_DIR = os.path.join(PROJECT_ROOT, "benchmarks")
CHARTS_DIR = os.path.join(PROJECT_ROOT, "charts")

SCHEMA_FILE = os.path.join(CONFIG_DIR, "schema.json")
USERS_FILE = os.path.join(CONFIG_DIR, "users.json")
METADATA_FILE = os.path.join(PROJECT_ROOT, "metadata_store.json")
METADATA_BACKUP = os.path.join(PROJECT_ROOT, "metadata_store_benchmark_backup.json")
SQLITE_FILE = os.path.join(PROJECT_ROOT, "hybrid_db.db")
BUFFER_FILE = os.path.join(PROJECT_ROOT, "buffer.json")
AUDIT_FILE = os.path.join(PROJECT_ROOT, "record_audit_store.json")
HISTORY_FILE = os.path.join(PROJECT_ROOT, "query_history.json")
SESSION_FILE = os.path.join(PROJECT_ROOT, "session_store.json")

RESULTS_FILE = os.path.join(BENCHMARKS_DIR, "benchmark_results.json")
BENCHMARK_REPORT_FILE = os.path.join(BENCHMARKS_DIR, "benchmark_report.md")
COMPARATIVE_REPORT_FILE = os.path.join(BENCHMARKS_DIR, "comparative_analysis.md")

MONGO_URI = "mongodb://localhost:27017"
MONGO_DB_NAME = "hybrid_db"
