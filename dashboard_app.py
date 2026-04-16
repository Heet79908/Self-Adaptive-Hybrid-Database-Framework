import json
import os
import time
import uuid
from types import SimpleNamespace
from typing import Any

from flask import Flask, g, make_response, redirect, render_template, request, Response
from flask_socketio import SocketIO
from jinja2 import DictLoader

from reliability_test_runner import (
  test_api_contract_rolled_back_flag,
  test_atomic_delete_mongo_fail_restores_sql,
  test_atomic_insert_mongo_fail_no_residue,
  test_atomic_update_insert_fail_snapshot_restore,
  test_consistency_bulk_delete_mixed_keys_aborts_all,
  test_consistency_duplicate_insert_rejected,
  test_consistency_unknown_update_data_rejected,
  test_consistency_unknown_where_rejected,
  test_durability_reopen_reader,
  test_isolation_duplicate_insert_race_repeated,
  test_isolation_parallel_unique_inserts,
  test_isolation_update_delete_race,
)
from read_operation import execute_read
from transaction_coordinator import TransactionCoordinator
from strict_json import loads_strict_json
import time
from query_history_store import (
    get_session,
    start_session,
    get_history,
    log_query,
    clear_history,
    update_session_activity,
)

tc = TransactionCoordinator()

METADATA_FILE = "metadata_store.json"

INTERNAL_KEYS = {
    "_id",
    "unknown_top",
    "discarded",
    "received_at",
    "storage_backend",
    "storage_detail",
    "key_management",
    "confidence",
}

SCHEMA_WARNING_TEXT = (
    "Schema not registered. Please run the main pipeline first "
    "(python main.py -> option 1 then 2)."
)

app = Flask(__name__)

socketio = SocketIO(app)


def _developer_mode_enabled() -> bool:
    raw = (request.cookies.get("developer_mode") or "").strip().lower()
    return raw in {"1", "true", "yes", "on"}


def _client_session_id() -> str:
    if hasattr(g, "client_session_id") and g.client_session_id:
        return g.client_session_id
    client_id = request.cookies.get("client_session_id")
    if not client_id:
        client_id = str(uuid.uuid4())
    g.client_session_id = client_id
    return client_id


@app.after_request
def _ensure_client_session_cookie(response):
    if request.cookies.get("client_session_id"):
        return response
    client_id = getattr(g, "client_session_id", None)
    if client_id:
        response.set_cookie("client_session_id", client_id, max_age=30 * 24 * 60 * 60)
    return response


def _load_meta() -> dict | None:
    """Load metadata_store.json. Return None if missing."""
    if not os.path.exists(METADATA_FILE):
        return None
    try:
        with open(METADATA_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def _strip_internal(obj: Any):
    """
    Recursively remove internal keys from any dict or list before
    sending to the frontend.
    Keys to strip: _id, unknown_top, discarded, received_at,
    storage_backend, storage_detail, key_management, confidence
    """
    if isinstance(obj, dict):
        clean: dict[str, Any] = {}
        for k, v in obj.items():
            if k in INTERNAL_KEYS:
                continue
            clean[k] = _strip_internal(v)
        return clean
    if isinstance(obj, list):
        return [_strip_internal(item) for item in obj]
    return obj


def _schema_ready() -> bool:
    return os.path.exists(METADATA_FILE)


def _logical_entities(meta: dict | None) -> list[dict]:
    if not meta:
        return []

    fields = meta.get("fields", {})
    rows: list[dict] = []
    for name, fmeta in fields.items():
        if fmeta.get("level") != 0:
            continue

        children_info = []
        for child_name in fmeta.get("children", []):
            child_meta = fields.get(child_name, {})
            children_info.append(
                {
                    "name": child_name,
                    "type": child_meta.get("type", "unknown"),
                }
            )

        rows.append(
            {
                "field_name": name,
                "type": fmeta.get("type", "unknown"),
                "required": "Yes" if fmeta.get("not_null") else "No",
                "has_children": "Yes" if children_info else "No",
                "children": children_info,
            }
        )

    rows.sort(key=lambda item: item["field_name"])
    return rows


def _mongo_unreachable() -> bool:
    try:
        from pymongo import MongoClient

        client = MongoClient(serverSelectionTimeoutMS=1200)
        client.admin.command("ping")
        client.close()
        return False
    except Exception:
        return True


def _buf_count() -> int:
    """Return the number of records currently in the MongoDB buffer store."""
    try:
        from buffer_store import count as buffer_count_func
        return buffer_count_func()
    except Exception:
        return 0


def _staging_count() -> int:
    """Return the number of records currently in the staging buffer."""
    try:
        from buffer_store import staging_count as staging_count_func
        return staging_count_func()
    except Exception:
        return 0


def _base_context() -> dict:
  _client_session_id()
  meta = _load_meta()
  ready = meta is not None
  dev_mode = _developer_mode_enabled()

  total_records = 0
  total_fields = 0
  if meta:
    total_records = int(meta.get("total_records", 0))
    total_fields = sum(
      1
      for field_data in meta.get("fields", {}).values()
      if field_data.get("level") == 0
    )

  return {
    "meta": meta,
    "schema_ready": ready,
    "schema_status": "Registered" if meta else "Not Registered",
    "system_ready": "Yes" if ready else "No",
    "developer_mode": dev_mode,
    "current_path": request.path,
    "total_records": total_records,
    "total_fields": total_fields,
    "schema_warning": (SCHEMA_WARNING_TEXT if not ready else ""),
  }


def _routing_map_rows(meta: dict | None) -> list[dict[str, Any]]:
    if not meta:
        return []

    fields = meta.get("fields", {})
    rows: list[dict[str, Any]] = []

    for fname, fmeta in fields.items():
        if fmeta.get("level") != 0:
            continue

        rows.append(
            {
                "name": fname,
                "type": fmeta.get("type", "unknown"),
                "backend": fmeta.get("storage_backend") or "Buffer",
                "detail": fmeta.get("storage_detail") or "Buffer",
                "required": "Yes" if fmeta.get("not_null") else "No",
            }
        )

        for child_name in fmeta.get("children", []):
            child = fields.get(child_name, {})
            rows.append(
                {
                    "name": f"{fname} -> {child_name}",
                    "type": child.get("type", "unknown"),
                    "backend": child.get("storage_backend") or "Buffer",
                    "detail": child.get("storage_detail") or "Buffer",
                    "required": "Yes" if child.get("not_null") else "No",
                }
            )

    return rows

# NEW - Extra 4: Data Distribution Summary
def _data_distribution(meta: dict | None) -> dict:
    """
    Returns field counts grouped by logical storage category.
    Does NOT reveal backend names - uses logical categories.
    """
    if not meta:
        return {}

    fields = meta.get("fields", {})
    distribution = {
        "High Frequency": 0,
        "Medium Frequency": 0,
        "Low Frequency": 0,
        "Buffer": 0,
    }
    total = 0

    for fname, fmeta in fields.items():
        if fmeta.get("level") != 0:
            continue
        total += 1
        freq = fmeta.get("frequency", 0)
        backend = fmeta.get("storage_backend", "Buffer")

        if backend == "Buffer":
            distribution["Buffer"] += 1
        elif freq >= 0.7:
            distribution["High Frequency"] += 1
        elif freq >= 0.4:
            distribution["Medium Frequency"] += 1
        else:
            distribution["Low Frequency"] += 1

    return {
        "counts": distribution,
        "total": total,
    }

def _safe_json_text(raw: str, fallback: str) -> str:
  """Return sanitized JSON text for UI echo; fallback when parsing fails."""
  try:
    parsed = loads_strict_json(raw)
  except Exception:
    return fallback
  return json.dumps(_strip_internal(parsed), indent=2, ensure_ascii=True)


def _parse_positive_int(raw: str, default: int) -> int:
  try:
    value = int(raw)
  except Exception:
    return default
  return value if value > 0 else default


def _reliability_group_map() -> dict[str, dict[str, Any]]:
  return {
    "A": {
      "title": "Failure Recovery",
      "tests": [
        ("Insert rollback leaves no residue", test_atomic_insert_mongo_fail_no_residue),
        ("Delete rollback restores prior SQL state", test_atomic_delete_mongo_fail_restores_sql),
        ("Update fallback restores prior snapshot", test_atomic_update_insert_fail_snapshot_restore),
        ("Rollback status flag contract", test_api_contract_rolled_back_flag),
      ],
    },
    "C": {
      "title": "Data Integrity",
      "tests": [
        ("Duplicate insert rejected", test_consistency_duplicate_insert_rejected),
        ("Unknown update data rejected", test_consistency_unknown_update_data_rejected),
        ("Unknown where-field rejected", test_consistency_unknown_where_rejected),
        ("Mixed-key bulk delete aborts", test_consistency_bulk_delete_mixed_keys_aborts_all),
      ],
    },
    "I": {
      "title": "Concurrent Safety",
      "tests": [
        ("Duplicate-insert race repeated", test_isolation_duplicate_insert_race_repeated),
        ("Update/delete race handling", test_isolation_update_delete_race),
        ("Parallel unique inserts", test_isolation_parallel_unique_inserts),
      ],
    },
    "D": {
      "title": "Persistence",
      "tests": [
        ("Data survives reader restart", test_durability_reopen_reader),
      ],
    },
  }


def _reliability_sections(group_map: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
  ordered = []
  for key in ("A", "C", "I", "D"):
    info = group_map[key]
    ordered.append(
      {
        "code": key,
        "title": info["title"],
        "tests": [name for name, _ in info["tests"]],
      }
    )
  return ordered


TEMPLATES = {
    "base.html": """
<!doctype html>
<html lang=\"en\">
<head>
  <meta charset=\"utf-8\" />
  <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\" />
  <title>{{ page_title }}</title>
  <style>
    :root {
      --text: #1f1f1f;
      --ok: #2e7d32;
      --bad: #c62828;
      --panel: #f5f5f5;
      --line: #d9d9d9;
      --link: #0f5e9c;
    }
    body {
      margin: 0;
      background: #ffffff;
      color: var(--text);
      font-family: -apple-system, BlinkMacSystemFont, \"Segoe UI\", Helvetica, Arial, sans-serif;
      line-height: 1.5;
    }
    .shell {
      max-width: 900px;
      margin: 0 auto;
      padding: 18px;
    }
    .nav {
      border-bottom: 1px solid var(--line);
      padding-bottom: 10px;
      margin-bottom: 16px;
      display: flex;
      align-items: center;
      gap: 12px;
      flex-wrap: wrap;
    }
    .nav a {
      color: var(--link);
      text-decoration: none;
      font-weight: 600;
    }
    .dev-toggle {
      margin-left: auto;
      display: inline-flex;
      align-items: center;
      gap: 6px;
      font-size: 0.92rem;
    }
    .dev-toggle input {
      width: auto;
      margin: 0;
    }
    .banner {
      border: 1px solid #ef9a9a;
      background: #ffebee;
      color: #8a1c1c;
      padding: 10px;
      margin-bottom: 14px;
    }
    .panel {
      border: 1px solid var(--line);
      padding: 12px;
      margin-bottom: 14px;
    }
    table {
      width: 100%;
      border-collapse: collapse;
      margin-top: 8px;
    }
    th, td {
      border: 1px solid var(--line);
      padding: 8px;
      text-align: left;
      vertical-align: top;
    }
    textarea, input[type=\"text\"] {
      width: 100%;
      box-sizing: border-box;
      border: 1px solid #bdbdbd;
      padding: 8px;
      font: inherit;
      margin-top: 4px;
      margin-bottom: 10px;
    }
    textarea {
      min-height: 130px;
      font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    }
    button {
      border: 1px solid #9e9e9e;
      background: #ffffff;
      padding: 8px 14px;
      cursor: pointer;
    }
    .status-success {
      color: var(--ok);
      font-weight: 700;
    }
    .status-failed {
      color: var(--bad);
      font-weight: 700;
    }
    pre.json {
      background: var(--panel);
      padding: 10px;
      border: 1px solid #e0e0e0;
      white-space: pre-wrap;
      word-break: break-word;
      font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    }
    .hint {
      font-size: 0.88rem;
      color: #666;
    }
    .scroll-table {
      overflow-x: auto;
      margin-top: 10px;
    }
  </style>
</head>
<body>
  <div class=\"shell\">
    <div class=\"nav\">
      <a href=\"/\">Home</a>
      <a href=\"/sessions\">Sessions</a>
      <a href=\"/query-history\">History</a>
      <a href=\"/entities\">Entities</a>
      <a href=\"/records\">Records</a>
      <a href=\"/query\">Query</a>
      <a href=\"/insert\">Insert</a>
      <a href=\"/update\">Update</a>
      <a href=\"/delete\">Delete</a>
      <a href=\"/routing-map\">Routing Map</a>
      <a href=\"/reliability-test\">Reliability Tests</a>
      <form method=\"post\" action=\"/developer-mode\" class=\"dev-toggle\">
        <input type=\"hidden\" name=\"next\" value=\"{{ current_path }}\" />
        <label>
          <input type=\"checkbox\" name=\"developer_mode\" value=\"1\" {% if developer_mode %}checked{% endif %} onchange=\"this.form.submit()\" />
          Developer mode
        </label>
      </form>
    </div>

    {% if schema_warning %}
      <div class=\"banner\">{{ schema_warning }}</div>
    {% endif %}

    {% block content %}{% endblock %}
  </div>
  <script src="https://cdn.socket.io/4.0.0/socket.io.min.js"></script>
  <script>
    const socket = io();
    socket.on('connect', () => console.log('SocketIO connected'));
    socket.on('connect_error', (err) => console.error('SocketIO connection error:', err));
    socket.on('dashboard_update', function() {
      console.log('Received dashboard_update event');
      location.reload();
    });
  </script>
</body>
</html>
""",
    "home.html": """
{% extends \"base.html\" %}
{% block content %}
  <h1>Hybrid Database &mdash; Logical Dashboard</h1>

  <div class=\"panel\">
    <h2>Session</h2>
    <table>
      <tr><th>Schema Status</th><td>{{ schema_status }}</td></tr>
      <tr><th>Total Records Ingested</th><td>{{ total_records }}</td></tr>
      <tr><th>Total Logical Fields</th><td>{{ total_fields }}</td></tr>
      <tr><th>System Ready</th><td>{{ system_ready }}</td></tr>
      <tr>
        <th>SQLite</th>
        <td class=\"{{ 'status-success' if schema_ready else 'status-failed' }}\">
          {{ '✅ Connected' if schema_ready else '❌ Not initialized' }}
        </td>
      </tr>
      <tr>
        <th>MongoDB</th>
        <td class=\"{{ 'status-success' if mongo_ok else 'status-failed' }}\">
          {{ '✅ Connected' if mongo_ok else '❌ Unavailable' }}
        </td>
      </tr>
    </table>
    {% if mongo_warning %}
      <p class=\"hint\" style=\"color:#c62828;\">Warning: Some data may be unavailable</p>
    {% endif %}
  </div>

  <div class=\"panel\">
    <h2>Query Statistics</h2>
    {% if total_queries == 0 %}
      <p class=\"hint\">No queries run yet. 
      Use the Query Runner to get started.</p>
    {% else %}
      <table>
        <tr><th>Total Queries Run</th><td>{{ total_queries }}</td></tr>
        <tr><th>Last Query At</th><td>{{ last_query_time }}</td></tr>
        <tr><th>Most Used Operation</th><td>{{ most_used_op }}</td></tr>
        <tr>
          <th>Success Rate</th>
          <td class=\"{{ 'status-success' if success_rate >= 80 else 'status-failed' }}\">
            {{ success_rate }}%
          </td>
        </tr>
      </table>
    {% endif %}
    <p class=\"hint\" style=\"margin-top:8px;\">
      <a href=\"/query-history\">View full query history →</a>
    {% if total_queries > 0 %}
      &nbsp;&nbsp;
      <a href=\"/sessions\">View session details →</a>
    {% endif %}
    </p>
  </div>


  <!-- NEW - Extra 4: Data Distribution Summary -->
  {% if distribution and distribution.total > 0 %}
  <div class=\"panel\">
    <h2>Field Distribution</h2>
    <p class=\"hint\">How {{ distribution.total }} logical fields are classified by access frequency</p>
    <table>
      {% for label, count in distribution.counts.items() %}
        <tr>
          <td style=\"width:160px;\"><strong>{{ label }}</strong></td>
          <td style=\"width:200px;\">
            <div style=\"background:#e0e0e0; border-radius:4px; height:16px; width:100%;\">
              <div style=\"
                background: {{ '#2e7d32' if loop.index == 1 else '#0f5e9c' if loop.index == 2 else '#f57c00' if loop.index == 3 else '#9e9e9e' }};
                border-radius:4px;
                height:16px;
                width:{{ ((count / distribution.total) * 100) | int }}%;
              \"></div>
            </div>
          </td>
          <td style=\"padding-left:8px;\">{{ count }} field{{ 's' if count != 1 else '' }}</td>
        </tr>
      {% endfor %}
    </table>
  </div>
  {% endif %}
{% endblock %}
""",
"entities.html": """
{% extends \"base.html\" %}
{% block content %}
  <h1>Logical Entities</h1>
  <p class=\"hint\">Schema overview — to view actual records, go to <a href=\"/records\">Records</a></p>
  <table>
    <tr>
      <th>Field Name</th>
      <th>Type</th>
      <th>Required</th>
      <th>Has Sub-fields</th>
    </tr>
    {% for row in entities %}
      <tr>
        <td>
          <strong>{{ row.field_name }}</strong>
          {% if row.children %}
            <ul>
              {% for child in row.children %}
                <li>{{ child.name }} ({{ child.type }})</li>
              {% endfor %}
            </ul>
          {% endif %}
        </td>
        <td>{{ row.type }}</td>
        <td>{{ row.required }}</td>
        <td>{{ row.has_children }}</td>
      </tr>
    {% endfor %}
  </table>
{% endblock %}
""",
    "records.html": """
{% extends \"base.html\" %}
{% block content %}
  <h1>All Records</h1>

  <div style=\"display:flex; gap:10px; align-items:center; margin-bottom:12px;\">
    <form method=\"get\" action=\"/records\" style=\"flex:1; display:flex; gap:8px;\">
      <input
        type=\"text\"
        name=\"search\"
        value=\"{{ search }}\"
        placeholder=\"Search all fields...\"
        style=\"flex:1; max-width:400px;\"
      />
      <button type=\"submit\">Search</button>
      {% if search %}
        <a href=\"/records?page=1\" style=\"color:var(--link);\">Clear</a>
      {% endif %}
    </form>

    <a href=\"/export/query/json\" style=\"color:var(--link);\">⬇ Export JSON</a>
    <a href=\"/export/entities/all/csv\" style=\"color:var(--link);\">⬇ Export CSV</a>
  </div>

  {% if error %}
    <div class=\"banner\">{{ error }}</div>
  {% else %}
    <p class=\"hint\">
      Showing {{ records|length }} of {{ total_count }} record(s) 
      — Page {{ page }} of {{ total_pages }}
    </p>

    {% if not records %}
      <p class=\"hint\">No records found.</p>
    {% else %}
      <div class=\"scroll-table\">
        <table id=\"records-table\">
          <tr>
            {% for col in columns %}
              <th>{{ col }}</th>
            {% endfor %}
            <th>Action</th>
          </tr>
          {% for rec in records %}
            <tr>
              {% for col in columns %}
                {% set value = rec.get(col) %}
                <td>
                  {% if value is none %}
                  {% elif value is mapping %}
                    { ... }
                  {% elif value is sequence and value is not string %}
                    {{ value | length }} items
                  {% else %}
                    {% if col == global_key %}
                      <a href=\"/records/inspect?key={{ value }}\" style=\"color:var(--link);\">
                        {{ value }}
                      </a>
                    {% else %}
                      {{ value }}
                    {% endif %}
                  {% endif %}
                </td>
              {% endfor %}
              <td>
                <a href=\"/records/inspect?key={{ rec.get(global_key) }}\" style=\"color:var(--link);\">
                  Inspect
                </a>
              </td>
            </tr>
          {% endfor %}
        </table>
      </div>

      <!-- Pagination -->
      <div style=\"display:flex; gap:12px; margin-top:12px; align-items:center;\">
        {% if has_prev %}
          <a href=\"/records?page={{ page - 1 }}{% if search %}&search={{ search }}{% endif %}\">← Previous</a>
        {% else %}
          <span style=\"color:#999;\">← Previous</span>
        {% endif %}

        <span class=\"hint\">Page {{ page }} / {{ total_pages }}</span>

        {% if has_next %}
          <a href=\"/records?page={{ page + 1 }}{% if search %}&search={{ search }}{% endif %}\">Next →</a>
        {% else %}
          <span style=\"color:#999;\">Next →</span>
        {% endif %}
      </div>
    {% endif %}
  {% endif %}
{% endblock %}
""",
    "query.html": """
{% extends \"base.html\" %}
{% block content %}
  <h1>Query Runner</h1>
  <form method=\"post\" enctype=\"application/x-www-form-urlencoded\">
    <fieldset {% if not schema_ready %}disabled{% endif %}>
      <label for=\"query_json\">JSON Query</label>
      <textarea id=\"query_json\" name=\"query_json\" placeholder='{"operation": "read", "fields": ["*"], "where": {"customer_id": 12345}}'>{{ query_json }}</textarea>
      <button type=\"submit\">Submit</button>
    </fieldset>
  </form>

  {% if message %}
    <p class=\"{{ 'status-success' if status == 'SUCCESS' else 'status-failed' }}\">{{ status }}: {{ message }}</p>
  {% endif %}

  {% if submitted_query %}
    <h2>Submitted Query</h2>
    <pre class=\"json\">{{ submitted_query }}</pre>
  {% endif %}

  {% if result_json %}
    <h2>Logical Result</h2>
    <pre class=\"json\">{{ result_json }}</pre>
  {% endif %}
{% endblock %}
""",
    "insert.html": """
{% extends \"base.html\" %}
{% block content %}
  <h1>Insert</h1>
  <form method=\"post\" enctype=\"application/x-www-form-urlencoded\">
    <fieldset {% if not schema_ready %}disabled{% endif %}>
      <label for=\"data_json\">Data JSON</label>
      <textarea id=\"data_json\" name=\"data_json\" placeholder='{"customer_id": 99999, "name": "Alice", "email": "alice@example.com"}'>{{ data_json }}</textarea>
      <button type=\"submit\">Submit</button>
    </fieldset>
  </form>

  {% if message %}
    <p class=\"{{ 'status-success' if status == 'SUCCESS' else 'status-failed' }}\">{{ status }}: {{ message }}</p>
  {% endif %}

  {% if developer_mode and routing_json %}
    <h2>Routing Details</h2>
    <pre class=\"json\">{{ routing_json }}</pre>
  {% elif routing_json %}
    <p class=\"hint\">Routing details hidden. Enable Developer mode to view.</p>
  {% endif %}
{% endblock %}
""",
    "update.html": """
{% extends \"base.html\" %}
{% block content %}
  <h1>Update</h1>
  <form method=\"post\" enctype=\"application/x-www-form-urlencoded\">
    <fieldset {% if not schema_ready %}disabled{% endif %}>
      <label for=\"entity\">Entity (optional)</label>
      <input id=\"entity\" type=\"text\" name=\"entity\" value=\"{{ entity }}\" placeholder=\"orders\" />

      <label for=\"where_json\">Where</label>
      <textarea id=\"where_json\" name=\"where_json\" placeholder='{"customer_id": 99999}'>{{ where_json }}</textarea>

      <label for=\"data_json\">Data</label>
      <textarea id=\"data_json\" name=\"data_json\" placeholder='{"name": "Alice Updated"}'>{{ data_json }}</textarea>

      <button type=\"submit\">Submit</button>
    </fieldset>
  </form>

  {% if message %}
    <p class=\"{{ 'status-success' if status == 'SUCCESS' else 'status-failed' }}\">{{ status }}: {{ message }}</p>
  {% endif %}

  {% if developer_mode and routing_json %}
    <h2>Routing Details</h2>
    <pre class=\"json\">{{ routing_json }}</pre>
  {% elif routing_json %}
    <p class=\"hint\">Routing details hidden. Enable Developer mode to view.</p>
  {% endif %}
{% endblock %}
""",
    "delete.html": """
{% extends \"base.html\" %}
{% block content %}
  <h1>Delete</h1>
  <form method=\"post\" enctype=\"application/x-www-form-urlencoded\">
    <fieldset {% if not schema_ready %}disabled{% endif %}>
      <label for=\"entity\">Entity (optional)</label>
      <input id=\"entity\" type=\"text\" name=\"entity\" value=\"{{ entity }}\" placeholder=\"orders\" />

      <label for=\"where_json\">Where</label>
      <textarea id=\"where_json\" name=\"where_json\" placeholder='{"customer_id": 99999}'>{{ where_json }}</textarea>

      <p class=\"hint\" style=\"color:#c62828;\">This action cannot be undone</p>
      <button type=\"submit\">Submit</button>
    </fieldset>
  </form>

  {% if message %}
    <p class=\"{{ 'status-success' if status == 'SUCCESS' else 'status-failed' }}\">{{ status }}: {{ message }}</p>
  {% endif %}
{% endblock %}
""",
    "reliability_test.html": """
{% extends "base.html" %}
{% block content %}
  <h1>Reliability Test Suite</h1>

  <div class="panel">
    <h2>Run Grouped Tests</h2>
    <form method="post" enctype="application/x-www-form-urlencoded">
      <fieldset {% if not schema_ready %}disabled{% endif %}>
        <label for="race_rounds">Race rounds (used by I tests)</label>
        <input id="race_rounds" type="text" name="race_rounds" value="{{ race_rounds }}" />

        <label for="parallel_inserts">Parallel inserts (used by I tests)</label>
        <input id="parallel_inserts" type="text" name="parallel_inserts" value="{{ parallel_inserts }}" />

        <label style="display:flex; align-items:center; gap:8px; margin-top:6px; margin-bottom:10px;">
          <input type="checkbox" name="stop_on_failure" value="1" {% if stop_on_failure %}checked{% endif %} />
          Stop after first failed test
        </label>

        <div style="margin-top:8px; display:flex; flex-wrap:wrap; gap:8px;">
          {% for section in reliability_sections %}
            <button type="submit" name="test_group" value="{{ section.code }}">Run {{ section.title }}</button>
          {% endfor %}
        </div>
      </fieldset>
    </form>
  </div>

  <div class="panel">
    <h2>Available Sections</h2>
    <table>
      <tr>
        <th>Category</th>
        <th>Tests</th>
      </tr>
      {% for section in reliability_sections %}
        <tr>
          <td><strong>{{ section.title }}</strong></td>
          <td>
            <ul style="margin:0; padding-left:18px;">
              {% for test_name in section.tests %}
                <li>{{ test_name }}</li>
              {% endfor %}
            </ul>
          </td>
        </tr>
      {% endfor %}
    </table>
  </div>

  {% if message %}
    <p class="{{ 'status-success' if status == 'SUCCESS' else 'status-failed' }}">{{ status }}: {{ message }}</p>
  {% endif %}

  {% if results %}
    <div class="panel">
      <h2>Latest Run: {{ selected_group }} - {{ selected_group_title }}</h2>
      <table>
        <tr>
          <th>Test</th>
          <th>Status</th>
          <th>Details</th>
        </tr>
        {% for row in results %}
          <tr>
            <td>{{ row.name }}</td>
            <td class="{{ 'status-success' if row.status == 'PASS' else 'status-failed' }}">{{ row.status }}</td>
            <td>{{ row.detail }}</td>
          </tr>
        {% endfor %}
      </table>
    </div>
  {% endif %}
{% endblock %}
""",
    "routing_map.html": """
{% extends \"base.html\" %}
{% block content %}
  <h1>Entity Routing Map</h1>
  {% if not schema_ready %}
    <p class=\"hint\">Schema not ready yet.</p>
  {% elif not developer_mode %}
    <p class=\"hint\">Routing details hidden. Enable Developer mode to view where entities are stored.</p>
  {% else %}
    <table>
      <tr>
        <th>Entity / Field</th>
        <th>Type</th>
        <th>Required</th>
        <th>Backend</th>
        <th>Storage Detail</th>
      </tr>
      {% for row in routing_rows %}
        <tr>
          <td>{{ row.name }}</td>
          <td>{{ row.type }}</td>
          <td>{{ row.required }}</td>
          <td>{{ row.backend }}</td>
          <td>{{ row.detail }}</td>
        </tr>
      {% endfor %}
    </table>
  {% endif %}
{% endblock %}
""",
    "sessions.html": """
{% extends \"base.html\" %}
{% block content %}
  <h1>Active Sessions</h1>
  <!-- NEW - Extra 1: Auto Refresh -->
  <div class=\"panel\">
    <h2>Current Session</h2>
    {% if session_data %}
      <table>
        <tr><th>Session ID</th><td>{{ session_data.session_id }}</td></tr>
        <tr><th>Started At</th><td>{{ session_data.started_at }}</td></tr>
        <tr><th>Last Active</th><td>{{ session_data.last_active }}</td></tr>
        <tr><th>Queries This Session</th><td>{{ session_data.query_count }}</td></tr>
      </table>
    {% else %}
      <p class=\"hint\">No active session found.</p>
    {% endif %}
  </div>
  <div class=\"panel\">
    <h2>System Status</h2>
    <table>
      <tr><th>Schema Status</th><td>{{ schema_status }}</td></tr>
      <tr>
        <th>MongoDB</th>
        <td class=\"{{ 'status-success' if mongo_status else 'status-failed' }}\">
          {{ 'Connected \u2705' if mongo_status else 'Unavailable \u274c' }}
        </td>
      </tr>
      <tr>
        <th>SQLite</th>
        <td class=\"{{ 'status-success' if schema_ready else 'status-failed' }}\">
          {{ 'Connected \u2705' if schema_ready else 'Not initialized \u274c' }}
        </td>
      </tr>
      <tr><th>MongoDB Buffer</th><td>{{ buffer_count }}</td></tr>
      <tr><th>Staging Buffer</th><td>{{ staging_count }}</td></tr>
    </table>
  </div>
  <div class=\"panel\">
    <h2>Recent Activity</h2>
    {% if recent_queries %}
      <table>
        <tr>
          <th>Time</th>
          <th>Operation</th>
          <th>Status</th>
          <th>Duration (ms)</th>
        </tr>
        {% for query in recent_queries %}
          <tr>
            <td>{{ query.timestamp }}</td>
            <td>{{ query.operation | upper }}</td>
            <td class=\"{{ 'status-success' if query.status == 'SUCCESS' else 'status-failed' }}\">
              {{ query.status }}
            </td>
            <td>{{ query.duration_ms | round(1) }}</td>
          </tr>
        {% endfor %}
      </table>
    {% else %}
      <p class=\"hint\">No queries recorded yet.</p>
    {% endif %}
    <p><a href=\"/query-history\">View full query history \u2192</a></p>
  </div>
{% endblock %}
""",
    "query_history.html": """
{% extends \"base.html\" %}
{% block content %}
  <h1>Query Execution History</h1>
  <p class=\"hint\">Showing {{ total_count }} recorded operations</p>
  {% if not history %}
    <p class=\"hint\">No queries have been recorded yet. 
    Run a query from the Query Runner page.</p>
  {% else %}
    <div class=\"scroll-table\">
      <table>
        <tr>
          <th>#</th>
          <th>Timestamp</th>
          <th>Session</th>
          <th>IP</th>
          <th>Operation</th>
          <th>Status</th>
          <th>Duration (ms)</th>
          <th>Results</th>
          <th>Message</th>
          <th>Action</th>  <!-- NEW - Extra 5 -->
        </tr>
        <tbody id="history-tbody">
        {% for entry in history %}
          <tr>
            <td>{{ entry.id }}</td>
            <td>{{ entry.timestamp }}</td>
            <td>{{ entry.session_id[:8] if entry.session_id else '-' }}</td>
            <td>{{ entry.ip_address or '-' }}</td>
            <td>{{ entry.operation | upper }}</td>
            <td class=\"{{ 'status-success' if entry.status == 'SUCCESS' else 'status-failed' }}\">
              {{ entry.status }}
            </td>
            <td>{{ entry.duration_ms | round(1) }}</td>
            <td>{{ entry.result_count }}</td>
            <td>{{ entry.message[:60] }}{% if entry.message|length > 60 %}...{% endif %}</td>
            <!-- NEW - Extra 5: Replay Button -->
            <td>
              {% if entry.operation == 'read' %}
                <a href=\"/query?replay={{ entry.id }}\" style=\"color:var(--link);\">Re-run</a>
              {% endif %}
            </td>
          </tr>
        {% endfor %}
        </tbody>
      </table>
    </div>
    <form method=\"post\" action=\"/query-history/clear\" style=\"margin-top:12px;\">
      <button type=\"submit\">Clear History</button>
      <span class=\"hint\" style=\"margin-left:8px;\">
        This only clears the history log, not your data
      </span>
    </form>
  {% endif %}
  <script>
    const historySocket = io();
    historySocket.on('connect', () => console.log('History page SocketIO connected'));
    historySocket.on('connect_error', (err) => console.error('History page SocketIO connection error:', err));

    const updateHistoryTable = (data) => {
      const tbody = document.getElementById('history-tbody');
      tbody.innerHTML = data.history.map(entry => `
            <tr>
              <td>${entry.id}</td>
              <td>${entry.timestamp}</td>
              <td>${entry.session_id ? entry.session_id.substring(0,8) : '-'}</td>
              <td>${entry.ip_address || '-'}</td>
              <td>${entry.operation.toUpperCase()}</td>
              <td class="${entry.status === 'SUCCESS' ? 'status-success' : 'status-failed'}">${entry.status}</td>
              <td>${entry.duration_ms.toFixed(1)}</td>
              <td>${entry.result_count}</td>
              <td>${entry.message.length > 60 ? entry.message.substring(0,60) + '...' : entry.message}</td>
              <td>${entry.operation === 'read' ? '<a href="/query?replay=' + entry.id + '" style="color:var(--link);">Re-run</a>' : ''}</td>
            </tr>
          `).join('');
      document.querySelector('.hint').textContent = `Showing ${data.total_count} recorded operations`;
    };

    const fetchHistory = () => {
      fetch('/api/history')
        .then(response => response.json())
        .then(updateHistoryTable)
        .catch(err => console.error('History fetch failed:', err));
    };

    historySocket.on('dashboard_update', function() {
      console.log('History page received dashboard_update event');
      fetchHistory();
    });

    setInterval(fetchHistory, 5000);
  </script>
{% endblock %}
""",
    "field_inspector.html": """
{% extends \"base.html\" %}
{% block content %}
  <h1>Field Inspector</h1>
  <p class=\"hint\">Record: {{ global_key }} = {{ key_value }}</p>
  <p><a href=\"/records\">← Back to Records</a></p>
  {% if error or not field_rows %}
    <div class=\"banner\">{{ error if error else 'Record not found.' }}</div>
  {% else %}
    <table>
      <tr>
        <th>Field Name</th>
        <th>Value</th>
        <th>Value Type</th>
      </tr>
      {% for row in field_rows %}
        <tr>
          <td><strong>{{ row.field }}</strong></td>
          <td>
            {% if row.value is none %}
              <em>null</em>
            {% elif row.value is mapping %}
              <table style=\"width:auto; border:none; margin:0;\">
                {% for k, v in row.value.items() %}
                  <tr>
                    <td style=\"border:none; padding:2px 8px 2px 0; font-weight:600;\">{{ k }}</td>
                    <td style=\"border:none; padding:2px 0;\">{{ v }}</td>
                  </tr>
                {% endfor %}
              </table>
            {% elif row.value is sequence and row.value is not string %}
              {% if row.value | length == 0 %}
                <em>empty</em>
              {% else %}
                {% for item in row.value %}
                  {% if item is mapping %}
                    <div style=\"border:1px solid #e0e0e0; padding:6px; margin-bottom:4px; background:#fafafa;\">
                      {% for k, v in item.items() %}
                        <span style=\"margin-right:12px;\">
                          <strong>{{ k }}</strong>: {{ v }}
                        </span>
                      {% endfor %}
                    </div>
                  {% else %}
                    <div>{{ item }}</div>
                  {% endif %}
                {% endfor %}
              {% endif %}
            {% else %}
              {{ row.value | string | truncate(80) }}
            {% endif %}
          </td>
          <td class=\"hint\">{{ row.value_type }}</td>
        </tr>
      {% endfor %}
    </table>
  {% endif %}
{% endblock %}
""",
}

setattr(app, "jinja_loader", DictLoader(TEMPLATES))


# UPDATED - Extra 3 & 4: Enhanced home() with health and distribution
@app.get("/")
def home():
    start_session(_client_session_id())
    ctx = _base_context()
    mongo_down = _mongo_unreachable()
    
    # Query statistics
    history = get_history(limit=200)
    total_queries = len(history)
    last_query_time = history[0].get("timestamp", "Never") if history else "Never"

    from collections import Counter
    op_counts = Counter(e.get("operation", "") for e in history)
    most_used = op_counts.most_common(1)[0][0].upper() if op_counts else "N/A"
    successes = sum(1 for e in history if e.get("status") == "SUCCESS")
    success_rate = round((successes / total_queries) * 100, 1) if total_queries > 0 else 0.0

    # NEW - System health metrics
    buf_count = _buf_count()
    stg_count = _staging_count()
    
    # NEW - Data distribution
    distribution = _data_distribution(ctx.get("meta"))

    ctx.update({
        "page_title": "Hybrid Database - Logical Dashboard",
        "mongo_warning": mongo_down,
        "mongo_ok": not mongo_down,
        "total_queries": total_queries,
        "last_query_time": last_query_time,
        "most_used_op": most_used,
        "success_rate": success_rate,
        "buffer_count": buf_count,
        "staging_count": stg_count,
        "distribution": distribution,
    })
    return render_template("home.html", **ctx)


@app.post("/developer-mode")
def set_developer_mode():
    next_path = request.form.get("next", "/")
    enabled = request.form.get("developer_mode") == "1"
    response = redirect(next_path if next_path.startswith("/") else "/")
    response.set_cookie("developer_mode", "1" if enabled else "0", max_age=60 * 60 * 24 * 30)
    return response


@app.get("/entities")
def entities():
    ctx = _base_context()

    ctx.update(
        {
            "page_title": "Logical Entities",
            "entities": _logical_entities(ctx["meta"]),
        }
    )
    return render_template("entities.html", **ctx)


@app.get("/routing-map")
def routing_map_page():
    ctx = _base_context()
    view = {
        "page_title": "Entity Routing Map",
        "routing_rows": _routing_map_rows(ctx.get("meta")),
    }
    return render_template("routing_map.html", **ctx, **view)


# UPDATED - Extra 5: Query replay handler
@app.route("/query", methods=["GET", "POST"])
def query_page():
    ctx = _base_context()

    default_query = '{"operation": "read", "fields": ["*"], "where": {"customer_id": 12345}}'
    
    # NEW - Extra 5: Handle replay from history
    replay_id = request.args.get("replay", "").strip()
    if replay_id:
        try:
            all_history = get_history(limit=200)
            match = next((e for e in all_history if str(e.get("id")) == replay_id), None)
            if match and match.get("query_payload"):
                default_query = json.dumps(match["query_payload"], indent=2)
        except Exception:
            pass

    view = {
        "page_title": "Query Runner",
        "query_json": default_query,
        "status": "",
        "message": "",
        "submitted_query": "",
        "result_json": "",
    }

    if request.method == "POST" and ctx["meta"]:
        raw = request.form.get("query_json", "").strip()
        view["query_json"] = _safe_json_text(raw, default_query)
        try:
            query = loads_strict_json(raw)
        except ValueError as exc:
            view["status"] = "FAILED"
            view["message"] = str(exc)
            return render_template("query.html", **ctx, **view)

        safe_query = _strip_internal(query)
        view["submitted_query"] = json.dumps(safe_query, indent=2, ensure_ascii=True)

        try:
            start_time = time.time()
            results = execute_read(query, ctx["meta"])
            duration_ms = (time.time() - start_time) * 1000
            safe_results  = _strip_internal(results)
            if not safe_results:
                view["status"] = "SUCCESS"
                view["message"] = "No records found"
                view["result_json"] = "[]"
                try:
                    log_query("read", "SUCCESS", "No records found", duration_ms, _strip_internal(query), 0, _client_session_id(), request.remote_addr)
                    update_session_activity(_client_session_id())
                except Exception:
                    pass
                socketio.emit("dashboard_update")
            else:
                view["status"] = "SUCCESS"
                view["message"] = "Query executed"
                view["result_json"] = json.dumps(safe_results, indent=2, ensure_ascii=True)
                try:
                    log_query("read", "SUCCESS", "Query executed", duration_ms, _strip_internal(query), len(safe_results) if isinstance(safe_results, list) else 1, _client_session_id(), request.remote_addr)
                    update_session_activity(_client_session_id())
                except Exception:
                    pass
                socketio.emit("dashboard_update")
    
        except Exception:
            view["status"] = "FAILED"
            view["message"] = "Operation failed. Please verify input and backend availability."
            try:
                log_query("read", "FAILED", view["message"], 0, _strip_internal(query), 0, _client_session_id(), request.remote_addr)
                update_session_activity(_client_session_id())
            except Exception:
                pass
            socketio.emit("dashboard_update")

    return render_template("query.html", **ctx, **view)

@app.get("/records/inspect")
def records_field_inspector():
    """
    Inspect a single record from the unified records view.
    """
    ctx = _base_context()
    error = ""
    field_rows = []
    key_value = request.args.get("key", "").strip()
    global_key = ""

    if not ctx["meta"]:
        error = "Schema not registered."
    elif not key_value:
        error = "No record key provided."
    else:
        meta = ctx["meta"]
        global_key = meta.get("global_key", "id")
        try:
            key_cast = int(key_value)
        except ValueError:
            key_cast = key_value
        try:
            query = {
                "operation": "read",
                "fields": ["*"],
                "where": {global_key: key_cast},
            }
            results = execute_read(query, meta)
            cleaned = _strip_internal(results)
            if isinstance(cleaned, list) and cleaned:
                record = cleaned[0]
                field_rows = sorted(
                    [
                        {
                            "field": k,
                            "value": v,
                            "value_type": type(v).__name__,
                        }
                        for k, v in record.items()
                    ],
                    key=lambda x: x["field"],
                )
        except Exception:
            error = "Failed to retrieve record."

    ctx.update({
        "page_title": f"Record Inspector",
        "key_value": key_value,
        "global_key": global_key,
        "field_rows": field_rows,
        "error": error,
    })
    return render_template("field_inspector.html", **ctx)

@app.route("/insert", methods=["GET", "POST"])
def insert_page():
    ctx = _base_context()

    view = {
        "page_title": "Insert",
        "data_json": '{"customer_id": 99999, "name": "Alice", "email": "alice@example.com"}',
        "status": "",
        "message": "",
        "routing_json": "",
    }

    if request.method == "POST" and ctx["meta"]:
        raw_data = request.form.get("data_json", "").strip()
        view["data_json"] = _safe_json_text(raw_data, view["data_json"])

        try:
            data = loads_strict_json(raw_data)
        except ValueError as exc:
            view["status"] = "FAILED"
            view["message"] = str(exc)
            return render_template("insert.html", **ctx, **view)

        query = {"operation": "insert", "data": data}
        start_time = time.time()
        result = tc.execute(query)
        duration_ms = (time.time() - start_time) * 1000
        if result["success"]:
            view["status"] = "SUCCESS"
            view["message"] = "Insert completed"
            routing = (result.get("data") or {}).get("routing")
            if routing:
                view["routing_json"] = json.dumps(_strip_internal(routing), indent=2, ensure_ascii=True)
        else:
            view["status"] = "FAILED"
            msg = result.get("message", "Operation failed.")
            if result.get("rolled_back"):
                msg += " (transaction was rolled back)"
            view["message"] = msg

        try:
            log_query("insert", view["status"], view["message"], duration_ms,
                      _strip_internal({"data": data}), 1 if result["success"] else 0, _client_session_id(), request.remote_addr)
            update_session_activity(_client_session_id())
        except Exception:
            pass
        socketio.emit("dashboard_update")

    return render_template("insert.html", **ctx, **view)


@app.route("/update", methods=["GET", "POST"])
def update_page():
    ctx = _base_context()

    view = {
        "page_title": "Update",
        "entity": "",
        "where_json": '{"customer_id": 99999}',
        "data_json": '{"name": "Alice Updated"}',
        "status": "",
        "message": "",
        "routing_json": "",
    }

    if request.method == "POST" and ctx["meta"]:
        entity = request.form.get("entity", "").strip()
        raw_where = request.form.get("where_json", "").strip()
        raw_data = request.form.get("data_json", "").strip()

        if entity:
            fmeta = (ctx["meta"].get("fields", {}) if ctx.get("meta") else {}).get(entity)
            if not fmeta or fmeta.get("type") not in ("array", "object"):
                entity = ""

        view["entity"] = entity
        view["where_json"] = _safe_json_text(raw_where, view["where_json"])
        view["data_json"] = _safe_json_text(raw_data, view["data_json"])

        try:
            where = loads_strict_json(raw_where)
            data = loads_strict_json(raw_data)
        except ValueError as exc:
            view["status"] = "FAILED"
            view["message"] = str(exc)
            return render_template("update.html", **ctx, **view)

        query = {"operation": "update", "where": where, "data": data}
        if entity:
            query["entity"] = entity

        start_time = time.time()
        result = tc.execute(query)
        duration_ms = (time.time() - start_time) * 1000

        if result["success"]:
            view["status"] = "SUCCESS"
            view["message"] = "Update completed"
            routing = (result.get("data") or {}).get("routing")
            if routing:
                view["routing_json"] = json.dumps(_strip_internal(routing), indent=2, ensure_ascii=True)
        else:
            view["status"] = "FAILED"
            msg = result.get("message", "Operation failed.")
            if result.get("rolled_back"):
                msg += " (transaction was rolled back)"
            view["message"] = msg

        try:
            log_query("update", view["status"], view["message"], duration_ms,
                      _strip_internal({"where": where, "data": data}), 1 if result["success"] else 0, _client_session_id(), request.remote_addr)
            update_session_activity(_client_session_id())
        except Exception:
            pass
        socketio.emit("dashboard_update")

    return render_template("update.html", **ctx, **view)


@app.route("/delete", methods=["GET", "POST"])
def delete_page():
    ctx = _base_context()

    view = {
        "page_title": "Delete",
        "entity": "",
        "where_json": '{"customer_id": 99999}',
        "status": "",
        "message": "",
    }

    if request.method == "POST" and ctx["meta"]:
        entity = request.form.get("entity", "").strip()
        raw_where = request.form.get("where_json", "").strip()

        view["entity"] = entity
        view["where_json"] = _safe_json_text(raw_where, view["where_json"])

        try:
            where = loads_strict_json(raw_where)
        except ValueError as exc:
            view["status"] = "FAILED"
            view["message"] = str(exc)
            return render_template("delete.html", **ctx, **view)

        query = {"operation": "delete", "where": where}
        if entity:
            query["entity"] = entity

        start_time = time.time()
        result = tc.execute(query)
        duration_ms = (time.time() - start_time) * 1000

        if result["success"]:
            view["status"] = "SUCCESS"
            view["message"] = "Delete completed"
        else:
            view["status"] = "FAILED"
            msg = result.get("message", "Operation failed.")
            if result.get("rolled_back"):
                msg += " (transaction was rolled back)"
            view["message"] = msg

        try:
            log_query("delete", view["status"], view["message"], duration_ms,
                      _strip_internal({"where": where}), 1 if result["success"] else 0, _client_session_id(), request.remote_addr)
            update_session_activity(_client_session_id())
        except Exception:
            pass
        socketio.emit("dashboard_update")

    return render_template("delete.html", **ctx, **view)


@app.route("/reliability-test", methods=["GET", "POST"])
def reliability_test_page():
    ctx = _base_context()
    group_map = _reliability_group_map()

    view = {
        "page_title": "Reliability Tests",
        "reliability_sections": _reliability_sections(group_map),
        "race_rounds": "4",
        "parallel_inserts": "8",
        "stop_on_failure": True,
        "selected_group": "",
        "selected_group_title": "",
        "results": [],
        "status": "",
        "message": "",
    }

    if request.method == "POST":
      if not ctx["meta"]:
        view["status"] = "FAILED"
        view["message"] = "Metadata is missing or invalid JSON. Re-run schema registration/ingestion."
        return render_template("reliability_test.html", **ctx, **view)

      selected_group = str(request.form.get("test_group", "A")).upper()
      race_rounds_raw = request.form.get("race_rounds", "4").strip()
      parallel_inserts_raw = request.form.get("parallel_inserts", "8").strip()
      stop_on_failure = request.form.get("stop_on_failure") == "1"

      race_rounds = _parse_positive_int(race_rounds_raw, 4)
      parallel_inserts = _parse_positive_int(parallel_inserts_raw, 8)

      view["race_rounds"] = str(race_rounds)
      view["parallel_inserts"] = str(parallel_inserts)
      view["stop_on_failure"] = stop_on_failure

      if selected_group not in group_map:
        view["status"] = "FAILED"
        view["message"] = "Unknown test group selected. Use one of the listed categories."
        return render_template("reliability_test.html", **ctx, **view)

      view["selected_group"] = selected_group
      view["selected_group_title"] = group_map[selected_group]["title"]

      global_key = ctx["meta"].get("global_key") if ctx.get("meta") else None
      if not global_key:
        view["status"] = "FAILED"
        view["message"] = "Metadata missing global_key."
        return render_template("reliability_test.html", **ctx, **view)

      runner_probe = TransactionCoordinator()
      sql_ok, mongo_ok = runner_probe._check_backends()
      if not (sql_ok and mongo_ok):
        view["status"] = "FAILED"
        view["message"] = (
          "Backends unavailable for reliability tests "
          f"(sql_available={sql_ok}, mongo_available={mongo_ok})."
        )
        return render_template("reliability_test.html", **ctx, **view)

      opts = SimpleNamespace(race_rounds=race_rounds, parallel_inserts=parallel_inserts)
      tests = group_map[selected_group]["tests"]
      failures = 0
      stopped_early = False

      for test_name, test_fn in tests:
        try:
          runner = TransactionCoordinator()
          test_fn(runner, global_key, opts)
          view["results"].append({"name": test_name, "status": "PASS", "detail": "OK"})
        except Exception as exc:
          failures += 1
          view["results"].append({"name": test_name, "status": "FAIL", "detail": str(exc)})
          if stop_on_failure:
            stopped_early = True
            break

      executed = len(view["results"])
      passed = executed - failures
      if failures == 0:
        view["status"] = "SUCCESS"
        view["message"] = f"{view['selected_group_title']} tests passed ({passed}/{executed})."
      else:
        view["status"] = "FAILED"
        if stopped_early:
          view["message"] = (
            f"{view['selected_group_title']} tests stopped after first failure "
            f"({passed}/{executed} passed)."
          )
        else:
          view["message"] = f"{view['selected_group_title']} tests failed ({passed}/{executed} passed)."

    return render_template("reliability_test.html", **ctx, **view)


# UPDATED - Extra 2: Active users in sessions
@app.get("/sessions")
def sessions_page():
    client_id = _client_session_id()
    start_session(client_id)
    session_data = get_session(client_id)
    recent_queries = get_history(limit=5)
    mongo_status = not _mongo_unreachable()
    buf_count = _buf_count()
    stg_count = _staging_count()
    ctx = _base_context()
    ctx.update({
        "page_title": "Active Sessions",
        "session_data": session_data,
        "recent_queries": recent_queries,
        "mongo_status": mongo_status,
        "buffer_count": buf_count,
        "staging_count": stg_count,
    })
    return render_template("sessions.html", **ctx)


@app.get("/query-history")
def query_history_page():
    history = get_history(limit=100)
    ctx = _base_context()
    ctx.update({
        "page_title": "Query History",
        "history": history,
        "total_count": len(history),
    })
    return render_template("query_history.html", **ctx)


@app.get("/api/history")
def api_history():
    history = get_history(limit=100)
    return {"history": history, "total_count": len(history)}


@app.post("/query-history/clear")
def clear_query_history():
    clear_history()
    return redirect("/query-history")


# NEW - Extra 7: Export CSV Route
@app.get("/export/entities/<entity_name>/csv")
def export_entity_csv(entity_name: str):
    import csv
    import io

    ctx = _base_context()
    if not ctx["meta"]:
        return "Schema not registered", 400

    meta = ctx["meta"]
    try:
        query = {"operation": "read", "fields": ["*"], "where": {}}
        raw_results = execute_read(query, meta)
        cleaned = _strip_internal(raw_results)
        if not isinstance(cleaned, list) or not cleaned:
            return "No data found", 404

        records = [r for r in cleaned if isinstance(r, dict)]

        # Get all keys
        key_union = set()
        for rec in records:
            key_union.update(rec.keys())
        global_key = meta.get("global_key", "")
        fieldnames = (
            [global_key] if global_key in key_union else []
        ) + sorted(k for k in key_union if k != global_key)

        output = io.StringIO()
        writer = csv.DictWriter(
            output,
            fieldnames=fieldnames,
            extrasaction="ignore"
        )
        writer.writeheader()
        for rec in records:
            # Flatten arrays/dicts to string for CSV
            flat = {}
            for k in fieldnames:
                v = rec.get(k)
                if isinstance(v, (list, dict)):
                    flat[k] = json.dumps(v)
                else:
                    flat[k] = v
            writer.writerow(flat)

        output.seek(0)
        return Response(
            output.getvalue(),
            mimetype="text/csv",
            headers={
                "Content-Disposition": f"attachment; filename={entity_name}.csv"
            }
        )
    except Exception as e:
        return f"Export failed: {e}", 500


# NEW - Extra 7: Export JSON Route
@app.get("/export/query/json")
def export_query_json():
    ctx = _base_context()
    if not ctx["meta"]:
        return "Schema not registered", 400

    try:
        query = {"operation": "read", "fields": ["*"], "where": {}}
        raw_results = execute_read(query, ctx["meta"])
        cleaned = _strip_internal(raw_results)
        return Response(
            json.dumps(cleaned, indent=2, ensure_ascii=True),
            mimetype="application/json",
            headers={
                "Content-Disposition": "attachment; filename=query_results.json"
            }
        )
    except Exception as e:
        return f"Export failed: {e}", 500

@app.get("/records")
def records_page():
    """
    Unified records browser: all records across entities, with search + pagination.
    """
    ctx = _base_context()
    if not ctx["meta"]:
        return render_template("records.html", **ctx, error="Schema not registered.")

    meta = ctx["meta"]
    global_key = meta.get("global_key", "id")

    # Pagination params
    try:
        page = int(request.args.get("page", 1))
    except ValueError:
        page = 1
    per_page = 25  # You can tune this
    offset = (page - 1) * per_page

    # Search param
    search = (request.args.get("search", "") or "").strip().lower()

    try:
        # Read all records (you can optimize later with backend paging if available)
        query = {"operation": "read", "fields": ["*"], "where": {}}
        raw_results = execute_read(query, meta)
        cleaned = _strip_internal(raw_results)
        records_all = [r for r in cleaned if isinstance(r, dict)] if isinstance(cleaned, list) else []

        # Build column list (union of all keys across records)
        key_union = set()
        for rec in records_all:
            key_union.update(rec.keys())
        columns = (
            [global_key] if global_key in key_union else []
        ) + sorted(k for k in key_union if k != global_key)

        # Apply search (client-side logic but we filter server-side here for simplicity)
        if search:
            filtered = []
            for rec in records_all:
                text_blob = " ".join(str(v) for v in rec.values()).lower()
                if search in text_blob:
                    filtered.append(rec)
            records_all = filtered

        total_count = len(records_all)
        total_pages = max(1, (total_count + per_page - 1) // per_page)

        # Slice for current page
        records_page = records_all[offset : offset + per_page]

        ctx.update({
            "page_title": "All Records",
            "records": records_page,
            "columns": columns,
            "global_key": global_key,
            "search": search,
            "page": page,
            "per_page": per_page,
            "total_count": total_count,
            "total_pages": total_pages,
            "has_prev": page > 1,
            "has_next": page < total_pages,
        })
        return render_template("records.html", **ctx)

    except Exception as e:
        ctx.update({"error": f"Failed to load records: {e}"})
        return render_template("records.html", **ctx)

if __name__ == "__main__":
    print("Dashboard running at http://localhost:5001")
    print("(Keep main.py running for CRUD backend — or use standalone mode)")
    socketio.run(app, host="0.0.0.0", port=5001, debug=False)