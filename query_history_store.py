import json
import os
import uuid
from datetime import datetime, timedelta

HISTORY_FILE = "query_history.json"
SESSION_FILE = "session_store.json"

# Helper function to get current UTC time as ISO format
def _current_utc_time():
    return datetime.utcnow().isoformat()

# 1. Log a query
def log_query(operation: str, status: str, message: str, duration_ms: float, query_payload: dict, result_count: int) -> None:
    try:
        # Load existing history
        if os.path.exists(HISTORY_FILE):
            with open(HISTORY_FILE, "r", encoding="utf-8") as f:
                history = json.load(f)
        else:
            history = []

        # Prepare new record
        record = {
            "id": len(history) + 1,
            "operation": operation,
            "status": status,
            "message": message,
            "duration_ms": duration_ms,
            "query_payload": {k: v for k, v in query_payload.items() if not k.startswith("_")},
            "result_count": result_count,
            "timestamp": _current_utc_time(),
        }

        # Append and trim to last 200 entries
        history.append(record)
        if len(history) > 200:
            history = history[-200:]

        # Save back to file
        with open(HISTORY_FILE, "w", encoding="utf-8") as f:
            json.dump(history, f, indent=2)
    except Exception as e:
        print(f"Error logging query: {e}")

# 2. Get history
def get_history(limit: int = 50) -> list[dict]:
    try:
        if not os.path.exists(HISTORY_FILE):
            return []
        with open(HISTORY_FILE, "r", encoding="utf-8") as f:
            history = json.load(f)
        return history[-limit:][::-1]  # Return newest first
    except Exception as e:
        print(f"Error retrieving history: {e}")
        return []

# 3. Clear history
def clear_history() -> int:
    try:
        if not os.path.exists(HISTORY_FILE):
            return 0
        with open(HISTORY_FILE, "r", encoding="utf-8") as f:
            history = json.load(f)
        count = len(history)
        os.remove(HISTORY_FILE)
        return count
    except Exception as e:
        print(f"Error clearing history: {e}")
        return 0

# 4. Start a session
def start_session() -> dict:
    try:
        now = datetime.utcnow()
        if os.path.exists(SESSION_FILE):
            with open(SESSION_FILE, "r", encoding="utf-8") as f:
                session = json.load(f)
            started_at = datetime.fromisoformat(session["started_at"])
            if now - started_at < timedelta(hours=2):
                session["last_active"] = _current_utc_time()
                with open(SESSION_FILE, "w", encoding="utf-8") as f:
                    json.dump(session, f, indent=2)
                return session

        # Create new session
        session = {
            "session_id": str(uuid.uuid4()),
            "started_at": _current_utc_time(),
            "last_active": _current_utc_time(),
            "query_count": 0,
        }
        with open(SESSION_FILE, "w", encoding="utf-8") as f:
            json.dump(session, f, indent=2)
        return session
    except Exception as e:
        print(f"Error starting session: {e}")
        return {}

# 5. Get session
def get_session() -> dict | None:
    try:
        if not os.path.exists(SESSION_FILE):
            return None
        with open(SESSION_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        print(f"Error retrieving session: {e}")
        return None

# 6. Update session activity
def update_session_activity() -> None:
    try:
        if not os.path.exists(SESSION_FILE):
            return
        with open(SESSION_FILE, "r", encoding="utf-8") as f:
            session = json.load(f)
        session["last_active"] = _current_utc_time()
        session["query_count"] += 1
        with open(SESSION_FILE, "w", encoding="utf-8") as f:
            json.dump(session, f, indent=2)
    except Exception as e:
        print(f"Error updating session activity: {e}")

def get_active_user_count(active_window_minutes: int = 5) -> int:
    """
    Returns 1 if there has been any activity in the last 
    active_window_minutes, otherwise 0.
    Since this is a single-user localhost dashboard, max is 1.
    """
    try:
        session = get_session()
        if not session:
            return 0
        last_active_str = session.get("last_active", "")
        if not last_active_str:
            return 0
        last_active = datetime.fromisoformat(last_active_str)
        diff = datetime.utcnow() - last_active
        if diff.total_seconds() <= active_window_minutes * 60:
            return 1
        return 0
    except Exception:
        return 0


def get_request_count_last_n_minutes(minutes: int = 5) -> int:
    """
    Returns number of queries executed in last N minutes.
    Uses query history timestamps.
    """
    try:
        history = get_history(limit=200)
        if not history:
            return 0
        cutoff = datetime.utcnow()
        count = 0
        for entry in history:
            try:
                ts = datetime.fromisoformat(entry.get("timestamp", ""))
                diff = cutoff - ts
                if diff.total_seconds() <= minutes * 60:
                    count += 1
            except Exception:
                continue
        return count
    except Exception:
        return 0
