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
def log_query(operation: str, status: str, message: str, duration_ms: float, query_payload: dict, result_count: int, session_id: str = "", ip_address: str = "") -> None:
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
            "session_id": session_id,
            "ip_address": ip_address,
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

def _load_sessions() -> dict:
    try:
        if not os.path.exists(SESSION_FILE):
            return {"sessions": {}}
        with open(SESSION_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict) and "sessions" in data and isinstance(data["sessions"], dict):
            return data
        if isinstance(data, dict) and "session_id" in data:
            return {"sessions": {"legacy": data}}
        return {"sessions": {}}
    except Exception:
        return {"sessions": {}}


def _save_sessions(data: dict) -> None:
    try:
        with open(SESSION_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
    except Exception as e:
        print(f"Error saving sessions: {e}")


# 4. Start a session
def start_session(client_id: str) -> dict:
    try:
        now = datetime.utcnow()
        data = _load_sessions()
        sessions = data["sessions"]
        session = sessions.get(client_id)
        if session:
            started_at = datetime.fromisoformat(session["started_at"])
            if now - started_at < timedelta(hours=2):
                session["last_active"] = _current_utc_time()
                _save_sessions(data)
                return session

        session = {
            "session_id": str(uuid.uuid4()),
            "started_at": _current_utc_time(),
            "last_active": _current_utc_time(),
            "query_count": 0,
        }
        sessions[client_id] = session
        _save_sessions(data)
        return session
    except Exception as e:
        print(f"Error starting session: {e}")
        return {}


# 5. Get session
def get_session(client_id: str) -> dict | None:
    try:
        data = _load_sessions()
        return data["sessions"].get(client_id)
    except Exception as e:
        print(f"Error retrieving session: {e}")
        return None


# 6. Update session activity
def update_session_activity(client_id: str) -> None:
    try:
        data = _load_sessions()
        sessions = data["sessions"]
        session = sessions.get(client_id)
        if not session:
            return
        session["last_active"] = _current_utc_time()
        session["query_count"] = session.get("query_count", 0) + 1
        _save_sessions(data)
    except Exception as e:
        print(f"Error updating session activity: {e}")


def get_active_user_count(active_window_minutes: int = 5) -> int:
    try:
        data = _load_sessions()
        now = datetime.utcnow()
        count = 0
        for session in data["sessions"].values():
            try:
                last_active_str = session.get("last_active", "")
                if not last_active_str:
                    continue
                last_active = datetime.fromisoformat(last_active_str)
                if (now - last_active).total_seconds() <= active_window_minutes * 60:
                    count += 1
            except Exception:
                continue
        return count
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
