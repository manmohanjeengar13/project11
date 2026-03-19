import json
import os
import sqlite3
import datetime
from typing import Any, Dict, Iterable, Optional


DB_PATH = "backup_index.db"


def _utc_now() -> str:
    return datetime.datetime.now(datetime.UTC).isoformat()


def connect(db_path: str = DB_PATH) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    ensure_schema(conn)
    return conn


def ensure_schema(conn: sqlite3.Connection):
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS events (
            id TEXT PRIMARY KEY,
            type TEXT NOT NULL,
            server_name TEXT,
            source_guild_id INTEGER,
            source_channel_id INTEGER,
            source_channel_name TEXT,
            source_message_id INTEGER,
            source_attachment_id INTEGER,
            source_embed_url TEXT,
            enqueued_at TEXT,
            payload_json TEXT NOT NULL,
            backup_guild_id INTEGER,
            backup_root_channel_id INTEGER,
            backup_thread_id INTEGER,
            backup_message_ids_json TEXT,
            status TEXT NOT NULL DEFAULT 'queued',
            uploaded_at TEXT
        );

        CREATE INDEX IF NOT EXISTS idx_events_status ON events(status);
        CREATE INDEX IF NOT EXISTS idx_events_source_chan ON events(source_guild_id, source_channel_id);
        CREATE INDEX IF NOT EXISTS idx_events_source_msg ON events(source_guild_id, source_channel_id, source_message_id);
        CREATE INDEX IF NOT EXISTS idx_events_type ON events(type);
        CREATE INDEX IF NOT EXISTS idx_events_attachment ON events(source_attachment_id);
        """
    )
    # Backward-compatible migrations (existing DBs)
    _add_column_if_missing(conn, "events", "backup_guild_id", "INTEGER")
    conn.commit()


def _event_id(event: Dict[str, Any]) -> str:
    # Stable id so we can upsert/dedupe.
    if event.get("_id"):
        return str(event["_id"])

    g = event.get("source_guild_id") or event.get("source", {}).get("guild_id")
    c = event.get("source_channel_id") or event.get("source", {}).get("channel_id")
    m = event.get("source_message_id") or event.get("message_id") or event.get("source", {}).get("message_id")
    a = event.get("attachment_id") or event.get("source_attachment_id") or event.get("source", {}).get("attachment_id")
    url = event.get("embed_url") or event.get("source_embed_url") or event.get("source", {}).get("embed_url")
    t = event.get("type") or "event"

    parts = [f"g{g}" if g else "g0", f"c{c}" if c else "c0", f"m{m}" if m else "m0"]
    if a:
        parts.append(f"a{a}")
    elif url:
        parts.append(f"u{abs(hash(url))}")
    parts.append(str(t))
    return ":".join(parts)


def upsert_queued_event(conn: sqlite3.Connection, event: Dict[str, Any]):
    eid = _event_id(event)
    payload = json.dumps(event, ensure_ascii=False)

    conn.execute(
        """
        INSERT INTO events (
            id, type, server_name,
            source_guild_id, source_channel_id, source_channel_name,
            source_message_id, source_attachment_id, source_embed_url,
            enqueued_at, payload_json, status
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued')
        ON CONFLICT(id) DO UPDATE SET
            payload_json=excluded.payload_json,
            enqueued_at=COALESCE(excluded.enqueued_at, events.enqueued_at)
        """,
        (
            eid,
            event.get("type"),
            event.get("server_name"),
            _to_int(event.get("source_guild_id")),
            _to_int(event.get("source_channel_id")),
            event.get("source_channel_name"),
            _to_int(event.get("source_message_id")),
            _to_int(event.get("source_attachment_id")),
            event.get("source_embed_url"),
            event.get("enqueued_at") or _utc_now(),
            payload,
        ),
    )
    conn.commit()


def mark_uploaded(
    conn: sqlite3.Connection,
    event: Dict[str, Any],
    *,
    backup_guild_id: Optional[int],
    backup_root_channel_id: Optional[int],
    backup_thread_id: Optional[int],
    backup_message_ids: Optional[Iterable[int]],
):
    eid = _event_id(event)
    msg_ids_json = json.dumps(list(backup_message_ids or []))
    conn.execute(
        """
        UPDATE events
        SET
            status='uploaded',
            uploaded_at=?,
            backup_guild_id=?,
            backup_root_channel_id=?,
            backup_thread_id=?,
            backup_message_ids_json=?
        WHERE id=?
        """,
        (
            _utc_now(),
            _to_int(backup_guild_id),
            _to_int(backup_root_channel_id),
            _to_int(backup_thread_id),
            msg_ids_json,
            eid,
        ),
    )
    conn.commit()


def mark_failed(
    conn: sqlite3.Connection,
    event: Dict[str, Any],
    *,
    payload: Optional[Dict[str, Any]] = None,
    reason: Optional[str] = None,
):
    eid = _event_id(event)
    payload_obj = dict(payload or event)
    if reason:
        payload_obj["upload_error"] = {
            "status": "failed",
            "reason": str(reason),
            "at": _utc_now(),
        }

    conn.execute(
        """
        UPDATE events
        SET
            status='failed',
            uploaded_at=NULL,
            backup_guild_id=NULL,
            backup_root_channel_id=NULL,
            backup_thread_id=NULL,
            backup_message_ids_json=NULL,
            payload_json=?
        WHERE id=?
        """,
        (
            json.dumps(payload_obj, ensure_ascii=False),
            eid,
        ),
    )
    conn.commit()


def _to_int(v: Any) -> Optional[int]:
    if v is None:
        return None
    try:
        return int(v)
    except Exception:
        return None


def _add_column_if_missing(conn: sqlite3.Connection, table: str, column: str, col_type: str):
    try:
        cols = [r[1] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()]
        if column in cols:
            return
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {col_type}")
    except Exception:
        # Best-effort migration; don't crash production runs
        pass

