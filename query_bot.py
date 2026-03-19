import json
import os
import sqlite3
import time
from typing import Any, Dict, List, Optional, Tuple

import index_db


REQUESTS_FILE = "query_requests.jsonl"
RESPONSES_FILE = "query_responses.jsonl"
STATE_FILE = "query_state.json"
RESULTS_DIR = "query_results"


def load_state() -> Dict[str, Any]:
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            st = json.load(f)
        if not isinstance(st, dict):
            return {"byte_offset": 0}
        st.setdefault("byte_offset", 0)
        return st
    except Exception:
        return {"byte_offset": 0}


def save_state(state: Dict[str, Any]):
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)


def append_response(resp: Dict[str, Any]):
    with open(RESPONSES_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(resp, ensure_ascii=False) + "\n")


def write_pretty_result(request_id: str, resp: Dict[str, Any]):
    try:
        os.makedirs(RESULTS_DIR, exist_ok=True)
        path = os.path.join(RESULTS_DIR, f"{request_id}.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump(resp, f, ensure_ascii=False, indent=2)
    except Exception:
        pass


def iter_requests_from_offset(path: str, byte_offset: int):
    try:
        with open(path, "r", encoding="utf-8") as f:
            if byte_offset:
                f.seek(byte_offset)
            while True:
                start = f.tell()
                line = f.readline()
                if not line:
                    break
                line = line.strip()
                if not line:
                    continue
                yield start, f.tell(), line
    except FileNotFoundError:
        return


def row_to_dict(r: sqlite3.Row) -> Dict[str, Any]:
    d = dict(r)
    # Decode JSON columns for convenience
    for k in ("payload_json", "backup_message_ids_json"):
        if d.get(k):
            try:
                d[k] = json.loads(d[k])
            except Exception:
                pass
    d["formatted"] = format_event(d)
    return d


def _compress_result(result: Dict[str, Any], *, raw: bool) -> Dict[str, Any]:
    """
    Make responses human-friendly by default.
    - raw=false (default): return only formatted items (small, link-rich)
    - raw=true: return full rows (payload_json etc.)
    """
    if raw:
        return result

    if "items" in result and isinstance(result["items"], list):
        result = dict(result)
        result["items"] = [it.get("formatted") for it in result["items"] if isinstance(it, dict)]
        return result

    if "item" in result:
        result = dict(result)
        item = result.get("item")
        if isinstance(item, dict):
            result["item"] = item.get("formatted")
        return result

    return result


def _discord_message_link(guild_id: Any, channel_id: Any, message_id: Any) -> Optional[str]:
    try:
        if not guild_id or not channel_id or not message_id:
            return None
        return f"https://discord.com/channels/{int(guild_id)}/{int(channel_id)}/{int(message_id)}"
    except Exception:
        return None


def _discord_channel_link(guild_id: Any, channel_id: Any) -> Optional[str]:
    try:
        if not guild_id or not channel_id:
            return None
        return f"https://discord.com/channels/{int(guild_id)}/{int(channel_id)}"
    except Exception:
        return None


def format_event(d: Dict[str, Any]) -> Dict[str, Any]:
    payload = d.get("payload_json") if isinstance(d.get("payload_json"), dict) else None
    backup_msg_ids = d.get("backup_message_ids_json") if isinstance(d.get("backup_message_ids_json"), list) else []

    source = {
        "guild_id": d.get("source_guild_id"),
        "channel_id": d.get("source_channel_id"),
        "channel_name": d.get("source_channel_name"),
        "message_id": d.get("source_message_id"),
        "attachment_id": d.get("source_attachment_id"),
        "embed_url": d.get("source_embed_url"),
        "channel_link": _discord_channel_link(d.get("source_guild_id"), d.get("source_channel_id")),
        "message_link": _discord_message_link(d.get("source_guild_id"), d.get("source_channel_id"), d.get("source_message_id")),
    }

    backup = {
        "guild_id": d.get("backup_guild_id"),
        "root_channel_id": d.get("backup_root_channel_id"),
        "thread_id": d.get("backup_thread_id"),
        "thread_link": _discord_channel_link(d.get("backup_guild_id"), d.get("backup_thread_id")),
        "message_ids": backup_msg_ids,
        "message_links": [
            _discord_message_link(d.get("backup_guild_id"), d.get("backup_thread_id"), mid) for mid in backup_msg_ids
        ],
    }

    data = {}
    if payload:
        # keep the original queue payload, but extract most common fields
        if d.get("type") == "message":
            data = {
                "text": payload.get("text"),
                "author": payload.get("source_author"),
                "created_at": payload.get("source_created_at"),
                "embeds": payload.get("source_embeds") or [],
            }
        elif d.get("type") == "file":
            data = {
                "filename": payload.get("filename"),
                "size": payload.get("size"),
                "local_path": payload.get("local_path"),
            }

    return {
        "id": d.get("id"),
        "type": d.get("type"),
        "status": d.get("status"),
        "server_name": d.get("server_name"),
        "enqueued_at": d.get("enqueued_at"),
        "uploaded_at": d.get("uploaded_at"),
        "source": source,
        "backup": backup,
        "data": data,
    }


def op_get(conn: sqlite3.Connection, req: Dict[str, Any]) -> Dict[str, Any]:
    eid = req.get("id") or req.get("_id")
    if not eid:
        return {"ok": False, "error": "missing id"}
    row = conn.execute("SELECT * FROM events WHERE id=?", (str(eid),)).fetchone()
    return {"ok": True, "item": row_to_dict(row)} if row else {"ok": True, "item": None}


def op_find(conn: sqlite3.Connection, req: Dict[str, Any]) -> Dict[str, Any]:
    flt = req.get("filter") or {}
    limit = int(req.get("limit") or 50)
    where = []
    params: List[Any] = []

    # Supported filters (simple + fast)
    mapping = {
        "type": "type",
        "status": "status",
        "server_name": "server_name",
        "source_guild_id": "source_guild_id",
        "source_channel_id": "source_channel_id",
        "source_channel_name": "source_channel_name",
        "source_message_id": "source_message_id",
        "source_attachment_id": "source_attachment_id",
        "backup_thread_id": "backup_thread_id",
    }

    for k, col in mapping.items():
        if k in flt and flt[k] is not None:
            where.append(f"{col}=?")
            params.append(flt[k])

    # Partial-match helpers (case-insensitive via lower())
    if flt.get("source_channel_name_like"):
        where.append("LOWER(source_channel_name) LIKE ?")
        params.append(f"%{str(flt['source_channel_name_like']).lower()}%")
    if flt.get("server_name_like"):
        where.append("LOWER(server_name) LIKE ?")
        params.append(f"%{str(flt['server_name_like']).lower()}%")

    sql = "SELECT * FROM events"
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY COALESCE(uploaded_at, enqueued_at) DESC LIMIT ?"
    params.append(limit)

    rows = conn.execute(sql, params).fetchall()
    return {"ok": True, "count": len(rows), "items": [row_to_dict(r) for r in rows]}


def op_search_text(conn: sqlite3.Connection, req: Dict[str, Any]) -> Dict[str, Any]:
    q = str(req.get("q") or "")
    limit = int(req.get("limit") or 50)
    if not q:
        return {"ok": False, "error": "missing q"}

    # payload_json contains the original event; this is a simple LIKE search.
    rows = conn.execute(
        "SELECT * FROM events WHERE type='message' AND payload_json LIKE ? ORDER BY COALESCE(uploaded_at, enqueued_at) DESC LIMIT ?",
        (f"%{q}%", limit),
    ).fetchall()
    return {"ok": True, "count": len(rows), "items": [row_to_dict(r) for r in rows]}


def handle_request(conn: sqlite3.Connection, req: Dict[str, Any]) -> Dict[str, Any]:
    op = (req.get("op") or req.get("operation") or "").lower()
    raw = bool(req.get("raw") or False)
    if op == "get":
        return _compress_result(op_get(conn, req), raw=raw)
    if op == "find":
        return _compress_result(op_find(conn, req), raw=raw)
    if op in ("search", "search_text"):
        return _compress_result(op_search_text(conn, req), raw=raw)
    return {"ok": False, "error": f"unknown op: {op}"}


def main():
    state = load_state()
    offset = int(state.get("byte_offset") or 0)

    with index_db.connect() as conn:
        while True:
            progressed = False
            for start, end, line in iter_requests_from_offset(REQUESTS_FILE, offset):
                progressed = True
                try:
                    req = json.loads(line)
                except Exception:
                    offset = end
                    state["byte_offset"] = offset
                    save_state(state)
                    continue

                request_id = req.get("request_id") or req.get("id") or f"req_{start}"
                resp = {"request_id": request_id}
                try:
                    resp.update(handle_request(conn, req))
                except Exception as e:
                    resp.update({"ok": False, "error": str(e)})

                append_response(resp)
                write_pretty_result(request_id, resp)

                offset = end
                state["byte_offset"] = offset
                save_state(state)

            if not progressed:
                time.sleep(1.0)


if __name__ == "__main__":
    main()

