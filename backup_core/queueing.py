import datetime
import json
import os
from typing import Any, Optional

import index_db

from .constants import MAX_QUEUE_BYTES, QUEUE_FILE
from .events import build_stable_event_id


def get_channel_tracking_key(server_name: str, channel_id: int) -> str:
    return f"{server_name}::{int(channel_id)}"


def update_channel_tracking(
    tracking: dict[str, Any],
    server_name: str,
    channel_id: int,
    last_message_id: int,
    *,
    uploaded_attachment_ids: Optional[list[int]] = None,
    uploaded_embed_media_keys: Optional[list[str]] = None,
):
    key = get_channel_tracking_key(server_name, channel_id)
    entry = tracking.get(key) or {"server_name": server_name, "channel_id": int(channel_id)}
    entry["last_message_id"] = int(last_message_id) if last_message_id else 0
    entry["last_scraped_at"] = datetime.datetime.now().isoformat()
    if uploaded_attachment_ids is not None:
        entry["uploaded_attachment_ids"] = list(uploaded_attachment_ids)
    if uploaded_embed_media_keys is not None:
        entry["uploaded_embed_media_keys"] = list(uploaded_embed_media_keys)
    tracking[key] = entry


def ensure_queue_size_ok(queue_file: str = QUEUE_FILE):
    if not os.path.exists(queue_file):
        return
    size = os.path.getsize(queue_file)
    if size > MAX_QUEUE_BYTES:
        raise RuntimeError(f"{queue_file} is too large ({size} bytes). Rotate it before continuing.")


def append_queue_event(event: dict[str, Any], *, queue_file: str = QUEUE_FILE):
    ensure_queue_size_ok(queue_file)
    payload = dict(event)
    payload.setdefault("enqueued_at", datetime.datetime.now().isoformat())
    payload.setdefault("_id", build_stable_event_id(payload))

    with open(queue_file, "a", encoding="utf-8") as f:
        f.write(json.dumps(payload, ensure_ascii=False) + "\n")

    try:
        with index_db.connect() as conn:
            index_db.upsert_queued_event(conn, payload)
    except Exception:
        pass

    return payload
