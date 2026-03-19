import json
import os
import time
from typing import Any

from .constants import SCRAPE_TRACKING_FILE, UPLOAD_STATE_FILE


def load_json_dict(path: str, default: dict[str, Any]) -> dict[str, Any]:
    if not os.path.exists(path):
        return dict(default)
    try:
        with open(path, "r", encoding="utf-8") as f:
            payload = json.load(f)
        if isinstance(payload, dict):
            merged = dict(default)
            merged.update(payload)
            return merged
    except Exception:
        pass
    return dict(default)


def save_json_dict(path: str, payload: dict[str, Any], *, atomic: bool = False):
    data = json.dumps(payload, indent=2, ensure_ascii=False)
    if not atomic:
        with open(path, "w", encoding="utf-8") as f:
            f.write(data)
        return

    tmp = path + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        return
    except PermissionError:
        for _ in range(3):
            try:
                with open(path, "w", encoding="utf-8") as f:
                    f.write(data)
                    f.flush()
                    os.fsync(f.fileno())
                return
            except PermissionError:
                time.sleep(0.2)
    finally:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except Exception:
            pass


def load_upload_state() -> dict[str, Any]:
    state = load_json_dict(UPLOAD_STATE_FILE, {"byte_offset": 0, "thread_ids": {}})
    state.setdefault("byte_offset", 0)
    state.setdefault("thread_ids", {})
    return state


def save_upload_state(state: dict[str, Any]):
    save_json_dict(UPLOAD_STATE_FILE, state, atomic=True)


def load_scrape_tracking() -> dict[str, Any]:
    return load_json_dict(SCRAPE_TRACKING_FILE, {})


def save_scrape_tracking(tracking: dict[str, Any]):
    save_json_dict(SCRAPE_TRACKING_FILE, tracking)


def clear_scrape_tracking(server_name: str, channel_id: int) -> bool:
    tracking = load_scrape_tracking()
    key = f"{server_name}::{int(channel_id)}"
    if key not in tracking:
        return False
    del tracking[key]
    save_scrape_tracking(tracking)
    return True


def clear_saved_thread(server_name: str, channel_id: int) -> bool:
    state = load_upload_state()
    thread_ids = state.setdefault("thread_ids", {})
    key = f"{server_name}::{int(channel_id)}"
    if key not in thread_ids:
        return False
    del thread_ids[key]
    save_upload_state(state)
    return True
