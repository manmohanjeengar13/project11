import json
import os
import sys
from pathlib import Path
from typing import Any

from .constants import (
    BACKUP_SERVER_ID_DEFAULT,
    CONFIG_FILE,
    DEFAULT_FOLLOW_POLL_SECONDS,
)


def enforce_expected_venv(expected_venv: str, launcher_name: str, script_path: str):
    script_dir = Path(script_path).resolve().parent
    expected_python = script_dir / expected_venv / "Scripts" / "python.exe"
    actual_python = Path(sys.executable).resolve()

    if os.path.normcase(str(actual_python)) == os.path.normcase(str(expected_python.resolve(strict=False))):
        return

    direct_cmd = f'"{expected_python}" "{Path(script_path).name}"'
    raise SystemExit(
        f"{Path(script_path).name} must run from {expected_venv}.\n"
        f"Active interpreter: {actual_python}\n"
        f"Expected interpreter: {expected_python}\n"
        f"Use launcher: {launcher_name}\n"
        f"Or run directly: {direct_cmd}"
    )


def load_config(config_file: str = CONFIG_FILE) -> dict[str, Any]:
    if not os.path.exists(config_file):
        raise FileNotFoundError(f"{config_file} not found.")
    with open(config_file, "r", encoding="utf-8") as f:
        return json.load(f)


def load_servers_config() -> list[dict[str, Any]]:
    cfg = load_config()
    return list(cfg.get("servers") or [])


def load_backup_settings() -> tuple[str, int]:
    cfg = load_config()
    servers = cfg.get("servers") or []
    backup_cfg = cfg.get("backup") or {}
    backup_token = cfg.get("backup_token") or backup_cfg.get("token") or (servers[0].get("token") if servers else None)
    backup_server_id = int(backup_cfg.get("server_id") or cfg.get("backup_server_id") or BACKUP_SERVER_ID_DEFAULT)
    if not backup_token:
        raise RuntimeError("No backup token configured. Set backup.token in servers.json.")
    return str(backup_token), backup_server_id


def load_backup_channel_name() -> str:
    cfg = load_config()
    backup_cfg = cfg.get("backup") or {}
    return str(backup_cfg.get("channel_name") or backup_cfg.get("root_channel_name") or "backup-log")


def load_follow_poll_seconds() -> int:
    raw = os.getenv("SCRAPE_POLL_SECONDS", str(DEFAULT_FOLLOW_POLL_SECONDS))
    try:
        return max(5, int(raw))
    except (TypeError, ValueError):
        return DEFAULT_FOLLOW_POLL_SECONDS

