import hashlib
from pathlib import Path
from typing import Any, Optional

import aiohttp

from .constants import TEMP_DIR
from .events import infer_download_url, infer_filename
from .media import build_recovered_temp_path


def attachment_temp_path(attachment_id: Any, filename: str) -> Path:
    TEMP_DIR.mkdir(exist_ok=True)
    return TEMP_DIR / f"{attachment_id}_{Path(str(filename or 'file.bin')).name}"


def embed_media_temp_path(message_id: Any, media_type: str, url: str) -> Path:
    TEMP_DIR.mkdir(exist_ok=True)
    suffix = Path(str(url).split("?", 1)[0]).suffix or ".bin"
    url_hash = hashlib.sha1(str(url).encode("utf-8")).hexdigest()[:12]
    return TEMP_DIR / f"{message_id}_{media_type}_{url_hash}{suffix}"


async def download_url_to_path(
    session: aiohttp.ClientSession,
    url: str,
    out_path: Path,
    *,
    timeout_seconds: int = 300,
) -> Path:
    out_path.parent.mkdir(exist_ok=True)
    async with session.get(url, timeout=aiohttp.ClientTimeout(total=timeout_seconds)) as resp:
        resp.raise_for_status()
        with open(out_path, "wb") as f:
            f.write(await resp.read())
    return out_path


async def download_attachment_to_temp(
    session: aiohttp.ClientSession,
    attachment,
) -> Optional[Path]:
    try:
        out_path = attachment_temp_path(getattr(attachment, "id", "attachment"), getattr(attachment, "filename", "file.bin"))
        if out_path.exists():
            return out_path
        return await download_url_to_path(session, attachment.url, out_path)
    except Exception:
        return None


async def download_media_url_to_temp(
    session: aiohttp.ClientSession,
    url: str,
    *,
    message_id: Any,
    media_type: str,
) -> Optional[Path]:
    if not url:
        return None
    try:
        out_path = embed_media_temp_path(message_id, media_type, url)
        if out_path.exists():
            return out_path
        return await download_url_to_path(session, url, out_path)
    except Exception:
        return None


async def recover_event_to_temp(
    session: aiohttp.ClientSession,
    event: dict[str, Any],
) -> tuple[Path, str]:
    url = infer_download_url(event)
    if not url:
        raise ValueError("No recovery URL available")
    filename = infer_filename(event, url)
    out_path = build_recovered_temp_path(event, filename)
    if out_path.exists():
        return out_path, filename
    return await download_url_to_path(session, url, out_path), filename
