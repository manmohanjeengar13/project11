import re
from typing import Any
from pathlib import Path
from urllib.parse import urlparse

from .constants import TEMP_DIR


MEDIA_URL_PATTERN = re.compile(r"https?://[^\s<>()\"']+")
MEDIA_HOSTS = {"cdn.discordapp.com", "media.discordapp.net"}
IMAGE_EXTENSIONS = {".png", ".jpg", ".jpeg", ".gif", ".webp", ".bmp", ".tiff", ".avif", ".heic", ".heif"}
VIDEO_EXTENSIONS = {".mp4", ".mov", ".webm", ".mkv", ".avi", ".m4v"}
AUDIO_EXTENSIONS = {".mp3", ".ogg", ".wav", ".m4a", ".aac", ".flac", ".opus"}
MEDIA_EXTENSIONS = IMAGE_EXTENSIONS | VIDEO_EXTENSIONS | AUDIO_EXTENSIONS


def trim_candidate_url(url: str) -> str:
    trimmed = str(url or "").strip()
    while trimmed and trimmed[-1] in ".,!?)]}>\"'":
        trimmed = trimmed[:-1]
    return trimmed


def is_media_url(url: str) -> bool:
    """True for URLs that point to a downloadable media file (image/video/audio)."""
    parsed = urlparse(str(url or ""))
    host = (parsed.netloc or "").lower()
    suffix = Path(parsed.path).suffix.lower()
    return host in MEDIA_HOSTS or suffix in MEDIA_EXTENSIONS


def is_any_url(url: str) -> bool:
    """True for any well-formed http/https URL."""
    parsed = urlparse(str(url or ""))
    return parsed.scheme in ("http", "https") and bool(parsed.netloc)


def infer_media_type_from_url(url: str) -> str:
    suffix = Path(urlparse(str(url or "")).path).suffix.lower()
    if suffix in VIDEO_EXTENSIONS:
        return "video"
    if suffix in AUDIO_EXTENSIONS:
        return "audio"
    if suffix in IMAGE_EXTENSIONS:
        return "image"
    return "file"


def extract_media_urls_from_text(text: str) -> list[str]:
    """
    Extract downloadable media URLs (Discord CDN, images, video, audio) from text.
    Used when deciding which inline URLs to download and re-upload as files.
    Only captures actual media — not plain web links.
    """
    seen: set[str] = set()
    urls: list[str] = []
    for match in MEDIA_URL_PATTERN.findall(str(text or "")):
        url = trim_candidate_url(match)
        if not url or url in seen or not is_media_url(url):
            continue
        seen.add(url)
        urls.append(url)
    return urls


def extract_all_urls_from_text(text: str) -> list[str]:
    """
    Extract ALL http/https URLs from text (used for logging/recording all links
    that appeared in a message, not just downloadable media).
    """
    seen: set[str] = set()
    urls: list[str] = []
    for match in MEDIA_URL_PATTERN.findall(str(text or "")):
        url = trim_candidate_url(match)
        if not url or url in seen or not is_any_url(url):
            continue
        seen.add(url)
        urls.append(url)
    return urls


def normalize_backup_text(text: str) -> str:
    lines = [line.strip() for line in str(text).splitlines()]
    lines = [line for line in lines if line]
    normalized = "\n".join(lines).strip()
    return re.sub(r"\*\*([^*]+)\*\*:\s*$", r"**\1**", normalized)


def build_recovered_temp_path(event_or_id: Any, filename: str) -> Path:
    TEMP_DIR.mkdir(exist_ok=True)
    if isinstance(event_or_id, dict):
        event_id = event_or_id.get("_id")
    else:
        event_id = event_or_id
    safe_event_id = str(event_id or "event").replace(":", "_").replace("/", "_").replace("\\", "_")
    safe_name = Path(filename).name or "file.bin"
    return TEMP_DIR / f"{safe_event_id}_{safe_name}"