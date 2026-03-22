import hashlib
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional
from urllib.parse import urlparse

import aiohttp

from .media import normalize_backup_text


def coerce_int(value: Any, fallback: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return int(fallback)


def make_thread_key(server_name: str, source_channel_id: int) -> str:
    return f"{server_name}::{int(source_channel_id)}"


def sanitize_thread_name(name: str) -> str:
    cleaned = " ".join(str(name).split())
    return cleaned[:100] if cleaned else "backup"


def safe_channel_name(name: str) -> str:
    return str(name).replace(" ", "-").lower()[:100]


def infer_download_url(event: dict[str, Any]) -> str | None:
    return event.get("source_attachment_url") or event.get("source_embed_url")


def infer_filename(event: dict[str, Any], url: str) -> str:
    existing = event.get("filename")
    if existing:
        return Path(str(existing)).name

    parsed = urlparse(url)
    name = Path(parsed.path).name
    return name or "file.bin"


def build_stable_event_id(event: dict[str, Any]) -> str:
    if event.get("_id"):
        return str(event["_id"])

    g = event.get("source_guild_id") or event.get("source", {}).get("guild_id")
    c = event.get("source_channel_id") or event.get("source", {}).get("channel_id")
    m = event.get("source_message_id") or event.get("message_id") or event.get("source", {}).get("message_id")
    a = event.get("attachment_id") or event.get("source_attachment_id") or event.get("source", {}).get("attachment_id")
    url = infer_download_url(event) or event.get("embed_url") or event.get("source", {}).get("embed_url")
    t = event.get("type") or "event"

    parts = [f"g{g}" if g else "g0", f"c{c}" if c else "c0", f"m{m}" if m else "m0"]
    if a:
        parts.append(f"a{a}")
    elif url:
        parts.append(f"u{hashlib.sha1(str(url).encode('utf-8')).hexdigest()[:16]}")
    parts.append(str(t))
    return ":".join(parts)


def describe_event(event: dict[str, Any]) -> str:
    event_type = event.get("type") or "event"
    event_id = event.get("_id") or "unknown"
    channel_name = event.get("source_channel_name") or event.get("dest_channel_name") or "unknown-channel"
    filename = event.get("filename")
    if filename:
        return f"{event_type} {event_id} #{channel_name} {filename}"
    return f"{event_type} {event_id} #{channel_name}"


def concise_event_label(event: dict[str, Any]) -> str:
    event_type = str(event.get("type") or "event")
    channel_name = str(event.get("source_channel_name") or event.get("dest_channel_name") or "unknown-channel")
    filename = event.get("filename")
    if filename:
        return f"{event_type} #{channel_name} {Path(str(filename)).name}"
    return f"{event_type} #{channel_name}"


def safe_describe_event(event: dict[str, Any]) -> str:
    try:
        return concise_event_label(event)
    except Exception:
        return f"event {event.get('_id') or 'unknown'}"


def format_error_brief(error: Exception) -> str:
    if isinstance(error, aiohttp.ClientResponseError):
        message = (error.message or "HTTP error").strip()
        return f"{error.status} {message}"
    message = str(error).strip()
    if ", url=" in message:
        message = message.split(", url=", 1)[0]
    return message or error.__class__.__name__


def message_group_key(event: dict[str, Any]) -> tuple[str, int, int]:
    return (
        str(event.get("server_name") or "Unknown"),
        coerce_int(event.get("source_channel_id"), 0),
        coerce_int(event.get("source_message_id"), 0),
    )


def has_existing_local_file(event: dict[str, Any]) -> bool:
    if event.get("type") != "file":
        return False
    local_path = event.get("local_path")
    return bool(local_path and os.path.exists(local_path))


def hydrate_event_row(row: Any) -> Optional[dict[str, Any]]:
    try:
        payload = json.loads(row["payload_json"])
    except Exception:
        return None

    if not isinstance(payload, dict):
        return None

    payload.setdefault("_id", row["id"])
    payload["server_name"] = payload.get("server_name") or row["server_name"]
    payload["source_channel_id"] = coerce_int(payload.get("source_channel_id"), row["source_channel_id"] or 0)
    payload["source_message_id"] = coerce_int(payload.get("source_message_id"), 0)
    payload["source_channel_name"] = payload.get("source_channel_name") or row["source_channel_name"] or "unknown-channel"
    return payload


def _is_valid_url(url: str) -> bool:
    """Only allow proper http/https URLs — reject placeholders like '...' or empty strings."""
    s = str(url or "").strip()
    return s.startswith("http://") or s.startswith("https://")


def render_embed_summary(source_embeds: Optional[list[dict[str, Any]]]) -> str:
    blocks: list[str] = []
    for idx, embed in enumerate(source_embeds or [], start=1):
        if not isinstance(embed, dict):
            continue

        lines: list[str] = [f"[Embed {idx}]"]
        author_name = str((embed.get("author") or {}).get("name") or "").strip()
        title = str(embed.get("title") or "").strip()
        description = str(embed.get("description") or "").strip()
        url = str(embed.get("url") or "").strip()
        footer_text = str((embed.get("footer") or {}).get("text") or "").strip()
        provider_name = str((embed.get("provider") or {}).get("name") or "").strip()
        fields = embed.get("fields") or []

        if author_name:
            lines.append(f"Author: {author_name}")
        if title:
            lines.append(f"Title: {title}")
        if description:
            lines.append(f"Description: {description}")
        # Only include URL if it is a valid http/https URL — malformed URLs
        # like "..." cause Discord to reject the entire message with a 400.
        if url and _is_valid_url(url):
            lines.append(f"URL: <{url}>")
        if provider_name:
            lines.append(f"Provider: {provider_name}")
        for field in fields:
            if not isinstance(field, dict):
                continue
            field_name = str(field.get("name") or "").strip() or "Field"
            field_value = str(field.get("value") or "").strip()
            if field_value:
                lines.append(f"{field_name}: {field_value}")
        if footer_text:
            lines.append(f"Footer: {footer_text}")

        if len(lines) > 1:
            blocks.append("\n".join(lines))
    return "\n\n".join(blocks)


def render_sticker_summary(sticker_names: Optional[list[str]]) -> str:
    cleaned = [str(name).strip() for name in (sticker_names or []) if str(name).strip()]
    if not cleaned:
        return ""
    return "[Stickers]\n" + "\n".join(f"- {name}" for name in cleaned)


def render_reaction_summary(reactions: Optional[list[dict[str, Any]]]) -> str:
    lines: list[str] = []
    for reaction in reactions or []:
        if not isinstance(reaction, dict):
            continue
        emoji = str(reaction.get("emoji") or "").strip()
        count = reaction.get("count")
        if not emoji:
            continue
        try:
            numeric_count = int(count)
        except (TypeError, ValueError):
            numeric_count = 0
        if numeric_count <= 0:
            continue
        lines.append(f"- {emoji} x{numeric_count}")
    if not lines:
        return ""
    return "[Reactions]\n" + "\n".join(lines)


def build_backup_message_text(
    author: str,
    content: str,
    *,
    source_embeds: Optional[list[dict[str, Any]]] = None,
    sticker_names: Optional[list[str]] = None,
    reactions: Optional[list[dict[str, Any]]] = None,
    system_content: str = "",
) -> str:
    header = f"**{str(author or 'Unknown')}**"
    content_text = str(content or "").strip()
    system_text = str(system_content or "").strip()
    blocks: list[str] = []

    if system_text and system_text != content_text:
        blocks.append(f"[System]\n{system_text}")

    sticker_summary = render_sticker_summary(sticker_names)
    if sticker_summary:
        blocks.append(sticker_summary)

    # Always include embed text summary so no content is lost even if
    # the embed reconstruction in upload.py later fails or is filtered.
    embed_summary = render_embed_summary(source_embeds)
    if embed_summary:
        blocks.append(embed_summary)

    reaction_summary = render_reaction_summary(reactions)
    if reaction_summary:
        blocks.append(reaction_summary)

    if content_text:
        base = f"{header}: {content_text}"
    else:
        base = header

    if blocks:
        return normalize_backup_text(base) + "\n\n" + "\n\n".join(blocks)
    return normalize_backup_text(base)


# NOTE: strip_rendered_embed_summaries is kept for reference but is NO LONGER
# called from sanitize_message_text. Removing that stripping was the core fix —
# embed text content is now always preserved in the backup.
def strip_rendered_embed_summaries(text: str) -> str:
    paragraphs = [part.strip() for part in str(text or "").split("\n\n")]
    kept = [part for part in paragraphs if part and not part.startswith("[Embed ")]
    return normalize_backup_text("\n\n".join(kept))


def sanitize_message_text(
    text: str,
    related_file_events: Optional[list[dict[str, Any]]] = None,
    source_embeds: Optional[list[dict[str, Any]]] = None,
) -> str:
    # FIX: previously this called strip_rendered_embed_summaries when
    # source_embeds was present, which silently deleted all embed text
    # content (titles, descriptions, fields, URLs) from text-only embeds
    # like link previews. Now we simply normalize and keep everything.
    _ = related_file_events
    _ = source_embeds
    return normalize_backup_text(str(text or ""))


def split_backup_message_text(text: str, limit: int = 2000) -> list[str]:
    remaining = str(text or "").strip()
    if not remaining:
        return []

    chunks: list[str] = []
    while len(remaining) > limit:
        split_at = remaining.rfind("\n", 0, limit + 1)
        if split_at < max(200, limit // 2):
            split_at = remaining.rfind(" ", 0, limit + 1)
        if split_at <= 0:
            split_at = limit

        chunk = remaining[:split_at].rstrip()
        if chunk:
            chunks.append(chunk)
        remaining = remaining[split_at:].lstrip()

    if remaining:
        chunks.append(remaining)
    return chunks


def payload_from_row(row: Any) -> Optional[dict[str, Any]]:
    payload = hydrate_event_row(row)
    if payload is None:
        return None
    payload.setdefault("_id", row["id"])
    return payload


def build_uploaded_payload(event: dict[str, Any]) -> dict[str, Any]:
    payload_for_db = dict(event)
    payload_for_db["local_path"] = None
    payload_for_db.pop("cached_local_path", None)
    payload_for_db.pop("upload_error", None)
    return payload_for_db


def make_content_media_event(
    message_event: dict[str, Any],
    source_channel_name: str,
    url: str,
    index: int,
) -> dict[str, Any]:
    return {
        "_id": f"{message_event.get('_id')}::content-media::{index}",
        "type": "file",
        "server_name": message_event.get("server_name"),
        "source_guild_id": message_event.get("source_guild_id"),
        "source_channel_id": message_event.get("source_channel_id"),
        "source_channel_name": source_channel_name,
        "source_message_id": coerce_int(message_event.get("source_message_id"), 0),
        "source_embed_url": url,
        "filename": infer_filename({}, url),
        "dest_channel_name": message_event.get("dest_channel_name") or source_channel_name,
    }


@dataclass
class LocalFileResolution:
    path: Optional[str]
    filename: str
    status: str
    reason: Optional[str] = None


@dataclass
class PreparedUploadFile:
    event: dict[str, Any]
    path: str
    filename: str
    size: int
    persist_event: bool = True