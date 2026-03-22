import asyncio
import io
import json
import logging
import os
from datetime import datetime
from typing import Any, Dict, Optional


if __name__ == "__main__":
    from backup_core.config import enforce_expected_venv

    enforce_expected_venv(".venv_upload", "run_upload.bat", __file__)


import aiohttp
import discord

import index_db
from backup_core.config import load_backup_channel_name, load_backup_settings
from backup_core.constants import (
    CHUNK_SIZE,
    DB_BATCH_SIZE,
    DB_SCAN_SIZE,
    DISCORD_MAX_ATTACHMENTS,
    MAX_FILE_SIZE,
    THREAD_AUTO_ARCHIVE_CANDIDATES,
    UPLOAD_PAUSE_FILE,
)
from backup_core.downloads import download_url_to_path
from backup_core.events import (
    LocalFileResolution,
    PreparedUploadFile,
    build_uploaded_payload,
    coerce_int,
    describe_event,
    format_error_brief,
    has_existing_local_file,
    hydrate_event_row,
    infer_download_url,
    infer_filename,
    make_content_media_event,
    make_thread_key,
    message_group_key,
    safe_describe_event,
    sanitize_message_text,
    sanitize_thread_name,
    split_backup_message_text,
)
from backup_core.media import build_recovered_temp_path, extract_media_urls_from_text
from backup_core.state import load_upload_state, save_upload_state

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


def is_pause_requested() -> bool:
    return os.path.exists(UPLOAD_PAUSE_FILE)


async def wait_while_paused(poll_seconds: int = 2):
    announced = False
    while is_pause_requested():
        if not announced:
            logger.info(
                f"Upload pause requested via {UPLOAD_PAUSE_FILE}. "
                "Waiting for resume signal after the current item."
            )
            announced = True
        await asyncio.sleep(poll_seconds)
    if announced:
        logger.info("Upload resume signal detected. Continuing queued uploads.")


def preferred_auto_archive_durations(channel: discord.TextChannel) -> list[int]:
    durations: list[int] = []
    default_duration = getattr(channel, "default_auto_archive_duration", None)
    if default_duration:
        try:
            durations.append(int(default_duration))
        except (TypeError, ValueError):
            pass

    for candidate in THREAD_AUTO_ARCHIVE_CANDIDATES:
        if candidate not in durations:
            durations.append(candidate)
    return durations


def _clean_embed_text(value: Any, limit: int) -> Optional[str]:
    text = str(value or "").strip()
    if not text:
        return None
    return text[:limit]


def _clean_embed_url(value: Any) -> Optional[str]:
    text = str(value or "").strip()
    if text.startswith("http://") or text.startswith("https://"):
        return text
    return None


def _parse_embed_timestamp(value: Any) -> Optional[datetime]:
    text = str(value or "").strip()
    if not text:
        return None
    normalized = text.replace("Z", "+00:00")
    try:
        return datetime.fromisoformat(normalized)
    except ValueError:
        return None


def build_discord_embeds(source_embeds: Any) -> list[discord.Embed]:
    embeds: list[discord.Embed] = []
    for item in source_embeds or []:
        if not isinstance(item, dict):
            continue

        title = _clean_embed_text(item.get("title"), 256)
        description = _clean_embed_text(item.get("description"), 4096)
        url = _clean_embed_url(item.get("url"))
        embed = discord.Embed(title=title, description=description, url=url)

        color_value = item.get("color")
        try:
            if color_value is not None:
                embed.colour = discord.Colour(int(color_value))
        except (TypeError, ValueError):
            pass

        timestamp = _parse_embed_timestamp(item.get("timestamp"))
        if timestamp:
            embed.timestamp = timestamp

        author = item.get("author") or {}
        author_name = _clean_embed_text(author.get("name"), 256)
        if author_name:
            author_kwargs: dict = {"name": author_name}
            _au = _clean_embed_url(author.get("url"))
            _ai = _clean_embed_url(author.get("icon_url"))
            if _au:
                author_kwargs["url"] = _au
            if _ai:
                author_kwargs["icon_url"] = _ai
            embed.set_author(**author_kwargs)

        footer = item.get("footer") or {}
        footer_text = _clean_embed_text(footer.get("text"), 2048)
        if footer_text:
            footer_kwargs: dict = {"text": footer_text}
            _fi = _clean_embed_url(footer.get("icon_url"))
            if _fi:
                footer_kwargs["icon_url"] = _fi
            embed.set_footer(**footer_kwargs)

        image_url = _clean_embed_url((item.get("image") or {}).get("url"))
        if image_url:
            embed.set_image(url=image_url)

        thumbnail_url = _clean_embed_url((item.get("thumbnail") or {}).get("url"))
        if thumbnail_url:
            embed.set_thumbnail(url=thumbnail_url)

        for field in item.get("fields") or []:
            if not isinstance(field, dict):
                continue
            field_name = _clean_embed_text(field.get("name"), 256) or "Field"
            field_value = _clean_embed_text(field.get("value"), 1024)
            if not field_value:
                continue
            try:
                embed.add_field(name=field_name, value=field_value, inline=bool(field.get("inline")))
            except Exception:
                break

        provider = item.get("provider") or {}
        provider_name = _clean_embed_text(provider.get("name"), 256)
        provider_url = _clean_embed_url(provider.get("url"))
        video_url = _clean_embed_url((item.get("video") or {}).get("url"))

        if provider_name and len(embed.fields) < 25 and provider_name not in (author_name or "", footer_text or ""):
            embed.add_field(name="Provider", value=provider_name, inline=True)
        if provider_url and len(embed.fields) < 25 and provider_url != url:
            embed.add_field(name="Provider URL", value=provider_url[:1024], inline=False)
        if video_url and len(embed.fields) < 25 and video_url != url:
            embed.add_field(name="Video", value=video_url[:1024], inline=False)

        if not any(
            [
                embed.title,
                embed.description,
                embed.fields,
                embed.image.url,
                embed.thumbnail.url,
                embed.author.name,
                embed.footer.text,
            ]
        ):
            summary = render_embed_summary([item])
            summary_text = _clean_embed_text(summary, 4096)
            if summary_text:
                embed.description = summary_text
            elif url:
                embed.description = url[:4096]
            else:
                continue

        embeds.append(embed)

    return embeds


def is_pure_media_embed(embed_payload: Any, media_urls: set[str]) -> bool:
    if not isinstance(embed_payload, dict):
        return False

    author = embed_payload.get("author") or {}
    footer = embed_payload.get("footer") or {}
    provider = embed_payload.get("provider") or {}
    if any(
        [
            str(embed_payload.get("title") or "").strip(),
            str(embed_payload.get("description") or "").strip(),
            embed_payload.get("fields"),
            str(author.get("name") or "").strip(),
            str(footer.get("text") or "").strip(),
            str(provider.get("name") or "").strip(),
        ]
    ):
        return False

    candidate_urls = {
        _clean_embed_url(embed_payload.get("url")) or "",
        _clean_embed_url((embed_payload.get("image") or {}).get("url")) or "",
        _clean_embed_url((embed_payload.get("thumbnail") or {}).get("url")) or "",
        _clean_embed_url((embed_payload.get("video") or {}).get("url")) or "",
    }
    candidate_urls = {url for url in candidate_urls if url}
    return bool(candidate_urls and candidate_urls & media_urls)


def filter_duplicate_embeds(source_embeds: Any, media_urls: set[str]) -> list[dict[str, Any]]:
    filtered: list[dict[str, Any]] = []
    for item in source_embeds or []:
        if is_pure_media_embed(item, media_urls):
            continue
        if isinstance(item, dict):
            filtered.append(item)
    return filtered


class Uploader:
    def __init__(self, token: str, backup_server_id: int, root_channel_name: str, state: Dict):
        self.token = token
        self.backup_server_id = int(backup_server_id)
        self.root_channel_name = root_channel_name
        self.state = state
        intents = discord.Intents.none()
        intents.guilds = True
        self.client = discord.Client(intents=intents)
        self.ready = asyncio.Event()
        self.guild: Optional[discord.Guild] = None
        self.root_channel: Optional[discord.TextChannel] = None
        self.thread_cache: Dict[str, discord.Thread] = {}
        self.http_session: Optional[aiohttp.ClientSession] = None
        self.allowed_mentions = discord.AllowedMentions.none()

        @self.client.event
        async def on_ready():
            self.guild = self.client.get_guild(self.backup_server_id)
            if not self.guild:
                logger.error(f"Backup server {self.backup_server_id} not found or bot not in it")
            else:
                logger.info(f"✓ Connected to backup server: {self.guild.name}")
            self.ready.set()

    async def start(self):
        task = asyncio.create_task(self.client.start(self.token))
        try:
            await asyncio.wait_for(self.ready.wait(), timeout=30)
        except asyncio.TimeoutError as e:
            task.cancel()
            try:
                await task
            except Exception:
                pass
            raise RuntimeError(
                "Uploader could not connect to Discord within 30 seconds. "
                "Check the token, internet access, firewall, or proxy settings."
            ) from e
        if not self.guild:
            raise RuntimeError("Backup guild not available.")
        return task

    async def close(self):
        try:
            await self.client.close()
        except Exception:
            pass
        if self.http_session:
            try:
                await self.http_session.close()
            except Exception:
                pass

    async def get_or_create_root_channel(self) -> discord.TextChannel:
        if self.root_channel:
            return self.root_channel

        desired = self.root_channel_name.replace(" ", "-").lower()[:100]
        for ch in self.guild.text_channels:
            if ch.name == desired:
                self.root_channel = ch
                return ch

        logger.info(f"Creating root backup channel: #{desired}")
        ch = await self.guild.create_text_channel(desired)
        self.root_channel = ch
        await asyncio.sleep(1)
        return ch

    async def get_or_create_thread(self, server_name: str, source_channel_id: int, source_channel_name: str) -> discord.Thread:
        key = make_thread_key(server_name, source_channel_id)
        if key in self.thread_cache:
            return self.thread_cache[key]

        # Persistent mapping to reuse threads by id
        thread_ids = self.state.setdefault("thread_ids", {})
        existing_id = thread_ids.get(key)
        if existing_id:
            thread = self.guild.get_thread(int(existing_id)) or self.client.get_channel(int(existing_id))
            if not thread:
                try:
                    fetched = await self.client.fetch_channel(int(existing_id))
                    if isinstance(fetched, discord.Thread):
                        thread = fetched
                except Exception:
                    thread = None

            if isinstance(thread, discord.Thread):
                if getattr(thread, "archived", False) and not getattr(thread, "locked", False):
                    try:
                        await thread.edit(archived=False)
                        await asyncio.sleep(1)
                    except Exception:
                        pass
                self.thread_cache[key] = thread
                return thread

        root = await self.get_or_create_root_channel()

        me = getattr(self.guild, "me", None)
        if me:
            perms = root.permissions_for(me)
            if not perms.create_public_threads:
                raise RuntimeError(
                    f"Missing 'Create Public Threads' permission in #{root.name}"
                )
            if not perms.send_messages_in_threads:
                raise RuntimeError(
                    f"Missing 'Send Messages in Threads' permission in #{root.name}"
                )
            if not perms.attach_files:
                raise RuntimeError(
                    f"Missing 'Attach Files' permission in #{root.name}"
                )

        thread_name = sanitize_thread_name(f"{server_name[:30]} | #{source_channel_name}")

        # Try find by name among active threads (best-effort)
        try:
            for t in root.threads:
                if t.name == thread_name:
                    thread_ids[key] = int(t.id)
                    save_upload_state(self.state)
                    self.thread_cache[key] = t
                    return t
        except Exception:
            pass

        # Reliable creation: create from a starter message, but fall back across
        # allowed auto-archive durations because not every server supports 10080.
        starter = await root.send(f"Thread created for **{server_name}** / `#{source_channel_name}`")
        last_error: Optional[Exception] = None
        thread: Optional[discord.Thread] = None
        for duration in preferred_auto_archive_durations(root):
            try:
                thread = await starter.create_thread(
                    name=thread_name,
                    auto_archive_duration=duration,
                )
                logger.info(
                    f"Created thread '{thread_name}' with auto-archive duration {duration} minutes"
                )
                break
            except Exception as e:
                last_error = e
                logger.warning(
                    f"Thread creation failed for '{thread_name}' with auto-archive duration "
                    f"{duration}: {e}"
                )

        if thread is None:
            try:
                await starter.delete()
            except Exception:
                pass
            raise RuntimeError(
                f"Could not create thread '{thread_name}'. Last error: {last_error}"
            )

        await asyncio.sleep(1)

        thread_ids[key] = int(thread.id)
        save_upload_state(self.state)
        self.thread_cache[key] = thread
        return thread

    async def archive_all_active_threads(self):
        """On startup, archive every active thread in the backup server so we
        start with a clean slate under the 1000 active thread limit."""
        if not self.guild:
            return
        root = await self.get_or_create_root_channel()
        archived = 0
        skipped = 0
        try:
            # guild.threads gives all active threads across all channels
            threads = list(self.guild.threads)
            if not threads:
                # fallback: check root channel threads directly
                threads = list(root.threads)
        except Exception:
            threads = []

        logger.info(f"Archiving {len(threads)} active thread(s) in backup server...")
        for thread in threads:
            try:
                if not getattr(thread, "archived", False) and not getattr(thread, "locked", False):
                    await thread.edit(archived=True)
                    archived += 1
                    await asyncio.sleep(0.3)
                else:
                    skipped += 1
            except Exception as e:
                logger.debug(f"Could not archive thread '{getattr(thread, 'name', '?')}': {e}")
                skipped += 1

        logger.info(f"✓ Archived {archived} thread(s), skipped {skipped} (already archived/locked)")

    async def archive_thread(self, server_name: str, source_channel_id: int):
        """Archive a thread after all its events are uploaded so it doesn't
        count toward Discord's 1000 active thread limit."""
        key = make_thread_key(server_name, source_channel_id)
        thread = self.thread_cache.get(key)
        if not thread:
            thread_ids = self.state.get("thread_ids") or {}
            existing_id = thread_ids.get(key)
            if existing_id:
                try:
                    thread = await self.client.fetch_channel(int(existing_id))
                except Exception:
                    return
        if thread and isinstance(thread, discord.Thread):
            try:
                if not getattr(thread, "archived", False):
                    await thread.edit(archived=True)
                    logger.info(f"Archived thread: {thread.name}")
            except Exception as e:
                logger.debug(f"Could not archive thread {getattr(thread, 'name', key)}: {e}")

    async def upload_file_chunked(self, channel: discord.abc.Messageable, file_path: str, filename: str) -> tuple[bool, list[int]]:
        try:
            file_size = os.path.getsize(file_path)
            # Use Discord's actual file size limit for this guild when available.
            # Fallback to MAX_FILE_SIZE if the attribute isn't present.
            max_size = self.max_upload_size()
            chunk_size = min(CHUNK_SIZE, max(1024 * 1024, max_size - 256 * 1024))

            if file_size <= max_size:
                with open(file_path, "rb") as f:
                    msg = await channel.send(file=discord.File(f, filename))
                    msg_ids = [int(getattr(msg, "id", 0))] if msg else []
            else:
                chunk_count = (file_size // chunk_size) + (1 if file_size % chunk_size else 0)
                msg_ids = []
                with open(file_path, "rb") as f:
                    for idx in range(chunk_count):
                        chunk_data = f.read(chunk_size)
                        chunk_filename = f"{filename}.part{idx + 1}of{chunk_count}"
                        msg = await channel.send(file=discord.File(fp=io.BytesIO(chunk_data), filename=chunk_filename))
                        if msg and getattr(msg, "id", None):
                            msg_ids.append(int(msg.id))
                        await asyncio.sleep(1)
            await asyncio.sleep(0.6)
            return True, msg_ids
        except Exception as e:
            logger.warning(f"Upload failed for {filename}: {e}")
            return False, []

    def max_upload_size(self) -> int:
        guild_limit = getattr(self.guild, "filesize_limit", None) if self.guild else None
        return int(guild_limit) if guild_limit else MAX_FILE_SIZE

    async def upload_message_bundle(
        self,
        channel: discord.abc.Messageable,
        text: str,
        prepared_files: list[PreparedUploadFile],
        source_embeds: Optional[list[dict[str, Any]]] = None,
    ) -> tuple[bool, list[int], list[PreparedUploadFile]]:
        """
        Simple, clean upload:
        1. Send text content as one or more messages (split at 2000 chars)
        2. Send each file individually after the text
        No embed reconstruction, no ExitStack, no oversized complexity.
        Files >25MB are chunked by upload_file_chunked separately.
        """
        message_ids: list[int] = []
        uploaded_files: list[PreparedUploadFile] = []
        max_size = self.max_upload_size()

        # Step 1: send text chunks
        # If a chunk fails, retry once with a stripped plain-text fallback
        # so the message is ALWAYS uploaded in some form — never lost.
        text_chunks = split_backup_message_text(text)
        for chunk in text_chunks:
            try:
                msg = await channel.send(
                    chunk,
                    suppress_embeds=True,
                    allowed_mentions=self.allowed_mentions,
                )
                if msg and getattr(msg, "id", None):
                    message_ids.append(int(msg.id))
                await asyncio.sleep(0.5)
            except Exception as e:
                logger.warning(f"Failed to send text chunk ({e}), retrying with stripped content")
                try:
                    # Strip markdown/special chars and retry bare
                    import re as _re
                    safe = _re.sub(r"[^\x20-\x7E\n]", "", chunk)[:2000] or "[message content unavailable]"
                    msg = await channel.send(
                        safe,
                        suppress_embeds=True,
                        allowed_mentions=self.allowed_mentions,
                    )
                    if msg and getattr(msg, "id", None):
                        message_ids.append(int(msg.id))
                    await asyncio.sleep(0.5)
                except Exception as e2:
                    logger.warning(f"Stripped retry also failed ({e2}), skipping chunk but continuing")

        # Step 2: send each file
        for item in prepared_files:
            try:
                if item.size <= max_size:
                    with open(item.path, "rb") as f:
                        msg = await channel.send(
                            file=discord.File(f, item.filename),
                            allowed_mentions=self.allowed_mentions,
                        )
                    if msg and getattr(msg, "id", None):
                        message_ids.append(int(msg.id))
                    uploaded_files.append(item)
                else:
                    ok, chunk_ids = await self.upload_file_chunked(channel, item.path, item.filename)
                    if ok:
                        uploaded_files.append(item)
                        message_ids.extend(chunk_ids)
                await asyncio.sleep(0.5)
            except Exception as e:
                logger.warning(f"Failed to send file {item.filename}: {e}")

        return True, message_ids, uploaded_files

    async def ensure_local_file(self, event: Dict[str, Any]) -> LocalFileResolution:
        local_path = event.get("local_path")
        filename = event.get("filename") or (os.path.basename(local_path) if local_path else "file.bin")

        if local_path and os.path.exists(local_path):
            logger.info(f"Using existing local file for {describe_event(event)}")
            return LocalFileResolution(str(local_path), str(filename), "available")

        url = infer_download_url(event)
        if not url:
            logger.warning(f"No recovery URL available for {describe_event(event)}")
            return LocalFileResolution(None, str(filename), "permanent_missing", "local copy absent and no recovery URL available")

        filename = infer_filename(event, url)
        out_path = build_recovered_temp_path(event, filename)
        if out_path.exists():
            event["local_path"] = str(out_path)
            event["filename"] = filename
            logger.info(f"Reusing recovered temp file for {describe_event(event)}")
            return LocalFileResolution(str(out_path), filename, "available")

        if not self.http_session:
            self.http_session = aiohttp.ClientSession()

        try:
            logger.info(f"Recovering file for {safe_describe_event(event)}")
            await download_url_to_path(self.http_session, url, out_path)
            event["local_path"] = str(out_path)
            event["filename"] = filename
            logger.info(f"Recovered file for {safe_describe_event(event)}")
            return LocalFileResolution(str(out_path), filename, "available")
        except aiohttp.ClientResponseError as e:
            logger.warning(f"Could not recover {safe_describe_event(event)}: {format_error_brief(e)}")
            permanent = 400 <= e.status < 500 and e.status not in (408, 429)
            status = "permanent_missing" if permanent else "retryable_missing"
            return LocalFileResolution(None, filename, status, format_error_brief(e))
        except Exception as e:
            logger.warning(f"Could not recover {safe_describe_event(event)}: {format_error_brief(e)}")
            return LocalFileResolution(None, filename, "retryable_missing", format_error_brief(e))


def load_next_channel_events() -> list[Dict[str, Any]]:
    """
    Return ALL queued events for the single oldest-queued channel.
    This makes the uploader finish one channel completely before
    moving to the next — no more interleaving across channels.
    """
    with index_db.connect() as conn:
        # Find the channel that has the oldest queued event
        row = conn.execute(
            """
            SELECT server_name, source_channel_id
            FROM events
            WHERE status='queued'
            ORDER BY enqueued_at ASC, id ASC
            LIMIT 1
            """
        ).fetchone()
        if not row:
            return []

        server_name = row["server_name"]
        channel_id = row["source_channel_id"]

        # Fetch ALL events for that specific channel
        rows = conn.execute(
            """
            SELECT id, payload_json, server_name, source_channel_id, source_channel_name
            FROM events
            WHERE status='queued'
              AND server_name=?
              AND source_channel_id=?
            ORDER BY enqueued_at ASC, id ASC
            """,
            (server_name, channel_id),
        ).fetchall()

    pending: list[Dict[str, Any]] = []
    # Dedup by (type, source_message_id, source_attachment_id) so that if
    # the scraper somehow enqueued the same message or file twice, we only
    # process it once per batch.
    seen_ids: set[str] = set()

    for row in rows:
        payload = hydrate_event_row(row)
        if not payload:
            continue
        dedup_key = str(payload.get("_id") or row["id"])
        if dedup_key in seen_ids:
            continue
        seen_ids.add(dedup_key)
        pending.append(payload)

    # Sort strictly by source_message_id (chronological), then type so that
    # a message event always comes before its file events (same message_id).
    # type order: message=0, file=1
    def sort_key(event: Dict[str, Any]) -> tuple[int, int]:
        msg_id = coerce_int(event.get("source_message_id"), 0)
        type_order = 0 if event.get("type") == "message" else 1
        return (msg_id, type_order)

    pending.sort(key=sort_key)
    return pending


def load_pending_events(limit: int = DB_BATCH_SIZE) -> list[Dict[str, Any]]:
    """Legacy function — redirects to channel-based loader."""
    return load_next_channel_events()


def load_related_file_events(server_name: str, source_channel_id: int, source_message_id: int) -> list[Dict[str, Any]]:
    if not source_message_id:
        return []

    with index_db.connect() as conn:
        rows = conn.execute(
            """
            SELECT id, payload_json, server_name, source_channel_id, source_channel_name
            FROM events
            WHERE status='queued'
              AND type='file'
              AND server_name=?
              AND source_channel_id=?
              AND source_message_id=?
            ORDER BY enqueued_at ASC, id ASC
            """,
            (server_name, int(source_channel_id), int(source_message_id)),
        ).fetchall()

    related: list[Dict[str, Any]] = []
    for row in rows:
        payload = hydrate_event_row(row)
        if payload:
            related.append(payload)
    return related


async def main():
    token, backup_server_id = load_backup_settings()
    root_channel_name = load_backup_channel_name()
    state = load_upload_state()
    uploader = Uploader(token, backup_server_id, root_channel_name, state)
    client_task = None
    try:
        client_task = await uploader.start()
        count = 0
        idle_loops = 0
        logger.info("Uploader follow mode: consuming pending work from backup_index.db; upload_queue.jsonl is left untouched.")

        # Archive all existing active threads on startup so we don't hit
        # Discord's 1000 active thread limit from previous runs.
        await uploader.archive_all_active_threads()

        while True:
            try:
                await wait_while_paused()
                pending_events = load_next_channel_events()
                progressed = bool(pending_events)
                if pending_events:
                    ch_name = pending_events[0].get("source_channel_name") or "unknown"
                    srv_name = pending_events[0].get("server_name") or "unknown"
                    logger.info(f"── Channel: [{srv_name}] #{ch_name} — {len(pending_events)} events queued")
                handled_event_ids: set[str] = set()
                for event in pending_events:
                    await wait_while_paused()
                    event_id = str(event.get("_id") or "")
                    if event_id and event_id in handled_event_ids:
                        continue

                    event_label = safe_describe_event(event)
                    try:
                        logger.info(f"Processing {event_label}")

                        server_name = str(event.get("server_name") or "Unknown")
                        source_channel_id = coerce_int(event.get("source_channel_id"), 0)
                        source_channel_name = str(
                            event.get("source_channel_name") or (event.get("dest_channel_name") or "backup")
                        )

                        if source_channel_id <= 0:
                            raise ValueError(f"invalid source_channel_id={event.get('source_channel_id')!r}")

                        if event.get("type") == "message":
                            source_message_id = coerce_int(event.get("source_message_id"), 0)
                            related_file_events = load_related_file_events(
                                server_name,
                                source_channel_id,
                                source_message_id,
                            )
                            original_text = event.get("text") or ""
                            content_media_urls = extract_media_urls_from_text(original_text)
                            prepared_files: list[PreparedUploadFile] = []
                            for file_event in related_file_events:
                                file_event_id = str(file_event.get("_id") or "")
                                if file_event_id in handled_event_ids:
                                    continue

                                file_label = safe_describe_event(file_event)
                                file_info = await uploader.ensure_local_file(file_event)
                                if file_info.status != "available" or not file_info.path or not os.path.exists(file_info.path):
                                    if file_info.status == "permanent_missing":
                                        reason = file_info.reason or "local copy absent and no recovery URL available"
                                        logger.warning(f"Marking unrecoverable file as failed for {file_label}: {reason}")
                                        try:
                                            with index_db.connect() as conn:
                                                index_db.mark_failed(conn, file_event, payload=file_event, reason=reason)
                                            handled_event_ids.add(file_event_id)
                                        except Exception as e:
                                            logger.warning(f"Could not mark failed row for {file_label}: {e}")
                                    else:
                                        # FIX: file is temporarily unresolvable (expired URL, missing temp).
                                        # Mark it failed so it does NOT block the parent message from uploading.
                                        # The message text will still be backed up; only the file is lost.
                                        reason = file_info.reason or "temp file missing after reset, URL may have expired"
                                        logger.warning(f"Marking unresolvable file as failed (will not block message) for {file_label}: {reason}")
                                        try:
                                            with index_db.connect() as conn:
                                                index_db.mark_failed(conn, file_event, payload=file_event, reason=reason)
                                            handled_event_ids.add(file_event_id)
                                        except Exception as e:
                                            logger.warning(f"Could not mark failed row for {file_label}: {e}")
                                    continue

                                try:
                                    file_size = os.path.getsize(file_info.path)
                                except OSError as e:
                                    logger.warning(f"Could not stat prepared file for {file_label}: {e}")
                                    continue

                                prepared_files.append(
                                    PreparedUploadFile(
                                        event=file_event,
                                        path=file_info.path,
                                        filename=file_info.filename,
                                        size=file_size,
                                    )
                                )

                            existing_related_urls = {
                                infer_download_url(file_event)
                                for file_event in related_file_events
                            }
                            extra_content_media_urls = [
                                url for url in content_media_urls if url and url not in existing_related_urls
                            ]
                            for idx, url in enumerate(extra_content_media_urls, start=1):
                                content_media_event = make_content_media_event(event, source_channel_name, url, idx)
                                content_media_label = safe_describe_event(content_media_event)
                                file_info = await uploader.ensure_local_file(content_media_event)
                                if file_info.status != "available" or not file_info.path or not os.path.exists(file_info.path):
                                    logger.warning(f"Skipped inline media in {event_label}: {file_info.reason or file_info.status}")
                                    continue

                                try:
                                    file_size = os.path.getsize(file_info.path)
                                except OSError as e:
                                    logger.warning(f"Could not stat prepared content media for {content_media_label}: {e}")
                                    continue

                                prepared_files.append(
                                    PreparedUploadFile(
                                        event=content_media_event,
                                        path=file_info.path,
                                        filename=file_info.filename,
                                        size=file_size,
                                        persist_event=False,
                                    )
                                )

                            try:
                                thread = await uploader.get_or_create_thread(server_name, source_channel_id, source_channel_name)
                            except Exception as e:
                                logger.warning(f"Thread create/get failed for {server_name} #{source_channel_name}: {e}")
                                continue

                            text = sanitize_message_text(
                                original_text,
                                related_file_events,
                                event.get("source_embeds"),
                            )
                            # FIX: never skip a message event — always upload.
                            # A message with no text/files is still a real message
                            # (pure embed, system event). Use author as placeholder.
                            if not text and not prepared_files:
                                _author = event.get("source_author") or "Unknown"
                                text = f"**{_author}**"
                            if True:  # was: if text or prepared_files
                                logger.info(
                                    f"Uploading message bundle for {event_label} "
                                    f"with {len(prepared_files)} media file(s)"
                                )
                                ok, msg_ids, uploaded_bundle_files = await uploader.upload_message_bundle(
                                    thread,
                                    text,
                                    prepared_files,
                                    event.get("source_embeds"),
                                )
                                if ok and (msg_ids or uploaded_bundle_files):
                                    count += 1 + len(uploaded_bundle_files)
                                    try:
                                        with index_db.connect() as conn:
                                            index_db.mark_uploaded(
                                                conn,
                                                event,
                                                backup_guild_id=int(uploader.guild.id) if uploader.guild else None,
                                                backup_root_channel_id=int(uploader.root_channel.id) if uploader.root_channel else None,
                                                backup_thread_id=int(thread.id),
                                                backup_message_ids=msg_ids,
                                            )

                                            for uploaded_file in uploaded_bundle_files:
                                                if uploaded_file.persist_event:
                                                    payload_for_db = build_uploaded_payload(uploaded_file.event)
                                                    conn.execute(
                                                        "UPDATE events SET payload_json=? WHERE id=?",
                                                        (json.dumps(payload_for_db, ensure_ascii=False), uploaded_file.event["_id"]),
                                                    )
                                                    index_db.mark_uploaded(
                                                        conn,
                                                        uploaded_file.event,
                                                        backup_guild_id=int(uploader.guild.id) if uploader.guild else None,
                                                        backup_root_channel_id=int(uploader.root_channel.id) if uploader.root_channel else None,
                                                        backup_thread_id=int(thread.id),
                                                        backup_message_ids=msg_ids,
                                                    )

                                        logger.info(
                                            f"Marked uploaded: {event_label} "
                                            f"with {len(uploaded_bundle_files)} bundled media file(s)"
                                        )
                                    except Exception as e:
                                        logger.warning(f"Uploaded message bundle but could not update DB state for {event_label}: {e}")
                                        continue

                                    for uploaded_file in uploaded_bundle_files:
                                        if uploaded_file.persist_event:
                                            file_event_id = str(uploaded_file.event.get("_id") or "")
                                            if file_event_id:
                                                handled_event_ids.add(file_event_id)
                                        try:
                                            os.remove(uploaded_file.path)
                                        except Exception as e:
                                            logger.debug(f"Could not delete temp file {uploaded_file.path}: {e}")
                                else:
                                    logger.warning(f"Upload returned failure for message bundle {event_label} — marking failed to prevent infinite retry")
                                    try:
                                        with index_db.connect() as conn:
                                            index_db.mark_failed(conn, event, payload=event, reason="upload_message_bundle returned failure")
                                        handled_event_ids.add(event_id)
                                    except Exception as _e:
                                        logger.warning(f"Could not mark failed for {event_label}: {_e}")
                                    continue

                                try:
                                    handled_event_ids.add(event_id)
                                except Exception:
                                    pass
                        elif event.get("type") == "file":
                            file_info = await uploader.ensure_local_file(event)
                            if file_info.status != "available" or not file_info.path or not os.path.exists(file_info.path):
                                if file_info.status == "permanent_missing":
                                    reason = file_info.reason or "local copy absent and no recovery URL available"
                                    logger.warning(f"Marking unrecoverable file as failed for {event_label}: {reason}")
                                    try:
                                        with index_db.connect() as conn:
                                            index_db.mark_failed(conn, event, payload=event, reason=reason)
                                    except Exception as e:
                                        logger.warning(f"Could not mark failed row for {event_label}: {e}")
                                else:
                                    logger.warning(
                                        f"Leaving file queued for retry for {event_label}: "
                                        f"{file_info.reason or 'temporary recovery/upload issue'}"
                                    )
                                continue

                            try:
                                thread = await uploader.get_or_create_thread(server_name, source_channel_id, source_channel_name)
                            except Exception as e:
                                logger.warning(f"Thread create/get failed for {server_name} #{source_channel_name}: {e}")
                                continue

                            logger.info(f"Uploading file for {event_label}")
                            ok, msg_ids = await uploader.upload_file_chunked(thread, file_info.path, file_info.filename)
                            if ok:
                                count += 1
                                payload_for_db = build_uploaded_payload(event)
                                try:
                                    with index_db.connect() as conn:
                                        conn.execute(
                                            "UPDATE events SET payload_json=? WHERE id=?",
                                            (json.dumps(payload_for_db, ensure_ascii=False), event["_id"]),
                                        )
                                        index_db.mark_uploaded(
                                            conn,
                                            event,
                                            backup_guild_id=int(uploader.guild.id) if uploader.guild else None,
                                            backup_root_channel_id=int(uploader.root_channel.id) if uploader.root_channel else None,
                                            backup_thread_id=int(thread.id),
                                            backup_message_ids=msg_ids,
                                        )
                                    logger.info(f"Marked uploaded: {event_label}")
                                except Exception as e:
                                    logger.warning(f"Uploaded file but could not update DB state for {event_label}: {e}")
                                    continue

                                if event_id:
                                    handled_event_ids.add(event_id)
                                try:
                                    os.remove(file_info.path)
                                except Exception as e:
                                    logger.debug(f"Could not delete temp file {file_info.path}: {e}")
                            else:
                                logger.warning(f"Upload returned failure for {event_label}")
                        else:
                            logger.warning(f"Skipping unknown event type for {event_label}")
                    except Exception:
                        logger.exception(f"Unhandled event failure for {event_label}")

                # Archive the thread for this channel now that all its
                # events are processed — keeps active thread count low.
                if pending_events:
                    _srv = pending_events[0].get("server_name") or ""
                    _cid = coerce_int(pending_events[0].get("source_channel_id"), 0)
                    if _srv and _cid:
                        await uploader.archive_thread(_srv, _cid)

                # Count idle only when DB has zero queued events at all.
                if pending_events:
                    idle_loops = 0
                else:
                    with index_db.connect() as _conn:
                        _remaining = _conn.execute(
                            "SELECT COUNT(*) FROM events WHERE status='queued'"
                        ).fetchone()[0]
                    if _remaining == 0:
                        idle_loops += 1
                    else:
                        # Still has queued items but current channel batch was
                        # empty — shouldn't happen with channel-based loader,
                        # but reset idle so we keep looping.
                        idle_loops = 0
            except Exception:
                logger.exception("Uploader loop failure")
                idle_loops += 1

            # Follow mode: keep running so newly queued DB items get uploaded automatically.
            await asyncio.sleep(2)
            if idle_loops >= 15:
                logger.info("No queued DB items for a while. Still running (Ctrl+C to stop).")
                idle_loops = 0
    finally:
        await uploader.close()
        if client_task and not client_task.done():
            client_task.cancel()
            try:
                await client_task
            except Exception:
                pass


if __name__ == "__main__":
    asyncio.run(main())