import asyncio
import logging
import os
from typing import Dict, Optional


if __name__ == "__main__":
    from backup_core.config import enforce_expected_venv

    enforce_expected_venv(".venv_scrape", "run_scrape.bat", __file__)


import aiohttp
import discord

from backup_core.config import load_follow_poll_seconds, load_servers_config
from backup_core.events import build_backup_message_text, safe_channel_name
from backup_core.downloads import download_attachment_to_temp, download_media_url_to_temp
from backup_core.media import extract_media_urls_from_text, infer_media_type_from_url
from backup_core.queueing import append_queue_event, get_channel_tracking_key, update_channel_tracking
from backup_core.state import load_scrape_tracking, save_scrape_tracking

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


class DiscordScraper:
    def __init__(self, server_name: str, guild_id: int, token: str, server_config: Dict = None):
        self.server_name = server_name
        self.guild_id = int(guild_id)
        self.token = token
        self.server_config = server_config or {}
        self.client: Optional[discord.Client] = None
        self.ready_event = asyncio.Event()
        self.session: Optional[aiohttp.ClientSession] = None

    def setup_client(self):
        # discord.py-self (self-bot library) does not use Intents the same way
        # as discord.py — calling discord.Intents causes AttributeError.
        # The self-bot library receives all content by default as a user client.
        self.client = discord.Client()

        @self.client.event
        async def on_ready():
            logger.info(f"[{self.server_name}] ✓ Discord connection established")
            self.ready_event.set()

    async def connect(self, max_retries=5):
        for attempt in range(max_retries):
            try:
                logger.info(f"[{self.server_name}] Connecting (attempt {attempt + 1}/{max_retries})...")
                self.setup_client()
                connect_task = asyncio.create_task(self.client.start(self.token))
                try:
                    await asyncio.wait_for(self.ready_event.wait(), timeout=30)
                    logger.info(f"[{self.server_name}] ✓ Connected successfully")
                    return connect_task
                except asyncio.TimeoutError:
                    logger.warning(f"[{self.server_name}] Connection timeout, retrying...")
                    try:
                        await self.client.close()
                    except Exception:
                        pass
                    connect_task.cancel()
                    try:
                        await connect_task
                    except asyncio.CancelledError:
                        pass
                    await asyncio.sleep(2)
            except Exception as e:
                logger.error(f"[{self.server_name}] Connection failed: {e}")
                try:
                    if self.client:
                        await self.client.close()
                except Exception:
                    pass
                await asyncio.sleep(2)
        raise Exception(f"[{self.server_name}] Failed to connect after {max_retries} attempts")

    async def download_attachment_temp(self, attachment) -> Optional[str]:
        if not self.session:
            self.session = aiohttp.ClientSession()
        path = await download_attachment_to_temp(self.session, attachment)
        return str(path) if path else None

    async def download_embed_media(self, url: str, message_id: int, media_type: str) -> Optional[str]:
        if not self.session:
            self.session = aiohttp.ClientSession()
        path = await download_media_url_to_temp(
            self.session,
            url,
            message_id=message_id,
            media_type=media_type,
        )
        return str(path) if path else None

    async def scrape_and_enqueue_messages(self):
        guild = self.client.get_guild(self.guild_id)
        if not guild:
            raise Exception(f"Guild {self.guild_id} not found")

        # FIX: scrape every channel type that can contain messages — not just
        # TextChannel. This includes threads (active and archived), voice channels
        # with text chat, forum channel posts, and stage channels.
        skip_channel_ids = set(self.server_config.get("skip_channels", []) or [])

        scrapeable_types = (
            discord.TextChannel,
            discord.VoiceChannel,
            discord.StageChannel,
        )
        text_channels = [
            c for c in guild.channels
            if isinstance(c, scrapeable_types) and c.id not in skip_channel_ids
        ]

        # Also collect all active threads across every text/forum channel
        all_threads: list = []
        for channel in guild.channels:
            if channel.id in skip_channel_ids:
                continue
            if isinstance(channel, (discord.TextChannel, discord.ForumChannel)):
                try:
                    for thread in channel.threads:
                        if thread.id not in skip_channel_ids:
                            all_threads.append(thread)
                except Exception:
                    pass
            # Fetch archived threads too — these are NOT in channel.threads
            if isinstance(channel, (discord.TextChannel, discord.ForumChannel)):
                try:
                    async for thread in channel.archived_threads(limit=None):
                        if thread.id not in skip_channel_ids:
                            all_threads.append(thread)
                except Exception:
                    pass

        all_scrapeable = list(text_channels) + all_threads

        tracking = load_scrape_tracking()
        logger.info(f"[{self.server_name}] Scraping messages from {len(all_scrapeable)} channels/threads...")

        for idx, source_channel in enumerate(all_scrapeable, 1):
            logger.info(f"[{self.server_name}] [{idx}/{len(all_scrapeable)}] #{source_channel.name}...")
            try:
                tracking_key = get_channel_tracking_key(self.server_name, source_channel.id)
                channel_tracking = tracking.get(tracking_key)
                uploaded_attachment_ids = set((channel_tracking or {}).get("uploaded_attachment_ids") or [])
                uploaded_embed_media_keys = set((channel_tracking or {}).get("uploaded_embed_media_keys") or [])

                if channel_tracking:
                    after_message_id = int(channel_tracking.get("last_message_id", 0))
                else:
                    after_message_id = 0

                last_message_id = 0
                message_count = 0
                attachment_count = 0
                embed_count = 0
                history_kwargs = {"limit": None, "oldest_first": True}
                if after_message_id:
                    history_kwargs["after"] = discord.Object(id=after_message_id)

                async for message in source_channel.history(**history_kwargs):
                    if after_message_id and message.id <= after_message_id:
                        continue

                    last_message_id = max(last_message_id, message.id)

                    author = str(message.author) if message.author else "Unknown"
                    raw_content = message.content or ""
                    # FIX: use raw_content always — clean_content strips @everyone, @here,
                    # role/user/channel mentions, replacing them with sanitized text.
                    # We want the exact original text the user typed, nothing altered.
                    content = raw_content
                    system_content = getattr(message, "system_content", "") or ""
                    source_embeds = [e.to_dict() for e in (message.embeds or [])] if getattr(message, "embeds", None) else []
                    sticker_names = [
                        str(getattr(sticker, "name", "") or "").strip()
                        for sticker in (getattr(message, "stickers", None) or [])
                        if str(getattr(sticker, "name", "") or "").strip()
                    ]
                    reaction_summaries = []
                    for reaction in getattr(message, "reactions", None) or []:
                        emoji = str(getattr(reaction, "emoji", "") or "").strip()
                        count = getattr(reaction, "count", 0)
                        if emoji:
                            reaction_summaries.append({"emoji": emoji, "count": int(count or 0)})
                    content_media_urls = extract_media_urls_from_text(raw_content)
                    # FIX: always enqueue every message — the old condition
                    # `if content or system_content or has_media or ...` would
                    # silently drop messages that existed but had none of those
                    # fields (e.g. a message that was purely an embed with no
                    # text, no downloadable media, and no attachments). Every
                    # message that Discord gives us must appear in the backup.
                    text = build_backup_message_text(
                        author,
                        content,
                        source_embeds=source_embeds,
                        sticker_names=sticker_names,
                        reactions=reaction_summaries,
                        system_content=system_content,
                    )
                    append_queue_event(
                        {
                            "type": "message",
                            "server_name": self.server_name,
                            "source_guild_id": self.guild_id,
                            "source_channel_id": source_channel.id,
                            "source_channel_name": source_channel.name,
                            "source_message_id": message.id,
                            "source_author": author,
                            "source_created_at": message.created_at.isoformat() if getattr(message, "created_at", None) else None,
                            "source_embeds": source_embeds,
                            "source_reactions": reaction_summaries,
                            "dest_channel_name": safe_channel_name(source_channel.name),
                            "text": text,
                        }
                    )
                    message_count += 1

                    for attachment in message.attachments:
                        if attachment.id in uploaded_attachment_ids:
                            continue
                        temp_path = await self.download_attachment_temp(attachment)
                        if temp_path:
                            append_queue_event(
                                {
                                    "type": "file",
                                    "server_name": self.server_name,
                                    "source_guild_id": self.guild_id,
                                    "source_channel_id": source_channel.id,
                                    "source_channel_name": source_channel.name,
                                    "source_message_id": message.id,
                                    "source_attachment_id": attachment.id,
                                    "source_attachment_url": attachment.url,
                                    "dest_channel_name": safe_channel_name(source_channel.name),
                                    "local_path": temp_path,
                                    "filename": attachment.filename,
                                    "size": getattr(attachment, "size", None),
                                }
                            )
                            uploaded_attachment_ids.add(attachment.id)
                            attachment_count += 1

                    for media_url in content_media_urls:
                        media_type = infer_media_type_from_url(media_url)
                        media_key = f"content::{media_url}"
                        if media_key in uploaded_embed_media_keys:
                            continue
                        temp_path = await self.download_embed_media(media_url, message.id, media_type)
                        if temp_path:
                            append_queue_event(
                                {
                                    "type": "file",
                                    "server_name": self.server_name,
                                    "source_guild_id": self.guild_id,
                                    "source_channel_id": source_channel.id,
                                    "source_channel_name": source_channel.name,
                                    "source_message_id": message.id,
                                    "source_embed_url": media_url,
                                    "dest_channel_name": safe_channel_name(source_channel.name),
                                    "local_path": temp_path,
                                    "filename": os.path.basename(temp_path),
                                }
                            )
                            uploaded_embed_media_keys.add(media_key)
                            embed_count += 1

                    for embed in message.embeds:
                        # images
                        if embed.image and embed.image.url:
                            key = f"image::{embed.image.url}"
                            if key not in uploaded_embed_media_keys:
                                temp_path = await self.download_embed_media(embed.image.url, message.id, "image")
                                if temp_path:
                                    append_queue_event(
                                        {
                                            "type": "file",
                                            "server_name": self.server_name,
                                            "source_guild_id": self.guild_id,
                                            "source_channel_id": source_channel.id,
                                            "source_channel_name": source_channel.name,
                                            "source_message_id": message.id,
                                            "source_embed_url": embed.image.url,
                                            "dest_channel_name": safe_channel_name(source_channel.name),
                                            "local_path": temp_path,
                                            "filename": os.path.basename(temp_path),
                                        }
                                    )
                                    uploaded_embed_media_keys.add(key)
                                    embed_count += 1

                        # thumbnails
                        if embed.thumbnail and embed.thumbnail.url:
                            key = f"thumbnail::{embed.thumbnail.url}"
                            if key not in uploaded_embed_media_keys:
                                temp_path = await self.download_embed_media(embed.thumbnail.url, message.id, "thumbnail")
                                if temp_path:
                                    append_queue_event(
                                        {
                                            "type": "file",
                                            "server_name": self.server_name,
                                            "source_guild_id": self.guild_id,
                                            "source_channel_id": source_channel.id,
                                            "source_channel_name": source_channel.name,
                                            "source_message_id": message.id,
                                            "source_embed_url": embed.thumbnail.url,
                                            "dest_channel_name": safe_channel_name(source_channel.name),
                                            "local_path": temp_path,
                                            "filename": os.path.basename(temp_path),
                                        }
                                    )
                                    uploaded_embed_media_keys.add(key)
                                    embed_count += 1

                        # videos
                        if embed.video and embed.video.url:
                            key = f"video::{embed.video.url}"
                            if key not in uploaded_embed_media_keys:
                                temp_path = await self.download_embed_media(embed.video.url, message.id, "video")
                                if temp_path:
                                    append_queue_event(
                                        {
                                            "type": "file",
                                            "server_name": self.server_name,
                                            "source_guild_id": self.guild_id,
                                            "source_channel_id": source_channel.id,
                                            "source_channel_name": source_channel.name,
                                            "source_message_id": message.id,
                                            "source_embed_url": embed.video.url,
                                            "dest_channel_name": safe_channel_name(source_channel.name),
                                            "local_path": temp_path,
                                            "filename": os.path.basename(temp_path),
                                        }
                                    )
                                    uploaded_embed_media_keys.add(key)
                                    embed_count += 1

                    # tiny delay to reduce API pressure
                    await asyncio.sleep(0.05)

                if last_message_id:
                    update_channel_tracking(
                        tracking,
                        self.server_name,
                        source_channel.id,
                        last_message_id,
                        uploaded_attachment_ids=sorted(uploaded_attachment_ids),
                        uploaded_embed_media_keys=sorted(uploaded_embed_media_keys),
                    )
                    save_scrape_tracking(tracking)

                logger.info(
                    f"[{self.server_name}] ✓ #{source_channel.name}: {message_count} messages enqueued, "
                    f"{attachment_count} attachments enqueued, {embed_count} embed files enqueued"
                )

            except discord.Forbidden:
                logger.warning(f"[{self.server_name}] Cannot access #{source_channel.name} - permission denied")
            except Exception as e:
                logger.warning(f"[{self.server_name}] Channel error: {e}")

            await asyncio.sleep(0.5)

    async def run(self):
        connect_task = None
        try:
            logger.info(f"\n{'='*70}")
            logger.info(f"[{self.server_name}] STARTING SCRAPE (enqueue mode)")
            logger.info(f"{'='*70}")
            connect_task = await self.connect()
            await asyncio.sleep(1)
            await self.scrape_and_enqueue_messages()
            logger.info(f"[{self.server_name}] ✓ COMPLETE")
        finally:
            if self.session:
                try:
                    await self.session.close()
                except Exception:
                    pass
            try:
                if self.client:
                    await self.client.close()
            except Exception:
                pass
            if connect_task and not connect_task.done():
                connect_task.cancel()
                try:
                    await connect_task
                except Exception:
                    pass


async def main():
    poll_seconds = load_follow_poll_seconds()
    cycle = 0
    while True:
        cycle += 1
        servers = load_servers_config()
        logger.info(f"\n{'='*70}")
        logger.info(f"SCRAPE CYCLE {cycle} | {len(servers)} configured server(s)")
        logger.info(f"{'='*70}")
        for idx, server_config in enumerate(servers, 1):
            scraper = DiscordScraper(
                server_config["name"],
                server_config["guild_id"],
                server_config["token"],
                server_config,
            )
            logger.info(f"\n[SERVER {idx}/{len(servers)}] {server_config['name']}")
            try:
                await scraper.run()
            except Exception as e:
                logger.warning(f"[{server_config['name']}] Scrape cycle failed: {e}")
            if idx < len(servers):
                await asyncio.sleep(5)

        logger.info(f"Scrape cycle {cycle} complete. Sleeping {poll_seconds}s before checking for new items.")
        await asyncio.sleep(poll_seconds)


if __name__ == "__main__":
    asyncio.run(main())