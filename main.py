import discord
import asyncio
import datetime
import logging
from typing import List, Dict, Optional, Tuple
import json
import os
import aiohttp
from pathlib import Path
import io

# Setup logging with timestamps
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Config
CONFIG_FILE = "servers.json"
TRACKING_FILE = "scrape_tracking.json"
BACKUP_SERVER_ID = 1483351898068091014  # Discord server where data will be uploaded
MAX_FILE_SIZE = 25 * 1024 * 1024  # Discord 25MB file limit
CHUNK_SIZE = 20 * 1024 * 1024  # 20MB chunks for large files

# Global Discord client for uploading
backup_client = None
backup_guild = None
category_channels = {}  # Cache for created categories

def load_tracking_data() -> Dict:
    """Load channel scraping tracking data"""
    if not os.path.exists(TRACKING_FILE):
        return {}
    
    try:
        with open(TRACKING_FILE, 'r') as f:
            return json.load(f)
    except Exception as e:
        logger.warning(f"Could not load tracking file: {e}")
        return {}

def save_tracking_data(tracking: Dict):
    """Save channel scraping tracking data"""
    try:
        with open(TRACKING_FILE, 'w') as f:
            json.dump(tracking, f, indent=2)
    except Exception as e:
        logger.error(f"Failed to save tracking data: {e}")

def get_channel_tracking_key(server_name: str, channel_id: int) -> str:
    """Generate tracking key for a channel's scrape progress."""
    return f"{server_name}::{channel_id}"

def get_file_tracking_key(server_name: str, channel_id: int, message_id: int, filename: str) -> str:
    """Generate tracking key for an uploaded file (legacy / optional)."""
    return f"{server_name}::{channel_id}::{message_id}::{filename}"

def update_channel_tracking(
    tracking: Dict,
    server_name: str,
    channel_id: int,
    last_message_id: int,
    uploaded_attachment_ids: Optional[list] = None,
    uploaded_embed_media_keys: Optional[list] = None,
):
    """Update per-channel scrape progress."""
    key = get_channel_tracking_key(server_name, channel_id)
    entry = tracking.get(key) or {"server_name": server_name, "channel_id": channel_id}
    entry["last_message_id"] = int(last_message_id) if last_message_id else 0
    entry["last_scraped_at"] = datetime.datetime.now().isoformat()
    if uploaded_attachment_ids is not None:
        entry["uploaded_attachment_ids"] = uploaded_attachment_ids
    if uploaded_embed_media_keys is not None:
        entry["uploaded_embed_media_keys"] = uploaded_embed_media_keys
    tracking[key] = entry

def is_file_uploaded(tracking: Dict, server_name: str, channel_id: int, message_id: int, filename: str) -> bool:
    """Check if a file has already been uploaded"""
    key = get_file_tracking_key(server_name, channel_id, message_id, filename)
    return key in tracking

def mark_file_uploaded(tracking: Dict, server_name: str, channel_id: int, message_id: int, filename: str, file_size: int):
    """Mark a file as uploaded"""
    key = get_file_tracking_key(server_name, channel_id, message_id, filename)
    tracking[key] = {
        "server_name": server_name,
        "channel_id": channel_id,
        "message_id": message_id,
        "filename": filename,
        "file_size": file_size,
        "uploaded_at": datetime.datetime.now().isoformat()
    }

def load_config() -> Dict:
    """Load full configuration from servers.json."""
    if not os.path.exists(CONFIG_FILE):
        raise FileNotFoundError(f"{CONFIG_FILE} not found. Please create it with server definitions.")
    
    with open(CONFIG_FILE, 'r') as f:
        return json.load(f)

def load_servers_config() -> List[Dict]:
    """Load server list from servers.json."""
    config = load_config()
    logger.info(f"✓ Loaded {len(config['servers'])} servers from {CONFIG_FILE}")
    return config["servers"]


async def setup_backup_server():
    """Setup Discord client for backup server and prepare guild"""
    global backup_client, backup_guild
    
    config = load_config()
    servers = config.get("servers") or []
    if not servers:
        raise Exception("No servers configured")

    backup_cfg = config.get("backup") or {}
    backup_token = config.get("backup_token") or backup_cfg.get("token") or servers[0].get("token")
    backup_server_id = backup_cfg.get("server_id") or config.get("backup_server_id") or BACKUP_SERVER_ID

    if not backup_token:
        raise Exception("No backup token configured. Add backup.token (or backup_token) to servers.json.")
    
    backup_client = discord.Client()
    
    ready_event = asyncio.Event()
    
    @backup_client.event
    async def on_ready():
        nonlocal ready_event
        logger.info(f"✓ Connected to backup server")
        ready_event.set()
    
    # Start client
    start_task = asyncio.create_task(backup_client.start(backup_token))
    
    try:
        await asyncio.wait_for(ready_event.wait(), timeout=30)
        
        # Now get the guild
        backup_guild = backup_client.get_guild(int(backup_server_id))
        if not backup_guild:
            raise Exception(f"Backup server {backup_server_id} not found or bot not in it")
        
        logger.info(f"✓ Backup server ready: {backup_guild.name}")
        logger.info(f"✓ Ready to upload scraped data")
        
        # Return task so main function can keep it alive
        return start_task
    except Exception as e:
        logger.error(f"Backup server setup failed: {e}")
        start_task.cancel()
        try:
            await start_task
        except asyncio.CancelledError:
            pass
        raise


async def get_or_create_category(server_name: str, category_num: int = 1) -> discord.CategoryChannel:
    """Get or create a category for a server, with support for multiple categories (50 channel limit per category)"""
    global category_channels
    
    # Base category name with number suffix if not the first
    base_name = f"📦 {server_name[:35]}"  # Shortened to leave room for " - X" suffix
    if category_num == 1:
        category_name = base_name
    else:
        category_name = f"{base_name} - {category_num}"
    
    # Check cache first
    if category_name in category_channels:
        return category_channels[category_name]
    
    # Look for existing category
    for category in backup_guild.categories:
        if category.name.lower() == category_name.lower():
            category_channels[category_name] = category
            return category
    
    # Create new category
    logger.info(f"Creating category: {category_name}")
    try:
        category = await backup_guild.create_category(category_name)
        category_channels[category_name] = category
        await asyncio.sleep(1)  # Rate limit
        return category
    except Exception as e:
        logger.error(f"Failed to create category {category_name}: {e}")
        raise


async def get_or_create_channel(server_name: str, category_ref: dict, channel_name: str) -> discord.TextChannel:
    """Get or create a channel in a category, creating new category if current one is full (50 channels limit)"""
    # Sanitize channel name
    safe_name = channel_name.replace(" ", "-").lower()[:100]
    
    # Get or create appropriate category
    while True:
        category = category_ref['category']
        
        # Look for existing channel in current category
        for channel in category.channels:
            if channel.name == safe_name:
                return channel
        
        # Check if category is full (50 channels limit)
        if len(category.channels) >= 50:
            # Create new category
            category_ref['num'] += 1
            logger.warning(f"Category full ({len(category.channels)} channels), creating new category #{category_ref['num']}")
            category = await get_or_create_category(server_name, category_ref['num'])
            category_ref['category'] = category
            continue  # Try again with new category
        
        # Create new channel in current category
        logger.info(f"Creating channel: #{safe_name} in {category.name}")
        try:
            channel = await category.create_text_channel(safe_name)
            await asyncio.sleep(1)  # Rate limit
            return channel
        except Exception as e:
            logger.error(f"Failed to create channel {safe_name}: {e}")
            raise


async def upload_file_chunked(channel: discord.TextChannel, file_path: str, filename: str):
    """Upload a file, chunking if necessary"""
    try:
        file_size = os.path.getsize(file_path)
        
        if file_size <= MAX_FILE_SIZE:
            # Single file upload
            with open(file_path, 'rb') as f:
                file_obj = discord.File(f, filename)
                await channel.send(file=file_obj)
            logger.info(f"✓ Uploaded: {filename} ({file_size} bytes)")
        else:
            # Chunk large files
            chunk_count = (file_size // CHUNK_SIZE) + (1 if file_size % CHUNK_SIZE else 0)
            logger.info(f"Chunking {filename} into {chunk_count} parts ({file_size} bytes total)")
            
            with open(file_path, 'rb') as f:
                for chunk_idx in range(chunk_count):
                    chunk_data = f.read(CHUNK_SIZE)
                    chunk_filename = f"{filename}.part{chunk_idx + 1}of{chunk_count}"
                    
                    file_obj = discord.File(io.BytesIO(chunk_data), chunk_filename)
                    await channel.send(file=file_obj)
                    logger.info(f"✓ Uploaded chunk {chunk_idx + 1}/{chunk_count}: {chunk_filename}")
                    await asyncio.sleep(1)  # Rate limit
    
    except Exception as e:
        logger.error(f"Failed to upload {filename}: {e}")


async def upload_message_data(channel: discord.TextChannel, message_data: dict, attachments: list, embeds: list):
    """Upload message data and all media"""
    try:
        # Send message content as text
        author = message_data.get('author_name', 'Unknown')
        content = message_data.get('content', '(no content)')
        
        if content:
            # Send the actual message content
            msg_text = f"**{author}**: {content}"
            if len(msg_text) > 2000:
                msg_text = msg_text[:1997] + "..."
            await channel.send(msg_text)
            logger.debug(f"Uploaded message from {author}")
        
        return True
    
    except Exception as e:
        logger.error(f"Failed to upload message data: {e}")
        return False


async def cleanup_backup_client():
    """Cleanup backup Discord connection"""
    global backup_client
    if backup_client:
        try:
            await backup_client.close()
            logger.info("✓ Backup client closed")
        except Exception as e:
            logger.debug(f"Backup client close error: {e}")

class DiscordScraper:
    def __init__(self, server_name: str, guild_id: int, token: str, server_config: Dict = None):
        self.server_name = server_name
        self.guild_id = guild_id
        self.token = token
        self.server_config = server_config or {}
        self.client = None
        self.ready_event = asyncio.Event()
        self.session = None
        
        # Backup server category and channels
        self.backup_category_ref = {'category': None, 'num': 1}  # Track category and number for 50-channel limit
        self.backup_channels = {}  # channel_name -> channel object
        
    def setup_client(self):
        """Setup Discord client and event handlers"""
        self.client = discord.Client()
        
        @self.client.event
        async def on_ready():
            logger.info(f"[{self.server_name}] ✓ Discord connection established")
            self.ready_event.set()

    async def setup_backup_channels(self):
        """Create or get category and channels for this server in backup server"""
        try:
            if not backup_guild:
                raise Exception("ERROR: Backup server not ready! Make sure the bot token is correct and the bot is in the backup server.")
            
            logger.info(f"[{self.server_name}] Setting up backup channels in: {backup_guild.name}...")
            
            # Get or create initial category for this server
            category = await get_or_create_category(self.server_name, 1)
            self.backup_category_ref['category'] = category
            self.backup_category_ref['num'] = 1
            
            # Create general info channels
            info_channels = ["📋-info", "👥-members", "🏷️-roles"]
            for channel_name in info_channels:
                channel = await get_or_create_channel(self.server_name, self.backup_category_ref, channel_name)
                self.backup_channels[channel_name] = channel
                await asyncio.sleep(0.5)
            
            logger.info(f"[{self.server_name}] ✓ Backup channels setup complete")
        except Exception as e:
            logger.error(f"[{self.server_name}] Failed to setup backup channels: {e}")
            raise

    async def download_attachment_temp(self, attachment) -> Optional[str]:
        """Download attachment temporarily for re-uploading to Discord"""
        try:
            temp_dir = Path("temp_downloads")
            temp_dir.mkdir(exist_ok=True)
            
            filepath = temp_dir / f"{attachment.id}_{attachment.filename}"
            
            # Skip if already downloaded
            if filepath.exists():
                return str(filepath)
            
            # Download
            if not self.session:
                self.session = aiohttp.ClientSession()
            
            async with self.session.get(attachment.url, timeout=aiohttp.ClientTimeout(total=300)) as resp:
                if resp.status == 200:
                    with open(filepath, 'wb') as f:
                        f.write(await resp.read())
                    logger.debug(f"[{self.server_name}] Downloaded: {attachment.filename}")
                    return str(filepath)
        except Exception as e:
            logger.debug(f"[{self.server_name}] Temp download failed: {e}")
        
        return None

    async def download_embed_media(self, url: str, message_id: int, media_type: str) -> Optional[str]:
        """Download embed media (images, videos) temporarily"""
        try:
            if not url:
                return None
            
            temp_dir = Path("temp_downloads")
            temp_dir.mkdir(exist_ok=True)
            
            # Generate filename
            url_hash = str(hash(url))[-8:].lstrip('-')
            ext = url.split('.')[-1].split('?')[0][:10] if '.' in url else 'bin'
            filename = f"{message_id}_{media_type}_{url_hash}.{ext}"
            filepath = temp_dir / filename
            
            # Skip if already downloaded
            if filepath.exists():
                return str(filepath)
            
            # Download
            if not self.session:
                self.session = aiohttp.ClientSession()
            
            async with self.session.get(url, timeout=aiohttp.ClientTimeout(total=300)) as resp:
                if resp.status == 200:
                    with open(filepath, 'wb') as f:
                        f.write(await resp.read())
                    logger.debug(f"[{self.server_name}] Downloaded embed {media_type}: {filename}")
                    return str(filepath)
        except Exception as e:
            logger.debug(f"[{self.server_name}] Embed media download failed: {e}")
        
        return None

    async def connect(self, max_retries=5):
        """Connect to Discord with retry logic"""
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
                    except:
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
                except:
                    pass
                await asyncio.sleep(2)
        
        raise Exception(f"[{self.server_name}] Failed to connect after {max_retries} attempts")

    async def scrape_and_upload_guild_data(self, guild_id: int):
        """Scrape channels, roles and upload info"""
        try:
            guild = self.client.get_guild(guild_id)
            if not guild:
                raise Exception(f"Guild {guild_id} not found")

            logger.info(f"[{self.server_name}] Scraping server info...")

            # Prepare server info embed
            info_embed = discord.Embed(
                title=f"📊 Server: {guild.name}",
                color=discord.Color.green()
            )
            info_embed.add_field(name="Server ID", value=str(guild.id))
            info_embed.add_field(name="Members", value=str(len(guild.members)))
            info_embed.add_field(name="Channels", value=str(len(guild.channels)))
            info_embed.add_field(name="Roles", value=str(len(guild.roles)))
            
            # Upload to info channel
            info_channel = self.backup_channels.get("📋-info")
            if info_channel:
                await info_channel.send(embed=info_embed)
                logger.info(f"[{self.server_name}] ✓ Server info uploaded")

        except Exception as e:
            logger.error(f"[{self.server_name}] Guild data scrape error: {e}")

    async def scrape_and_upload_members(self, guild_id: int):
        """Scrape members and upload to backup server"""
        try:
            guild = self.client.get_guild(guild_id)
            if not guild:
                raise Exception(f"Guild {guild_id} not found")

            logger.info(f"[{self.server_name}] Fetching members...")
            
            try:
                await guild.chunk()
            except Exception as e:
                logger.warning(f"[{self.server_name}] Chunk failed: {e}")
            
            members_data = {}
            
            for member in guild.members:
                try:
                    members_data[str(member.id)] = {
                        "id": member.id,
                        "username": str(member),
                        "bot": member.bot,
                        "joined_at": member.joined_at.isoformat() if member.joined_at else None
                    }
                except Exception as e:
                    logger.debug(f"[{self.server_name}] Member error: {e}")
            
            logger.info(f"[{self.server_name}] ✓ {len(members_data)} members collected")
            
            # Upload as JSON file
            members_channel = self.backup_channels.get("👥-members")
            if members_channel and members_data:
                members_json = json.dumps(members_data, indent=2)
                file_obj = discord.File(
                    io.BytesIO(members_json.encode()),
                    filename="members.json"
                )
                await members_channel.send(f"**Total Members: {len(members_data)}**", file=file_obj)
                logger.info(f"[{self.server_name}] ✓ Members file uploaded")

        except Exception as e:
            logger.error(f"[{self.server_name}] Members scrape error: {e}")

    async def scrape_and_upload_messages(self, guild_id: int):
        """Scrape messages from all channels and upload to backup server (only new messages)"""
        try:
            guild = self.client.get_guild(guild_id)
            if not guild:
                raise Exception(f"Guild {guild_id} not found")

            text_channels = [c for c in guild.channels if isinstance(c, discord.TextChannel)]
            
            # Filter out skipped channels by ID
            skip_channel_ids = self.server_config.get('skip_channels', [])
            text_channels = [c for c in text_channels if c.id not in skip_channel_ids]
            
            # Load tracking data
            tracking = load_tracking_data()
            
            logger.info(f"[{self.server_name}] Scraping messages from {len(text_channels)} channels...")

            for idx, source_channel in enumerate(text_channels, 1):
                logger.info(f"[{self.server_name}] [{idx}/{len(text_channels)}] #{source_channel.name}...")
                
                try:
                    # Get or create backup channel for this source channel (handles 50-channel limit)
                    backup_channel = await get_or_create_channel(self.server_name, self.backup_category_ref, source_channel.name)
                    
                    # Check tracking data
                    tracking_key = get_channel_tracking_key(self.server_name, source_channel.id)
                    channel_tracking = tracking.get(tracking_key)
                    uploaded_attachment_ids = set((channel_tracking or {}).get("uploaded_attachment_ids") or [])
                    uploaded_embed_media_keys = set((channel_tracking or {}).get("uploaded_embed_media_keys") or [])
                    
                    # Determine starting point for scraping
                    if channel_tracking:
                        last_scraped = channel_tracking.get('last_scraped_at') or channel_tracking.get('last_scraped') or 'unknown'
                        logger.info(f"[{self.server_name}] ↻ Channel already scraped on {last_scraped}")
                        # Only scrape messages after the last scraped message
                        after_message_id = int(channel_tracking.get('last_message_id', 0))
                    else:
                        logger.info(f"[{self.server_name}] ✨ First time scraping this channel")
                        after_message_id = None
                    
                    message_count = 0
                    attachment_count = 0
                    embed_count = 0
                    first_message_id = None
                    last_message_id = None
                    
                    # Scrape messages from this channel
                    try:
                        # Fetch all messages, but we'll manually skip those already processed
                        async for message in source_channel.history(limit=None):
                            try:
                                # Skip messages we've already processed
                                if after_message_id:
                                    if message.id <= after_message_id:
                                        logger.debug(f"[{self.server_name}] Skipping old message: {message.id}")
                                        continue
                                    # Once we pass old messages, we're in new content
                                
                                # Track first and last message IDs
                                if first_message_id is None:
                                    first_message_id = message.id
                                last_message_id = max(last_message_id or 0, message.id)
                                
                                logger.debug(f"[{self.server_name}] Processing message {message.id} with {len(message.attachments)} attachments")
                                
                                # Upload message content
                                message_data = {
                                    "id": message.id,
                                    "author_id": message.author.id,
                                    "author_name": str(message.author),
                                    "content": message.content or "(empty)",
                                    "timestamp": message.created_at.isoformat(),
                                }
                                
                                await upload_message_data(
                                    backup_channel,
                                    message_data,
                                    [],
                                    []
                                )
                                message_count += 1
                                
                                # Download and upload ALL attachments
                                for attachment in message.attachments:
                                    try:
                                        if attachment.id in uploaded_attachment_ids:
                                            logger.info(f"[{self.server_name}] ⊘ SKIPPING already-uploaded file: {attachment.filename} (ID: {attachment.id})")
                                            continue

                                        logger.debug(f"[{self.server_name}] Downloading attachment: {attachment.filename}")
                                        
                                        # Download temporarily
                                        temp_path = await self.download_attachment_temp(attachment)
                                        
                                        if temp_path:
                                            # Upload to Discord backup server
                                            logger.info(f"[{self.server_name}] ↑ NEW FILE: Uploading {attachment.filename} ({attachment.size} bytes)")
                                            await upload_file_chunked(backup_channel, temp_path, attachment.filename)
                                            uploaded_attachment_ids.add(attachment.id)
                                            attachment_count += 1
                                            await asyncio.sleep(0.5)
                                    
                                    except Exception as e:
                                        logger.warning(f"[{self.server_name}] Attachment upload error for {attachment.filename}: {e}")
                                
                                # Download and upload embed media
                                for embed_idx, embed in enumerate(message.embeds):
                                    try:
                                        # Download embed images
                                        if embed.image and embed.image.url:
                                            logger.debug(f"[{self.server_name}] Downloading embed image")
                                            media_key = f"image::{embed.image.url}"
                                            if media_key in uploaded_embed_media_keys:
                                                continue
                                            temp_path = await self.download_embed_media(embed.image.url, message.id, "image")
                                            if temp_path:
                                                filename = f"embed_{message.id}_{embed_idx}_image.{temp_path.split('.')[-1]}"
                                                logger.info(f"[{self.server_name}] Uploading embed image: {filename}")
                                                await upload_file_chunked(backup_channel, temp_path, filename)
                                                uploaded_embed_media_keys.add(media_key)
                                                embed_count += 1
                                                await asyncio.sleep(0.5)
                                        
                                        # Download embed thumbnails
                                        if embed.thumbnail and embed.thumbnail.url:
                                            logger.debug(f"[{self.server_name}] Downloading embed thumbnail")
                                            media_key = f"thumbnail::{embed.thumbnail.url}"
                                            if media_key in uploaded_embed_media_keys:
                                                continue
                                            temp_path = await self.download_embed_media(embed.thumbnail.url, message.id, "thumbnail")
                                            if temp_path:
                                                filename = f"embed_{message.id}_{embed_idx}_thumbnail.{temp_path.split('.')[-1]}"
                                                logger.info(f"[{self.server_name}] Uploading embed thumbnail: {filename}")
                                                await upload_file_chunked(backup_channel, temp_path, filename)
                                                uploaded_embed_media_keys.add(media_key)
                                                embed_count += 1
                                                await asyncio.sleep(0.5)
                                        
                                        # Download embed videos
                                        if embed.video and embed.video.url:
                                            logger.debug(f"[{self.server_name}] Downloading embed video")
                                            media_key = f"video::{embed.video.url}"
                                            if media_key in uploaded_embed_media_keys:
                                                continue
                                            temp_path = await self.download_embed_media(embed.video.url, message.id, "video")
                                            if temp_path:
                                                filename = f"embed_{message.id}_{embed_idx}_video.{temp_path.split('.')[-1]}"
                                                logger.info(f"[{self.server_name}] Uploading embed video: {filename}")
                                                await upload_file_chunked(backup_channel, temp_path, filename)
                                                uploaded_embed_media_keys.add(media_key)
                                                embed_count += 1
                                                await asyncio.sleep(0.5)
                                    
                                    except Exception as e:
                                        logger.warning(f"[{self.server_name}] Embed media error: {e}")
                                
                                # Rate limit
                                await asyncio.sleep(0.3)
                                
                                if (message_count + attachment_count) % 50 == 0:
                                    logger.info(f"[{self.server_name}]   ▶ Progress: {message_count} messages, {attachment_count} attachments, {embed_count} embed files")
                                
                            except Exception as e:
                                logger.debug(f"[{self.server_name}] Message processing error: {e}")
                    
                    except discord.Forbidden:
                        logger.warning(f"[{self.server_name}] Cannot access #{source_channel.name} - permission denied")
                    except Exception as e:
                        logger.warning(f"[{self.server_name}] Channel history error for #{source_channel.name}: {e}")
                    
                    if message_count > 0 or attachment_count > 0 or embed_count > 0:
                        logger.info(f"[{self.server_name}] ✓ #{source_channel.name}: {message_count} messages, {attachment_count} attachments, {embed_count} embed files uploaded")
                        
                        # Update tracking data
                        if last_message_id:
                            logger.debug(f"[{self.server_name}] Saving tracking: last_message_id={last_message_id}")
                            update_channel_tracking(
                                tracking,
                                self.server_name,
                                source_channel.id,
                                last_message_id,
                                uploaded_attachment_ids=sorted(uploaded_attachment_ids),
                                uploaded_embed_media_keys=sorted(uploaded_embed_media_keys),
                            )
                            save_tracking_data(tracking)
                    elif channel_tracking:
                        logger.info(f"[{self.server_name}] ✓ #{source_channel.name}: No new messages")
                    else:
                        logger.info(f"[{self.server_name}] ⊘ #{source_channel.name}: Empty channel")
                
                except Exception as e:
                    logger.warning(f"[{self.server_name}] Channel error: {e}")
                
                await asyncio.sleep(1)
            
            # Save tracking data
            save_tracking_data(tracking)
            logger.info(f"[{self.server_name}] ✓ Tracking data saved")

        except Exception as e:
            logger.error(f"[{self.server_name}] Messages scrape error: {e}")

    async def run(self):
        """Main scraping orchestrator"""
        connect_task = None
        try:
            logger.info(f"\n{'='*70}")
            logger.info(f"[{self.server_name}] STARTING SCRAPE & UPLOAD")
            logger.info(f"{'='*70}")
            
            # Connect to Discord
            connect_task = await self.connect()
            await asyncio.sleep(2)
            
            # Verify guild is accessible
            guild = self.client.get_guild(self.guild_id)
            if not guild:
                raise Exception(f"Guild {self.guild_id} not accessible")
            
            # Setup backup channels
            await self.setup_backup_channels()
            
            # Scrape and upload all data
            await self.scrape_and_upload_guild_data(self.guild_id)
            await self.scrape_and_upload_members(self.guild_id)
            await self.scrape_and_upload_messages(self.guild_id)

            logger.info(f"[{self.server_name}] ✓ COMPLETE")
            logger.info(f"{'='*70}\n")

        except Exception as e:
            logger.error(f"[{self.server_name}] Error: {e}")

        finally:
            logger.info(f"[{self.server_name}] Cleaning up...")
            
            if self.session:
                try:
                    await self.session.close()
                except Exception as e:
                    logger.debug(f"[{self.server_name}] Session close error: {e}")
            
            try:
                if self.client:
                    await self.client.close()
            except Exception as e:
                logger.debug(f"[{self.server_name}] Close error: {e}")
            
            if connect_task and not connect_task.done():
                connect_task.cancel()
                try:
                    await connect_task
                except (asyncio.CancelledError, Exception):
                    pass
            
            logger.info(f"[{self.server_name}] ✓ Connection closed")

async def scrape_all_servers(servers: List[Dict]):
    """Sequential server scraping - uploads all data to Discord backup server"""
    logger.info(f"\n{'='*70}")
    logger.info(f"STARTING MULTI-SERVER SCRAPE & UPLOAD | {len(servers)} servers")
    logger.info(f"Target Backup Server ID: {BACKUP_SERVER_ID}")
    logger.info(f"{'='*70}\n")
    
    for idx, server_config in enumerate(servers, 1):
        logger.info(f"\n[SERVER {idx}/{len(servers)}] {server_config['name']}")
        
        scraper = DiscordScraper(
            server_config['name'],
            server_config['guild_id'],
            server_config['token'],
            server_config
        )
        
        try:
            await scraper.run()
        except Exception as e:
            logger.error(f"Server scrape failed: {e}")
        
        # Wait between servers to avoid rate limiting
        if idx < len(servers):
            logger.info(f"\n⏳ Waiting 10 seconds before next server...\n")
            await asyncio.sleep(10)
    
    logger.info(f"\n{'='*70}")
    logger.info(f"✓ ALL SERVERS SCRAPED & UPLOADED!")
    logger.info(f"✓ Check your backup server for the data organization")
    logger.info(f"{'='*70}\n")


async def main():
    connect_task = None
    try:
        servers = load_servers_config()
        
        # Setup backup server connection
        logger.info("Setting up backup Discord server connection...")
        connect_task = await setup_backup_server()
        
        # Run scraping
        await scrape_all_servers(servers)
    
    except Exception as e:
        logger.error(f"Fatal error: {e}")
    
    finally:
        logger.info("Cleaning up...")
        await cleanup_backup_client()
        
        # Cleanup temp downloads
        try:
            import shutil
            if os.path.exists("temp_downloads"):
                shutil.rmtree("temp_downloads")
                logger.info("✓ Temp files cleaned up")
        except Exception as e:
            logger.debug(f"Cleanup error: {e}")


if __name__ == "__main__":
    asyncio.run(main())
