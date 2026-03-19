import asyncio
import motor.motor_asyncio
import logging
import json
import os
from typing import Optional

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "discord_scraper_multi"
CONFIG_FILE = "servers.json"

def load_servers_config():
    """Load server names from config"""
    if os.path.exists(CONFIG_FILE):
        with open(CONFIG_FILE, 'r') as f:
            config = json.load(f)
            return {srv['guild_id']: srv['name'] for srv in config['servers']}
    return {}

async def verify_scrape(server_id: int = None):
    """Verify scrape for specific server or all servers."""
    client = motor.motor_asyncio.AsyncIOMotorClient(MONGO_URI)
    db = client[DB_NAME]
    
    server_names = load_servers_config()
    
    # Build query filter
    query_filter = {"server_id": server_id} if server_id else {}
    server_label = f"Server {server_names.get(server_id, server_id)}" if server_id else "All Servers"
    
    logger.info(f"=== DISCORD SCRAPER VERIFICATION ({server_label}) ===\n")
    
    # Channels
    channels_collection = db["channels"]
    total_channels = await channels_collection.count_documents(query_filter)
    logger.info(f"Total channels in DB: {total_channels}")
    
    # Roles
    roles_collection = db["roles"]
    total_roles = await roles_collection.count_documents(query_filter)
    logger.info(f"Total roles in DB: {total_roles}")
    
    # Members
    members_collection = db["members"]
    total_members = await members_collection.count_documents(query_filter)
    logger.info(f"Total members in DB: {total_members}")
    
    # Messages
    messages_collection = db["messages"]
    total_messages = await messages_collection.count_documents(query_filter)
    logger.info(f"Total messages in DB: {total_messages}\n")
    
    # Messages per channel
    logger.info("=== MESSAGES PER CHANNEL ===\n")
    
    channel_stats = await messages_collection.aggregate([
        {"$match": query_filter},
        {"$group": {
            "_id": "$channel_id",
            "message_count": {"$sum": 1}
        }},
        {"$sort": {"message_count": -1}}
    ]).to_list(None)
    
    logger.info(f"Channels with messages: {len(channel_stats)}")
    logger.info(f"{'Rank':<6} {'Channel ID':<20} {'Channel Name':<25} {'Messages':<10}")
    logger.info("-" * 70)
    
    for idx, stat in enumerate(channel_stats[:20], 1):  # Top 20
        channel_id = stat["_id"]
        msg_count = stat["message_count"]
        
        # Get channel info
        channel_query = {"id": channel_id}
        if server_id:
            channel_query["server_id"] = server_id
        
        channel_info = await channels_collection.find_one(channel_query)
        channel_name = channel_info["name"] if channel_info else "Unknown"
        
        logger.info(f"{idx:<6} [{channel_id}] {channel_name:<25} {msg_count} messages")
    
    if len(channel_stats) > 20:
        logger.info(f"... and {len(channel_stats) - 20} more channels")
    
    # Channels with no messages
    logger.info(f"\n=== CHANNELS WITH NO MESSAGES ===\n")
    
    channels_with_msgs = {stat["_id"] for stat in channel_stats}
    all_channels = await channels_collection.find(query_filter).to_list(None)
    
    empty_channels = [ch for ch in all_channels if ch["id"] not in channels_with_msgs]
    
    logger.info(f"Channels with 0 messages: {len(empty_channels)}")
    for channel in empty_channels[:10]:
        logger.info(f"  [{channel['id']}] #{channel['name']}")
    
    if len(empty_channels) > 10:
        logger.info(f"  ... and {len(empty_channels) - 10} more")
    
    logger.info(f"\n=== SUMMARY ===")
    logger.info(f"Channels scraped: {len(channel_stats)} / {total_channels}")
    logger.info(f"Channels with no messages: {len(empty_channels)}")
    logger.info(f"Total messages scraped: {total_messages}")
    logger.info(f"Total members found: {total_members}")
    logger.info(f"Total roles found: {total_roles}")
    
    client.close()

async def main():
    import sys
    server_id = None
    
    if len(sys.argv) > 1:
        try:
            server_id = int(sys.argv[1])
            logger.info(f"Verifying specific server: {server_id}")
        except ValueError:
            logger.warning("Invalid server ID provided, showing all servers")
    
    await verify_scrape(server_id)

if __name__ == "__main__":
    asyncio.run(main())
