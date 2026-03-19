from pathlib import Path


CONFIG_FILE = "servers.json"
QUEUE_FILE = "upload_queue.jsonl"
UPLOAD_STATE_FILE = "upload_state.json"
SCRAPE_TRACKING_FILE = "scrape_tracking.json"
UPLOAD_PAUSE_FILE = "upload.paused"
ARCHIVE_DIR = "queue_archive"
TEMP_DIR = Path("temp_downloads")
DB_PATH = "backup_index.db"

BACKUP_SERVER_ID_DEFAULT = 1483351898068091014
MAX_FILE_SIZE = 25 * 1024 * 1024
CHUNK_SIZE = 20 * 1024 * 1024
THREAD_AUTO_ARCHIVE_CANDIDATES = (60, 1440, 4320, 10080)

# Raised from 100 → 2000 so the uploader processes far more events per loop
# iteration and text-only messages don't get starved behind file events.
DB_BATCH_SIZE = 2000

# Scan window raised from 10000 → 50000 so sort has a wide enough view
# of the queue to correctly group messages with their file attachments.
DB_SCAN_SIZE = 50000

DISCORD_MAX_ATTACHMENTS = 10
DEFAULT_FOLLOW_POLL_SECONDS = 30

# Raised from 50MB → 500MB so large servers don't hit the queue size cap
# and stop enqueuing mid-scrape.
MAX_QUEUE_BYTES = 500 * 1024 * 1024