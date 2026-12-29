import os
import sys
import asyncio
import hashlib
import sqlite3
import logging
import subprocess
import threading
import datetime
import tempfile
from dataclasses import dataclass
from pyrogram import Client, types
from pyrogram.errors import FloodWait, RPCError
from pyrogram.session import Session
from tqdm import tqdm

# ================= LOGGING =================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("uploader.log"),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)
logging.getLogger("pyrogram").setLevel(logging.WARNING)

# ================= CONFIG =================

def get_env_or_exit(name):
    val = os.getenv(name)
    if val is None:
        logger.error(f"Environment variable '{name}' is not set.")
        sys.exit(1)
    return val

API_ID = int(get_env_or_exit("API_ID"))
API_HASH = get_env_or_exit("API_HASH")
BOT_TOKEN = get_env_or_exit("BOT_TOKEN")

_channel_raw = get_env_or_exit("CHANNEL_ID").strip()
try:
    CHANNEL_ID = int(_channel_raw)
except ValueError:
    CHANNEL_ID = _channel_raw

FOLDER_PATH = "downloads"
DB_FILE = "upload_state.db"
MAX_FILE_SIZE = 2 * 1024 * 1024 * 1024
LARGE_FILE_THRESHOLD = 30 * 1024 * 1024
ALBUM_SIZE = 10

VIDEO_EXT = {'.mp4', '.mkv', '.webm', '.mov', '.avi', '.flv', '.wmv', '.m4v'}
IMAGE_EXT = {'.jpg', '.jpeg', '.png', '.webp', '.bmp'}
GIF_EXT = {'.gif'}

# ================= PYROGRAM TUNING =================

Session.START_TIMEOUT = 30
Session.WAIT_TIMEOUT = 30
Session.SLEEP_THRESHOLD = 30
Session.MAX_RETRIES = 10
Session.PING_INTERVAL = 5

# ================= DB =================

_db_lock = threading.Lock()

def init_db():
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL")
    c = conn.cursor()
    c.execute("""
        CREATE TABLE IF NOT EXISTS uploaded (
            hash TEXT PRIMARY KEY,
            filename TEXT,
            uploaded_at TEXT
        )
    """)
    conn.commit()
    return conn

def file_hash(path):
    h = hashlib.sha256()
    try:
        with open(path, "rb") as f:
            while chunk := f.read(1024 * 1024):
                h.update(chunk)
    except OSError as e:
        logger.error(f"Failed to hash file {path}: {e}")
        return None
    return h.hexdigest()

def mark_uploaded(conn, hash_value, filename):
    with _db_lock:
        try:
            c = conn.cursor()
            c.execute(
                "INSERT OR IGNORE INTO uploaded VALUES (?, ?, ?)",
                (hash_value, filename, datetime.datetime.now(datetime.timezone.utc).isoformat())
            )
            conn.commit()
        except sqlite3.Error as e:
            logger.error(f"DB error marking {filename}: {e}")

def already_uploaded(conn, hash_value):
    with _db_lock:
        try:
            c = conn.cursor()
            c.execute("SELECT 1 FROM uploaded WHERE hash=?", (hash_value,))
            return c.fetchone() is not None
        except sqlite3.Error as e:
            logger.error(f"DB error checking hash: {e}")
            return False

# ================= VIDEO PROCESSING =================

def temporary_path(directory, suffix):
    fd, path = tempfile.mkstemp(dir=directory, suffix=suffix)
    os.close(fd)
    return path


def convert_to_streamable(path, temp_dir=None):
    if path.lower().endswith(".mp4"):
        return path, False

    output = temporary_path(temp_dir, ".mp4")

    cmd = [
        "ffmpeg", "-y",
        "-i", path,
        "-c:v", "libx264",
        "-preset", "fast",
        "-crf", "23",
        "-vf", "pad=ceil(iw/2)*2:ceil(ih/2)*2",
        "-pix_fmt", "yuv420p",
        "-movflags", "+faststart",
        "-c:a", "aac",
        "-b:a", "128k",
        output
    ]

    try:
        result = subprocess.run(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            timeout=600
        )
        if result.returncode != 0:
            stderr_text = result.stderr.decode(errors='replace')[-300:]
            logger.warning(f"ffmpeg failed for {path}: {stderr_text}")
            cleanup_temp_files(output)
            return path, False
    except subprocess.TimeoutExpired:
        logger.warning(f"ffmpeg timed out for {path}")
        cleanup_temp_files(output)
        return path, False
    except FileNotFoundError:
        logger.error("ffmpeg not found in PATH")
        cleanup_temp_files(output)
        return path, False

    if os.path.exists(output) and os.path.getsize(output) > 0:
        return output, True

    cleanup_temp_files(output)
    return path, False


def convert_gif_to_video(path, temp_dir=None):
    output = temporary_path(temp_dir, ".mp4")
    cmd = [
        "ffmpeg", "-y", "-i", path, "-an",
        "-vf", "pad=ceil(iw/2)*2:ceil(ih/2)*2",
        "-c:v", "libx264", "-pix_fmt", "yuv420p",
        "-preset", "fast", "-crf", "23", "-movflags", "+faststart",
        output,
    ]
    try:
        result = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=600)
        if result.returncode == 0 and os.path.getsize(output) > 0:
            return output
        logger.warning("GIF conversion failed for %s", path)
    except (OSError, subprocess.TimeoutExpired) as e:
        logger.warning("GIF conversion failed for %s: %s", path, e)
    cleanup_temp_files(output)
    return None


def generate_thumbnail(video_path, temp_dir=None):
    thumb = temporary_path(temp_dir, ".jpg")

    cmd = [
        "ffmpeg", "-y",
        "-i", video_path,
        "-vframes", "1",
        "-q:v", "5",
        "-vf", "scale=320:320:force_original_aspect_ratio=decrease",
        thumb
    ]

    try:
        result = subprocess.run(
            cmd,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            timeout=30
        )
        if result.returncode != 0:
            cleanup_temp_files(thumb)
            return None
    except (subprocess.TimeoutExpired, OSError):
        cleanup_temp_files(thumb)
        return None

    if os.path.exists(thumb) and 0 < os.path.getsize(thumb) < 200_000:
        return thumb

    cleanup_temp_files(thumb)
    return None

def cleanup_temp_files(*paths):
    for p in paths:
        if p and os.path.exists(p):
            try:
                os.remove(p)
            except OSError:
                pass

# ================= FILE DISCOVERY =================

def discover_files(folder):
    all_files = []
    for root, _dirs, filenames in os.walk(folder):
        for f in sorted(filenames):
            full_path = os.path.join(root, f)
            if not os.path.isfile(full_path):
                continue
            file_size = os.path.getsize(full_path)
            if file_size == 0:
                logger.warning(f"Skipping empty file: {f}")
                continue
            if file_size > MAX_FILE_SIZE:
                logger.warning(
                    f"Skipping oversized ({file_size // (1024 * 1024)}MB): {f}"
                )
                continue
            all_files.append((full_path, f, file_size))

    all_files.sort(key=lambda x: x[2])
    return all_files

# ================= UPLOADER =================

async def resolve_channel(app, channel_id):
    try:
        chat = await app.get_chat(channel_id)
        logger.info(f"Resolved channel: {chat.title} (ID: {chat.id})")
        return chat.id
    except Exception as e:
        logger.error(f"Cannot resolve channel '{channel_id}': {e}")
        return None

@dataclass
class UploadItem:
    filename: str
    file_size: int
    hash_value: str
    kind: str
    upload_path: str
    thumb_path: str | None = None
    temporary_paths: tuple = ()


def prepare_upload(path, filename, file_size, hash_value, temp_dir):
    ext = os.path.splitext(filename)[1].lower()
    temporary = []
    try:
        if ext in IMAGE_EXT:
            return UploadItem(filename, file_size, hash_value, "photo", path)
        if filename.lower().endswith(".gif.mp4"):
            upload_path = path
            kind = "gif"
        elif ext in GIF_EXT:
            upload_path = convert_gif_to_video(path, temp_dir)
            if not upload_path:
                raise RuntimeError("GIF conversion failed")
            temporary.append(upload_path)
            kind = "gif"
        elif ext in VIDEO_EXT:
            upload_path, converted = convert_to_streamable(path, temp_dir)
            if converted:
                temporary.append(upload_path)
            elif ext != ".mp4":
                raise RuntimeError("Video conversion failed")
            kind = "video"
        else:
            return UploadItem(filename, file_size, hash_value, "document", path)

        if os.path.getsize(upload_path) > MAX_FILE_SIZE:
            raise RuntimeError("Converted video exceeds the upload size limit")
        thumb = generate_thumbnail(upload_path, temp_dir)
        if not thumb:
            raise RuntimeError("Could not generate video thumbnail")
        temporary.append(thumb)
        return UploadItem(filename, file_size, hash_value, kind, upload_path, thumb, tuple(temporary))
    except Exception:
        cleanup_temp_files(*temporary)
        raise


async def send_upload(app, channel_id, items):
    if len(items) > 1:
        media = []
        for item in items:
            if item.kind == "photo":
                media.append(types.InputMediaPhoto(item.upload_path, caption=item.filename))
            else:
                media.append(types.InputMediaVideo(
                    item.upload_path, caption=item.filename, thumb=item.thumb_path,
                    supports_streaming=True, no_sound=True,
                ))
        return await app.send_media_group(chat_id=channel_id, media=media)

    item = items[0]
    if item.kind == "photo":
        return await app.send_photo(chat_id=channel_id, photo=item.upload_path, caption=item.filename)
    if item.kind in {"gif", "video"}:
        return await app.send_video(
            chat_id=channel_id, video=item.upload_path, caption=item.filename,
            supports_streaming=True, thumb=item.thumb_path, no_sound=item.kind == "gif",
        )
    return await app.send_document(
        chat_id=channel_id, document=item.upload_path,
        caption=item.filename, force_document=True,
    )


async def send_with_retries(app, channel_id, items):
    max_retries = 10 if any(item.file_size > LARGE_FILE_THRESHOLD for item in items) else 5
    for attempt in range(max_retries + 1):
        try:
            await send_upload(app, channel_id, items)
            return
        except FloodWait as e:
            if attempt == max_retries:
                raise
            delay = e.value + 5
            logger.warning("Telegram flood wait: retry %s/%s in %ss", attempt + 1, max_retries, delay)
        except (RPCError, ConnectionError, TimeoutError, OSError) as e:
            if attempt == max_retries:
                raise
            delay = min(5 * (2 ** attempt), 120)
            logger.warning("Telegram upload failed: %s; retry %s/%s in %ss", e, attempt + 1, max_retries, delay)
        await asyncio.sleep(delay)


async def run_uploader():
    if not os.path.isdir(FOLDER_PATH):
        logger.error("Folder '%s' does not exist.", FOLDER_PATH)
        raise RuntimeError("Downloads folder does not exist")

    conn = init_db()
    try:
        files = discover_files(FOLDER_PATH)
        if not files:
            logger.info("No files found to upload.")
            return

        logger.info("Found %s files to process", len(files))
        sent = skipped = failed = 0
        errors_list = []
        seen_hashes = set()
        pending = []
        app = Client(
            "single_bot", api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN,
            max_concurrent_transmissions=1,
        )

        with tempfile.TemporaryDirectory(prefix="reddit-upload-") as temp_dir:
            async with app:
                resolved_id = await resolve_channel(app, CHANNEL_ID)
                if resolved_id is None:
                    raise RuntimeError("Failed to resolve Telegram channel")
                await asyncio.sleep(2)

                with tqdm(total=len(files), desc="Uploading", unit="file") as pbar:
                    async def flush(items):
                        nonlocal sent, failed
                        if not items:
                            return
                        try:
                            await send_with_retries(app, resolved_id, items)
                            for item in items:
                                mark_uploaded(conn, item.hash_value, item.filename)
                                sent += 1
                                logger.info("Uploaded: %s (%sKB)", item.filename, item.file_size // 1024)
                        except Exception as e:
                            logger.error("Failed to upload %s file(s): %s", len(items), e)
                            failed += len(items)
                            errors_list.extend((item.filename, str(e)) for item in items)
                        finally:
                            for item in items:
                                cleanup_temp_files(*item.temporary_paths)
                            pbar.update(len(items))
                        await asyncio.sleep(0.5)

                    for path, filename, file_size in files:
                        hash_val = None
                        try:
                            hash_val = await asyncio.to_thread(file_hash, path)
                            if hash_val is None:
                                raise RuntimeError("hash_failed")
                            if hash_val in seen_hashes or already_uploaded(conn, hash_val):
                                skipped += 1
                                pbar.update(1)
                                continue
                            seen_hashes.add(hash_val)
                            item = await asyncio.to_thread(
                                prepare_upload, path, filename, file_size, hash_val, temp_dir,
                            )
                            if item.kind in {"photo", "gif"}:
                                pending.append(item)
                                if len(pending) == ALBUM_SIZE:
                                    await flush(pending)
                                    pending = []
                            else:
                                await flush([item])
                        except Exception as e:
                            if hash_val is not None:
                                seen_hashes.discard(hash_val)
                            logger.error("Failed to prepare %s: %s", filename, e)
                            failed += 1
                            errors_list.append((filename, str(e)))
                            pbar.update(1)
                    await flush(pending)

        print("\n" + "=" * 50)
        print("🔥 FINISHED")
        print(f"📤 Sent:    {sent}")
        print(f"⏭️  Skipped: {skipped}")
        print(f"❌ Failed:  {failed}")
        print(f"📁 Total:   {len(files)}")
        print("=" * 50)
        if errors_list:
            print(f"\n❌ Errors ({len(errors_list)}):")
            for fname, err in errors_list:
                print(f"  • {fname}: {err}")
        logger.info("Done — Sent: %s | Skipped: %s | Failed: %s | Total: %s", sent, skipped, failed, len(files))
        if failed:
            raise RuntimeError(f"{failed} file(s) failed to upload")
    finally:
        conn.close()

if __name__ == "__main__":
    try:
        asyncio.run(run_uploader())
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    except Exception as e:
        logger.exception(f"Fatal error: {e}")
        sys.exit(1)
