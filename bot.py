import os
import re
import uuid
import time
import asyncio
import hashlib
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import datetime, timezone, timedelta
from http import HTTPStatus

import httpx
import yt_dlp
from fastapi import FastAPI, Request, Response, Header
from telegram import (
    Update,
    ReplyKeyboardMarkup,
    KeyboardButton,
    InputMediaVideo,
    InputMediaPhoto,
)
from telegram.ext import (
    Application,
    CommandHandler,
    MessageHandler,
    ContextTypes,
    filters,
)

# ================= কনফিগারেশন =================
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
if not BOT_TOKEN:
    raise RuntimeError("BOT_TOKEN environment variable সেট করা হয়নি!")

WEBHOOK_BASE_URL = (
    os.getenv("WEBHOOK_URL") or os.getenv("RENDER_EXTERNAL_URL") or ""
).strip()

WEBHOOK_SECRET = hashlib.sha256(BOT_TOKEN.encode()).hexdigest()[:32]

DOWNLOAD_DIR = "downloads"
os.makedirs(DOWNLOAD_DIR, exist_ok=True)

MAX_FILE_BYTES = int(49.5 * 1024 * 1024)
BD_TZ = timezone(timedelta(hours=6))

TIKTOK_REGEX = re.compile(r"https?://(?:www\.|vm\.|vt\.|m\.)?tiktok\.com/[^\s]+")
SPINNER_FRAMES = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"]

# ================= কালারফুল ইংরেজি বাটন =================
BTN_BATCH_ON = "📥 Batch Mode"
BTN_BATCH_OFF = "❌ Exit Batch"
BTN_SEND_ALL = "🚀 Download All"
BTN_CLEAR_QUEUE = "🗑️ Clear Queue"
BTN_TODAY = "📅 Today's Videos"


def get_normal_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        [
            [
                KeyboardButton(BTN_BATCH_ON, style="primary"),
                KeyboardButton(BTN_TODAY, style="success"),
            ],
        ],
        resize_keyboard=True,
    )


def get_batch_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        [
            [
                KeyboardButton(BTN_SEND_ALL, style="success"),
                KeyboardButton(BTN_CLEAR_QUEUE, style="danger"),
            ],
            [
                KeyboardButton(BTN_BATCH_OFF, style="danger"),
                KeyboardButton(BTN_TODAY, style="primary"),
            ],
        ],
        resize_keyboard=True,
    )


# ================= ইন-মেমোরি স্টোরেজ ও লক =================
batch_mode_users: dict[int, bool] = defaultdict(bool)
user_queues: dict[int, list[str]] = defaultdict(list)
# {user_id: {"date": "YYYY-MM-DD", "items": [{"type": "video"|"photo", "file_id": "..."}]}}
today_downloads: dict[int, dict] = {}
user_locks: dict[int, asyncio.Lock] = defaultdict(asyncio.Lock)
background_tasks: set[asyncio.Task] = set()

# TikWM ফ্রি API-এর 1 req/sec লিমিট সামলানোর জন্য লক
tikwm_rate_lock = asyncio.Lock()
last_tikwm_call = 0.0


def get_today_str() -> str:
    return datetime.now(BD_TZ).strftime("%Y-%m-%d")


def normalize_tiktok_url(url: str) -> str:
    """ডুপ্লিকেট চেক করার জন্য ট্র্যাকিং প্যারামিটার বাদ দিয়ে ক্লিন লিংক তৈরি করে।"""
    return url.split("?")[0].rstrip("/")


def save_today_item(user_id: int, item_type: str, file_id: str) -> None:
    today = get_today_str()
    record = today_downloads.get(user_id)
    entry = {"type": item_type, "file_id": file_id}
    if not record or record.get("date") != today:
        today_downloads[user_id] = {"date": today, "items": [entry]}
    else:
        record["items"].append(entry)


def get_today_items(user_id: int) -> list[dict]:
    today = get_today_str()
    record = today_downloads.get(user_id)
    if not record or record.get("date") != today:
        return []
    return record.get("items", [])


def format_progress_text(
    prefix: str,
    downloaded: int,
    total: int,
    speed_bps: float,
    frame_idx: int,
    custom_pct: float | None = None,
) -> str:
    spinner = SPINNER_FRAMES[frame_idx % len(SPINNER_FRAMES)]
    if custom_pct is not None:
        pct = max(0, min(100, int(custom_pct)))
        filled = pct // 10
        bar = "█" * filled + "░" * (10 - filled)
        return f"{prefix}\n{spinner} [{bar}] {pct}%"

    if total > 0:
        pct = max(0, min(100, int((downloaded / total) * 100)))
        filled = pct // 10
        bar = "█" * filled + "░" * (10 - filled)
        speed_mb = speed_bps / (1024 * 1024)
        speed_str = f" • {speed_mb:.1f} MB/s" if speed_mb > 0.05 else ""
        return f"{prefix}\n{spinner} [{bar}] {pct}%{speed_str}"

    mb_done = downloaded / (1024 * 1024)
    return f"{prefix}\n{spinner} Downloading... {mb_done:.1f} MB"


class ProgressUpdater:
    """টেলিগ্রাম ফ্লাড লিমিট এড়িয়ে প্রতি ১.৫ সেকেন্ডে প্রোগ্রেস এডিট করে।"""

    def __init__(self, status_msg, prefix: str):
        self.status_msg = status_msg
        self.prefix = prefix
        self.last_edit = 0.0
        self.frame_idx = 0
        self.last_text = ""

    async def update(
        self,
        downloaded: int = 0,
        total: int = 0,
        speed_bps: float = 0.0,
        custom_pct: float | None = None,
        force: bool = False,
    ) -> None:
        now = time.monotonic()
        if not force and (now - self.last_edit < 1.5):
            return

        self.frame_idx += 1
        text = format_progress_text(
            self.prefix, downloaded, total, speed_bps, self.frame_idx, custom_pct
        )
        if text == self.last_text:
            return

        self.last_edit = now
        self.last_text = text
        try:
            await self.status_msg.edit_text(text)
        except Exception:
            pass


# ================= ডাউনলোড ইঞ্জিন (TikWM HD + yt-dlp Fallback) =================
async def fetch_tikwm_metadata(url: str) -> dict | None:
    global last_tikwm_call

    for attempt in range(2):
        async with tikwm_rate_lock:
            elapsed = time.monotonic() - last_tikwm_call
            if elapsed < 1.25:
                await asyncio.sleep(1.25 - elapsed)

            try:
                async with httpx.AsyncClient(
                    timeout=20.0, follow_redirects=True
                ) as client:
                    resp = await client.post(
                        "https://www.tikwm.com/api/",
                        data={"url": url, "hd": 1},
                    )
                    last_tikwm_call = time.monotonic()
                    resp.raise_for_status()
                    payload = resp.json()
            except Exception:
                last_tikwm_call = time.monotonic()
                payload = None

        if payload and payload.get("code") == 0 and payload.get("data"):
            return payload["data"]

        # রেট লিমিট হলে একবার ছোট বিরতি দিয়ে রিট্রাই
        msg = (payload or {}).get("msg", "").lower()
        if attempt == 0 and "limit" in msg:
            await asyncio.sleep(1.5)
            continue
        break

    return None


async def download_via_tikwm(
    url: str, progress: ProgressUpdater
) -> tuple[str, list[str], str | None]:
    """
    রিটার্ন করে: (media_kind, file_paths, error_message)
    media_kind: "video" | "photos" | "error"
    """
    data = await fetch_tikwm_metadata(url)
    if not data:
        return "error", [], "TikWM could not fetch post info."

    # ১. ফটো পোস্ট চেক (স্লাইডশো হলে শুধু ছবি ডাউনলোড হবে, ভিডিও নয়)
    images = data.get("images")
    if isinstance(images, list) and len(images) > 0:
        downloaded_photos: list[str] = []
        total_imgs = len(images)

        try:
            async with httpx.AsyncClient(
                timeout=30.0, follow_redirects=True
            ) as client:
                for idx, img_url in enumerate(images, start=1):
                    if img_url.startswith("/"):
                        img_url = f"https://www.tikwm.com{img_url}"

                    out_img = os.path.join(
                        DOWNLOAD_DIR, f"{uuid.uuid4()}_{idx}.jpg"
                    )
                    async with client.stream("GET", img_url) as r:
                        r.raise_for_status()
                        with open(out_img, "wb") as f:
                            async for chunk in r.aiter_bytes(65536):
                                f.write(chunk)

                    if os.path.exists(out_img) and os.path.getsize(out_img) > 500:
                        downloaded_photos.append(out_img)

                    pct = (idx / total_imgs) * 100
                    await progress.update(
                        custom_pct=pct, force=(idx == total_imgs)
                    )

            if downloaded_photos:
                return "photos", downloaded_photos, None
            return "error", [], "Failed to download photos."
        except Exception as e:
            for p in downloaded_photos:
                if os.path.exists(p):
                    os.remove(p)
            return "error", [], f"Photo download error: {e}"

    # ২. এইচডি ভিডিও ডাউনলোড (hdplay প্রাধান্য পাবে, ৫০ এমবির বড় হলে play ট্রাই করবে)
    candidates: list[str] = []
    for key in ("hdplay", "play"):
        candidate = data.get(key)
        if not candidate:
            continue
        if candidate.startswith("/"):
            candidate = f"https://www.tikwm.com{candidate}"
        lower_c = candidate.lower()
        if ".mp3" in lower_c or "/music/" in lower_c:
            continue
        if candidate not in candidates:
            candidates.append(candidate)

    if not candidates:
        return "error", [], "No downloadable HD video stream found."

    saw_oversize = False
    last_err = "Video download failed."

    async with httpx.AsyncClient(timeout=60.0, follow_redirects=True) as client:
        for media_url in candidates:
            out_mp4 = os.path.join(DOWNLOAD_DIR, f"{uuid.uuid4()}.mp4")
            try:
                async with client.stream("GET", media_url) as r:
                    r.raise_for_status()
                    ctype = (r.headers.get("content-type") or "").lower()
                    if "audio/" in ctype:
                        continue

                    total_bytes = int(r.headers.get("content-length") or 0)
                    if total_bytes > MAX_FILE_BYTES:
                        saw_oversize = True
                        continue

                    downloaded = 0
                    start_t = time.monotonic()
                    oversize_during_stream = False

                    with open(out_mp4, "wb") as f:
                        async for chunk in r.aiter_bytes(chunk_size=65536):
                            downloaded += len(chunk)
                            if downloaded > MAX_FILE_BYTES:
                                oversize_during_stream = True
                                saw_oversize = True
                                break
                            f.write(chunk)

                            elapsed = max(0.01, time.monotonic() - start_t)
                            speed = downloaded / elapsed
                            await progress.update(downloaded, total_bytes, speed)

                    if oversize_during_stream:
                        if os.path.exists(out_mp4):
                            os.remove(out_mp4)
                        continue

                if os.path.exists(out_mp4) and os.path.getsize(out_mp4) > 2048:
                    await progress.update(custom_pct=100, force=True)
                    return "video", [out_mp4], None
                else:
                    if os.path.exists(out_mp4):
                        os.remove(out_mp4)
            except Exception as e:
                last_err = str(e)
                if os.path.exists(out_mp4):
                    os.remove(out_mp4)

    if saw_oversize:
        return "error", [], "Video size is larger than 50 MB."
    return "error", [], last_err


def _ytdlp_sync(url: str, output_template: str, state: dict) -> str:
    def hook(d):
        if d.get("status") == "downloading":
            state["downloaded"] = d.get("downloaded_bytes") or 0
            state["total"] = (
                d.get("total_bytes") or d.get("total_bytes_estimate") or 0
            )
            state["speed"] = d.get("speed") or 0.0

    ydl_opts = {
        "format": "best[ext=mp4]/best",
        "outtmpl": output_template,
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "retries": 3,
        "progress_hooks": [hook],
    }
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=True)
        requested = info.get("requested_downloads")
        if requested and requested[0].get("filepath"):
            return requested[0]["filepath"]
        return ydl.prepare_filename(info)


async def download_via_ytdlp(
    url: str, progress: ProgressUpdater
) -> tuple[str, list[str], str | None]:
    unique_name = f"{uuid.uuid4()}.%(ext)s"
    output_template = os.path.join(DOWNLOAD_DIR, unique_name)
    state = {"downloaded": 0, "total": 0, "speed": 0.0}
    stop_event = asyncio.Event()

    async def poll_progress():
        while not stop_event.is_set():
            await progress.update(
                state["downloaded"], state["total"], state["speed"]
            )
            await asyncio.sleep(1.5)

    poller = asyncio.create_task(poll_progress())
    file_path = None
    try:
        file_path = await asyncio.to_thread(
            _ytdlp_sync, url, output_template, state
        )
        stop_event.set()
        await poller

        if not file_path or not os.path.exists(file_path):
            return "error", [], "Downloaded file not found."

        if os.path.getsize(file_path) > MAX_FILE_BYTES:
            os.remove(file_path)
            return "error", [], "Video size is larger than 50 MB."

        await progress.update(custom_pct=100, force=True)
        return "video", [file_path], None
    except Exception as e:
        stop_event.set()
        if not poller.done():
            poller.cancel()
        if file_path and os.path.exists(file_path):
            os.remove(file_path)
        return "error", [], str(e)


async def smart_download_tiktok(
    url: str, progress: ProgressUpdater
) -> tuple[str, list[str], str | None]:
    """প্রথমে TikWM (HD + Photo Post) চেষ্টা করে, ফেইল করলে yt-dlp ব্যাকআপ নেয়।"""
    kind, paths, err = await download_via_tikwm(url, progress)
    if kind in ("video", "photos"):
        return kind, paths, None

    # আসল ৫০ এমবি লিমিট বা ফটো পোস্ট হলে yt-dlp দিয়ে অযথা চেষ্টা করার দরকার নেই
    if err == "Video size is larger than 50 MB." or "/photo/" in url:
        return "error", [], err

    # ব্যাকআপ হিসেবে yt-dlp
    return await download_via_ytdlp(url, progress)


# ================= মিডিয়া পাঠানোর হেল্পার =================
async def send_videos_album(message, user_id: int, file_paths: list[str]) -> None:
    if not file_paths:
        return

    handles = []
    try:
        if len(file_paths) == 1:
            with open(file_paths[0], "rb") as f:
                sent = await message.reply_video(
                    video=f, supports_streaming=True
                )
                if sent.video:
                    save_today_item(user_id, "video", sent.video.file_id)
        else:
            media = []
            for path in file_paths:
                f = open(path, "rb")
                handles.append(f)
                media.append(InputMediaVideo(media=f, supports_streaming=True))

            sent_messages = await message.reply_media_group(media=media)
            for msg in sent_messages:
                if msg.video:
                    save_today_item(user_id, "video", msg.video.file_id)
    except Exception:
        for h in handles:
            h.close()
        handles.clear()

        for path in file_paths:
            if os.path.exists(path):
                try:
                    with open(path, "rb") as f:
                        sent = await message.reply_video(
                            video=f, supports_streaming=True
                        )
                        if sent.video:
                            save_today_item(user_id, "video", sent.video.file_id)
                except Exception:
                    pass
    finally:
        for h in handles:
            try:
                h.close()
            except Exception:
                pass
        for path in file_paths:
            if os.path.exists(path):
                try:
                    os.remove(path)
                except Exception:
                    pass


async def send_photos_album(message, user_id: int, photo_paths: list[str]) -> None:
    if not photo_paths:
        return

    try:
        for i in range(0, len(photo_paths), 10):
            chunk = photo_paths[i : i + 10]
            if len(chunk) == 1:
                with open(chunk[0], "rb") as f:
                    sent = await message.reply_photo(photo=f)
                    if sent.photo:
                        save_today_item(user_id, "photo", sent.photo[-1].file_id)
            else:
                handles = []
                try:
                    media = []
                    for path in chunk:
                        f = open(path, "rb")
                        handles.append(f)
                        media.append(InputMediaPhoto(media=f))
                    sent_messages = await message.reply_media_group(media=media)
                    for msg in sent_messages:
                        if msg.photo:
                            save_today_item(
                                user_id, "photo", msg.photo[-1].file_id
                            )
                finally:
                    for h in handles:
                        try:
                            h.close()
                        except Exception:
                            pass
            await asyncio.sleep(0.3)
    finally:
        for path in photo_paths:
            if os.path.exists(path):
                try:
                    os.remove(path)
                except Exception:
                    pass


# ================= বট হ্যান্ডলারসমূহ =================
async def start_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user_id = update.effective_user.id
    batch_mode_users[user_id] = False
    await update.message.reply_text(
        "👋 Welcome! Send me any public TikTok link to download in HD quality (videos or photo posts).\n\n"
        "• Use **📥 Batch Mode** to queue multiple links and download them together.\n"
        "• Use **📅 Today's Videos** to get all items you downloaded today.",
        reply_markup=get_normal_keyboard(),
        parse_mode="Markdown",
    )


async def handle_today_videos(update: Update) -> None:
    user_id = update.effective_user.id
    items = get_today_items(user_id)

    if not items:
        await update.message.reply_text("No downloads found for today yet.")
        return

    await update.message.reply_text(
        f"📅 Sending **{len(items)}** items from today...",
        parse_mode="Markdown",
    )

    for i in range(0, len(items), 10):
        chunk = items[i : i + 10]
        if len(chunk) == 1:
            item = chunk[0]
            if item["type"] == "photo":
                await update.message.reply_photo(photo=item["file_id"])
            else:
                await update.message.reply_video(
                    video=item["file_id"], supports_streaming=True
                )
        else:
            media = []
            for item in chunk:
                if item["type"] == "photo":
                    media.append(InputMediaPhoto(media=item["file_id"]))
                else:
                    media.append(
                        InputMediaVideo(
                            media=item["file_id"], supports_streaming=True
                        )
                    )
            await update.message.reply_media_group(media=media)
        await asyncio.sleep(0.5)

    await update.message.reply_text("Download Complete ✅")


async def handle_batch_process(update: Update) -> None:
    user_id = update.effective_user.id
    lock = user_locks[user_id]

    if lock.locked():
        await update.message.reply_text(
            "⏳ Your previous download is still processing. Please wait."
        )
        return

    urls = user_queues.get(user_id, []).copy()
    if not urls:
        await update.message.reply_text(
            "Your queue is empty! Send some TikTok links first."
        )
        return

    async with lock:
        user_queues[user_id].clear()
        batch_mode_users[user_id] = False

        total = len(urls)
        status_msg = await update.message.reply_text(
            f"⏳ Starting batch download ({total} items)...",
            reply_markup=get_normal_keyboard(),
        )

        video_batch: list[str] = []
        failed_errors: list[str] = []
        success_count = 0

        for idx, url in enumerate(urls, start=1):
            progress = ProgressUpdater(
                status_msg, f"⏳ Downloading ({idx}/{total})..."
            )
            await progress.update(custom_pct=0, force=True)

            kind, paths, err = await smart_download_tiktok(url, progress)

            if kind == "video" and paths:
                video_batch.extend(paths)
                success_count += 1
                if len(video_batch) == 10:
                    try:
                        await status_msg.edit_text(
                            f"📤 Sending batch ({idx}/{total})..."
                        )
                    except Exception:
                        pass
                    await send_videos_album(update.message, user_id, video_batch)
                    video_batch.clear()

            elif kind == "photos" and paths:
                # ফটো পোস্টের আগে জমে থাকা ভিডিও থাকলে পাঠিয়ে নেওয়া
                if video_batch:
                    await send_videos_album(update.message, user_id, video_batch)
                    video_batch.clear()
                try:
                    await status_msg.edit_text(
                        f"📤 Sending photos ({idx}/{total})..."
                    )
                except Exception:
                    pass
                await send_photos_album(update.message, user_id, paths)
                success_count += 1

            else:
                failed_errors.append(f"Link {idx}: {err or 'Download failed'}")

        if video_batch:
            try:
                await status_msg.edit_text("📤 Sending final videos...")
            except Exception:
                pass
            await send_videos_album(update.message, user_id, video_batch)
            video_batch.clear()

        try:
            await status_msg.delete()
        except Exception:
            pass

        if success_count > 0:
            done_text = "Download Complete ✅"
            if failed_errors:
                done_text += "\n\n⚠️ Failed:\n" + "\n".join(failed_errors[:5])
            await update.message.reply_text(done_text)
        else:
            await update.message.reply_text(
                "❌ Could not download any links:\n" + "\n".join(failed_errors[:5])
            )


async def handle_text_message(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    if not update.message or not update.message.text:
        return

    user_id = update.effective_user.id
    text = update.message.text.strip()

    # ১. বাটন হ্যান্ডলিং
    if text == BTN_BATCH_ON:
        batch_mode_users[user_id] = True
        count = len(user_queues[user_id])
        await update.message.reply_text(
            f"📥 **Batch Mode ON** (Queued: {count})\n\n"
            "Send TikTok links one by one (duplicates will be skipped).\n"
            "When finished, tap **🚀 Download All**.",
            reply_markup=get_batch_keyboard(),
            parse_mode="Markdown",
        )
        return

    if text == BTN_BATCH_OFF:
        batch_mode_users[user_id] = False
        await update.message.reply_text(
            "❌ Batch Mode OFF. Links will now download immediately.",
            reply_markup=get_normal_keyboard(),
        )
        return

    if text == BTN_CLEAR_QUEUE:
        user_queues[user_id].clear()
        await update.message.reply_text("🗑️ Queue cleared.")
        return

    if text == BTN_SEND_ALL:
        await handle_batch_process(update)
        return

    if text == BTN_TODAY:
        await handle_today_videos(update)
        return

    # ২. TikTok লিংক খোঁজা
    urls = TIKTOK_REGEX.findall(text)
    if not urls:
        await update.message.reply_text(
            "Please send a valid TikTok link or use the buttons below."
        )
        return

    # ৩. ব্যাচ মোড + ডুপ্লিকেট প্রোটেকশন (#4)
    if batch_mode_users[user_id]:
        existing_keys = {
            normalize_tiktok_url(u) for u in user_queues[user_id]
        }
        added_count = 0
        duplicate_count = 0

        for u in urls:
            key = normalize_tiktok_url(u)
            if key in existing_keys:
                duplicate_count += 1
            else:
                existing_keys.add(key)
                user_queues[user_id].append(u)
                added_count += 1

        total_queued = len(user_queues[user_id])
        if added_count > 0 and duplicate_count == 0:
            await update.message.reply_text(
                f"✅ Added {added_count} link(s)! (Total queued: **{total_queued}**)",
                parse_mode="Markdown",
            )
        elif added_count > 0 and duplicate_count > 0:
            await update.message.reply_text(
                f"✅ Added {added_count} new link(s), skipped {duplicate_count} duplicate(s). (Total queued: **{total_queued}**)",
                parse_mode="Markdown",
            )
        else:
            await update.message.reply_text(
                f"⚠️ This link is already added! (Total queued: **{total_queued}**)",
                parse_mode="Markdown",
            )
        return

    # ৪. নরমাল মোড: এক মেসেজে ১টি বা একাধিক লিংক থাকলে সবগুলো ডাউনলোড করা
    lock = user_locks[user_id]
    if lock.locked():
        await update.message.reply_text(
            "⏳ Another download is in progress. Please wait."
        )
        return

    async with lock:
        status_msg = await update.message.reply_text("⏳ Starting download...")
        total = len(urls)
        video_batch: list[str] = []
        failed_errors: list[str] = []
        success_count = 0

        for idx, url in enumerate(urls, start=1):
            label = (
                f"⏳ Downloading ({idx}/{total})..."
                if total > 1
                else "⏳ Downloading..."
            )
            progress = ProgressUpdater(status_msg, label)
            await progress.update(custom_pct=0, force=True)

            kind, paths, err = await smart_download_tiktok(url, progress)

            if kind == "video" and paths:
                video_batch.extend(paths)
                success_count += 1
                if len(video_batch) == 10:
                    await send_videos_album(update.message, user_id, video_batch)
                    video_batch.clear()

            elif kind == "photos" and paths:
                if video_batch:
                    await send_videos_album(update.message, user_id, video_batch)
                    video_batch.clear()
                await send_photos_album(update.message, user_id, paths)
                success_count += 1

            else:
                failed_errors.append(err or "Download failed")

        if video_batch:
            await send_videos_album(update.message, user_id, video_batch)
            video_batch.clear()

        try:
            await status_msg.delete()
        except Exception:
            pass

        if success_count > 0:
            done_text = "Download Complete ✅"
            if failed_errors:
                done_text += "\n⚠️ Some failed: " + ", ".join(failed_errors)
            await update.message.reply_text(done_text)
        else:
            await update.message.reply_text(
                f"❌ Download failed: {failed_errors[0]}"
            )


# ================= Telegram ও FastAPI সেটআপ =================
ptb_app = Application.builder().token(BOT_TOKEN).build()
ptb_app.add_handler(CommandHandler("start", start_cmd))
ptb_app.add_handler(
    MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text_message)
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await ptb_app.initialize()

    if WEBHOOK_BASE_URL:
        webhook_url = f"{WEBHOOK_BASE_URL.rstrip('/')}/telegram"
        await ptb_app.bot.set_webhook(
            url=webhook_url,
            secret_token=WEBHOOK_SECRET,
        )
        await ptb_app.start()
        print(f"Webhook active at: {webhook_url}")
    else:
        await ptb_app.bot.delete_webhook(drop_pending_updates=True)
        await ptb_app.start()
        await ptb_app.updater.start_polling(drop_pending_updates=True)
        print("Running locally in polling mode...")

    yield

    if ptb_app.updater and ptb_app.updater.running:
        await ptb_app.updater.stop()
    await ptb_app.stop()
    await ptb_app.shutdown()


app = FastAPI(lifespan=lifespan)


@app.api_route("/", methods=["GET", "HEAD"])
@app.api_route("/health", methods=["GET", "HEAD"])
async def health_check():
    return {"status": "ok", "bot": "running"}


@app.post("/telegram")
async def telegram_webhook(
    request: Request,
    x_telegram_bot_api_secret_token: str | None = Header(default=None),
) -> Response:
    if x_telegram_bot_api_secret_token != WEBHOOK_SECRET:
        return Response(status_code=HTTPStatus.FORBIDDEN)

    data = await request.json()
    update = Update.de_json(data, ptb_app.bot)

    task = asyncio.create_task(ptb_app.process_update(update))
    background_tasks.add(task)
    task.add_done_callback(background_tasks.discard)

    return Response(status_code=HTTPStatus.OK)
