import os
import re
import uuid
import asyncio
import hashlib
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import datetime, timezone, timedelta
from http import HTTPStatus

import yt_dlp
from fastapi import FastAPI, Request, Response, Header
from telegram import (
    Update,
    ReplyKeyboardMarkup,
    KeyboardButton,
    InputMediaVideo,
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

# Render নিজে থেকেই RENDER_EXTERNAL_URL সেট করে দেয়
WEBHOOK_BASE_URL = (
    os.getenv("WEBHOOK_URL") or os.getenv("RENDER_EXTERNAL_URL") or ""
).strip()

# Webhook সিকিউরিটি টোকেন (BOT_TOKEN থেকে অটো তৈরি হবে)
WEBHOOK_SECRET = hashlib.sha256(BOT_TOKEN.encode()).hexdigest()[:32]

DOWNLOAD_DIR = "downloads"
os.makedirs(DOWNLOAD_DIR, exist_ok=True)

# বাংলাদেশ সময় (UTC+6)
BD_TZ = timezone(timedelta(hours=6))

# TikTok লিংক চেনার Regex
TIKTOK_REGEX = re.compile(r"https?://(?:www\.|vm\.|vt\.|m\.)?tiktok\.com/[^\s]+")

# ================= বাটন ও কিবোর্ড =================
BTN_BATCH_ON = "📥 একসাথে লিংক দিন"
BTN_BATCH_OFF = "❌ ব্যাচ মোড বন্ধ"
BTN_SEND_ALL = "🚀 সব ভিডিও পাঠাও"
BTN_CLEAR_QUEUE = "🗑️ লিস্ট ক্লিয়ার"
BTN_TODAY = "📅 আজকের সব ভিডিও"
BTN_HELP = "ℹ️ সাহায্য"


def get_normal_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        [
            [KeyboardButton(BTN_BATCH_ON), KeyboardButton(BTN_TODAY)],
            [KeyboardButton(BTN_HELP)],
        ],
        resize_keyboard=True,
    )


def get_batch_keyboard() -> ReplyKeyboardMarkup:
    return ReplyKeyboardMarkup(
        [
            [KeyboardButton(BTN_SEND_ALL), KeyboardButton(BTN_CLEAR_QUEUE)],
            [KeyboardButton(BTN_BATCH_OFF), KeyboardButton(BTN_TODAY)],
        ],
        resize_keyboard=True,
    )


# ================= ইন-মেমোরি স্টোরেজ =================
# ইউজার ব্যাচ মোডে আছে কি না
batch_mode_users: dict[int, bool] = defaultdict(bool)
# ব্যাচ মোডে জমা রাখা লিংকের লিস্ট
user_queues: dict[int, list[str]] = defaultdict(list)
# আজকের ডাউনলোড করা ভিডিওর file_id: {user_id: {"date": "YYYY-MM-DD", "files": [file_id, ...]}}
today_downloads: dict[int, dict] = {}
# একই ইউজার যেন একসাথে ডাবল প্রসেস শুরু না করে সেজন্য লক
user_locks: dict[int, asyncio.Lock] = defaultdict(asyncio.Lock)
# ব্যাকগ্রাউন্ড টাস্ক ট্র্যাকিং
background_tasks: set[asyncio.Task] = set()


def get_today_str() -> str:
    return datetime.now(BD_TZ).strftime("%Y-%m-%d")


def save_today_file_id(user_id: int, file_id: str) -> None:
    today = get_today_str()
    record = today_downloads.get(user_id)
    if not record or record.get("date") != today:
        today_downloads[user_id] = {"date": today, "files": [file_id]}
    else:
        record["files"].append(file_id)


def get_today_file_ids(user_id: int) -> list[str]:
    today = get_today_str()
    record = today_downloads.get(user_id)
    if not record or record.get("date") != today:
        return []
    return record.get("files", [])


# ================= ভিডিও ডাউনলোড ফাংশন =================
def download_tiktok_sync(url: str, output_template: str) -> str:
    ydl_opts = {
        # Render-এ ffmpeg ছাড়াই সরাসরি MP4 নামানোর জন্য
        "format": "best[ext=mp4]/best",
        "outtmpl": output_template,
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
    }
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=True)
        requested = info.get("requested_downloads")
        if requested and requested[0].get("filepath"):
            return requested[0]["filepath"]
        return ydl.prepare_filename(info)


async def safe_download_video(url: str) -> tuple[str | None, str | None]:
    """ভিডিও ডাউনলোড করে (file_path, error_message) রিটার্ন করে।"""
    unique_name = f"{uuid.uuid4()}.%(ext)s"
    output_template = os.path.join(DOWNLOAD_DIR, unique_name)
    file_path = None
    try:
        file_path = await asyncio.to_thread(
            download_tiktok_sync, url, output_template
        )
        if not os.path.exists(file_path):
            return None, "ফাইল পাওয়া যায়নি।"

        size_mb = os.path.getsize(file_path) / (1024 * 1024)
        if size_mb > 49.5:
            os.remove(file_path)
            return None, "ভিডিওটির সাইজ ৫০ এমবির বেশি।"

        return file_path, None
    except Exception as e:
        if file_path and os.path.exists(file_path):
            os.remove(file_path)
        return None, str(e)


async def send_local_videos_group(
    message, user_id: int, file_paths: list[str]
) -> None:
    """লোকাল ফাইলগুলোকে অ্যালবাম (Media Group) আকারে পাঠিয়ে ফাইল ডিলিট করে।"""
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
                    save_today_file_id(user_id, sent.video.file_id)
        else:
            media = []
            for path in file_paths:
                f = open(path, "rb")
                handles.append(f)
                media.append(InputMediaVideo(media=f, supports_streaming=True))

            sent_messages = await message.reply_media_group(media=media)
            for msg in sent_messages:
                if msg.video:
                    save_today_file_id(user_id, msg.video.file_id)
    except Exception:
        # কোনো কারণে মিডিয়া গ্রুপ ফেল করলে আলাদাভাবে পাঠানোর চেষ্টা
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
                            save_today_file_id(user_id, sent.video.file_id)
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


# ================= বট হ্যান্ডলারসমূহ =================
async def start_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user_id = update.effective_user.id
    batch_mode_users[user_id] = False
    await update.message.reply_text(
        "👋 স্বাগতম! আমি আপনার TikTok ভিডিও ডাউনলোডার বট।\n\n"
        "• সরাসরি কোনো TikTok লিংক দিলে সাথে সাথে ডাউনলোড করে দেব।\n"
        "• অনেকগুলো ভিডিও একসাথে নিতে চাইলে নিচের **'📥 একসাথে লিংক দিন'** বাটনে চাপ দিন।\n"
        "• আজকে ডাউনলোড করা সব ভিডিও একসাথে পেতে **'📅 আজকের সব ভিডিও'** বাটনে চাপ দিন।",
        reply_markup=get_normal_keyboard(),
        parse_mode="Markdown",
    )


async def handle_help(update: Update) -> None:
    await update.message.reply_text(
        "📌 **ব্যবহারের নিয়ম:**\n\n"
        "১. **একটা ভিডিও:** যেকোনো পাবলিক TikTok লিংক পাঠান, সাথে সাথে ভিডিও পাবেন।\n"
        "২. **অনেকগুলো ভিডিও একসাথে (Batch Mode):**\n"
        "   - '📥 একসাথে লিংক দিন' বাটনে চাপ দিন।\n"
        "   - এরপর একটার পর একটা লিংক পাঠাতে থাকুন (বট তখন ডাউনলোড না করে জমা রাখবে)।\n"
        "   - সব লিংক দেওয়া শেষ হলে '🚀 সব ভিডিও পাঠাও' বাটনে ক্লিক করুন।\n"
        "৩. **আজকের ভিডিও:** '📅 আজকের সব ভিডিও' বাটনে চাপ দিলে আজকে যত ভিডিও ডাউনলোড করেছেন সব একসাথে চলে আসবে।",
        parse_mode="Markdown",
    )


async def handle_today_videos(update: Update) -> None:
    user_id = update.effective_user.id
    file_ids = get_today_file_ids(user_id)

    if not file_ids:
        await update.message.reply_text("আজকে এখনো কোনো ভিডিও ডাউনলোড করা হয়নি।")
        return

    await update.message.reply_text(
        f"📅 আজকে ডাউনলোড করা মোট **{len(file_ids)}টি** ভিডিও পাঠানো হচ্ছে...",
        parse_mode="Markdown",
    )

    # টেলিগ্রাম অ্যালবামে একবারে সর্বোচ্চ ১০টি পাঠানো যায়
    for i in range(0, len(file_ids), 10):
        chunk = file_ids[i : i + 10]
        if len(chunk) == 1:
            await update.message.reply_video(
                video=chunk[0], supports_streaming=True
            )
        else:
            media = [
                InputMediaVideo(media=fid, supports_streaming=True)
                for fid in chunk
            ]
            await update.message.reply_media_group(media=media)
        await asyncio.sleep(0.5)


async def handle_batch_process(update: Update) -> None:
    user_id = update.effective_user.id
    lock = user_locks[user_id]

    if lock.locked():
        await update.message.reply_text(
            "⏳ আপনার আগের ব্যাচ প্রসেস হচ্ছে, দয়া করে একটু অপেক্ষা করুন।"
        )
        return

    urls = user_queues.get(user_id, []).copy()
    if not urls:
        await update.message.reply_text(
            "আপনার লিস্টে কোনো লিংক জমা নেই! আগে একটার পর একটা TikTok লিংক পাঠান।"
        )
        return

    async with lock:
        user_queues[user_id].clear()
        batch_mode_users[user_id] = False

        total = len(urls)
        status_msg = await update.message.reply_text(
            f"⏳ মোট {total}টি ভিডিও ডাউনলোড শুরু হচ্ছে...",
            reply_markup=get_normal_keyboard(),
        )

        downloaded_batch: list[str] = []
        failed_count = 0

        for idx, url in enumerate(urls, start=1):
            try:
                await status_msg.edit_text(
                    f"⏳ ভিডিও ডাউনলোড হচ্ছে: {idx}/{total}..."
                )
            except Exception:
                pass

            file_path, err = await safe_download_video(url)
            if file_path:
                downloaded_batch.append(file_path)
            else:
                failed_count += 1

            # ১০টি জমা হলেই সাথে সাথে অ্যালবাম আকারে পাঠিয়ে ডিস্ক খালি করা (Render 512MB RAM সেফ রাখার জন্য)
            if len(downloaded_batch) == 10:
                try:
                    await status_msg.edit_text(
                        f"📤 {idx}/{total} পর্যন্ত ভিডিও পাঠানো হচ্ছে..."
                    )
                except Exception:
                    pass
                await send_local_videos_group(
                    update.message, user_id, downloaded_batch
                )
                downloaded_batch.clear()

        # বাকি থাকা ১০টির কম ভিডিওগুলো পাঠানো
        if downloaded_batch:
            try:
                await status_msg.edit_text("📤 শেষের ভিডিওগুলো পাঠানো হচ্ছে...")
            except Exception:
                pass
            await send_local_videos_group(
                update.message, user_id, downloaded_batch
            )
            downloaded_batch.clear()

        success_count = total - failed_count
        summary = f"✅ কাজ সম্পন্ন! মোট {success_count}টি ভিডিও পাঠানো হয়েছে।"
        if failed_count > 0:
            summary += f"\n⚠️ {failed_count}টি ভিডিও ডাউনলোড করা যায়নি (প্রাইভেট বা ৫০ এমবির বড় হতে পারে)।"

        try:
            await status_msg.edit_text(summary)
        except Exception:
            await update.message.reply_text(summary)


async def handle_text_message(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    if not update.message or not update.message.text:
        return

    user_id = update.effective_user.id
    text = update.message.text.strip()

    # ১. বাটন চেক
    if text == BTN_BATCH_ON:
        batch_mode_users[user_id] = True
        count = len(user_queues[user_id])
        await update.message.reply_text(
            f"📥 **ব্যাচ মোড চালু হয়েছে!** (বর্তমান লিস্টে লিংক: {count}টি)\n\n"
            "এখন একটার পর একটা TikTok লিংক পাঠাতে থাকুন। আমি সব জমা রাখব।\n"
            "সব দেওয়া শেষ হলে **'🚀 সব ভিডিও পাঠাও'** বাটনে চাপ দেবেন।",
            reply_markup=get_batch_keyboard(),
            parse_mode="Markdown",
        )
        return

    if text == BTN_BATCH_OFF:
        batch_mode_users[user_id] = False
        await update.message.reply_text(
            "❌ ব্যাচ মোড বন্ধ করা হয়েছে। এখন লিংক দিলে সাথে সাথে ডাউনলোড হবে।",
            reply_markup=get_normal_keyboard(),
        )
        return

    if text == BTN_CLEAR_QUEUE:
        user_queues[user_id].clear()
        await update.message.reply_text("🗑️ জমা করা সব লিংক মুছে ফেলা হয়েছে।")
        return

    if text == BTN_SEND_ALL:
        await handle_batch_process(update)
        return

    if text == BTN_TODAY:
        await handle_today_videos(update)
        return

    if text == BTN_HELP:
        await handle_help(update)
        return

    # ২. TikTok লিংক চেক
    urls = TIKTOK_REGEX.findall(text)
    if not urls:
        await update.message.reply_text(
            "দয়া করে একটি সঠিক TikTok ভিডিওর লিংক দিন অথবা নিচের বাটন ব্যবহার করুন।"
        )
        return

    # ৩. ব্যাচ মোড চালু থাকলে শুধু লিস্টে জমা রাখা
    if batch_mode_users[user_id]:
        user_queues[user_id].extend(urls)
        total_queued = len(user_queues[user_id])
        await update.message.reply_text(
            f"✅ {len(urls)}টি লিংক যুক্ত হয়েছে! (মোট জমা: **{total_queued}টি**)\n"
            "আরও লিংক দিতে পারেন, অথবা সব শেষ হলে **'🚀 সব ভিডিও পাঠাও'** বাটনে চাপ দিন।",
            parse_mode="Markdown",
        )
        return

    # ৪. নরমাল মোড: সাথে সাথে ডাউনলোড করে পাঠানো
    status_msg = await update.message.reply_text("⏳ ভিডিও ডাউনলোড হচ্ছে...")
    url = urls[0]
    file_path, err = await safe_download_video(url)

    if not file_path:
        await status_msg.edit_text(
            f"❌ ডাউনলোড করা যায়নি। কারণ: {err or 'লিংকটি পাবলিক কি না যাচাই করুন।'}"
        )
        return

    try:
        await send_local_videos_group(update.message, user_id, [file_path])
        await status_msg.delete()
    except Exception:
        await status_msg.edit_text("❌ ভিডিও পাঠাতে সমস্যা হয়েছে।")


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

    # ব্যাকগ্রাউন্ডে প্রসেস করা হচ্ছে যাতে বড় ব্যাচ ডাউনলোডে Telegram টাইমআউট না করে
    task = asyncio.create_task(ptb_app.process_update(update))
    background_tasks.add(task)
    task.add_done_callback(background_tasks.discard)

    return Response(status_code=HTTPStatus.OK)
