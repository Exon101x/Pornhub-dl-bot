"""Instant-run Pornhub Telegram Bot (Multi-User Pro Edition) for VPS / Docker / Termux / Kaggle / Colab.

Architecture modeled after Exon101x/hqporner-dl-bot, powered by EchterAlsFake/unofficial-api-for-pornhub.

Features:
- Telethon (MTProto) + cryptg with 512 KB parallel uploader for native 2 GB uploads
- Pluggable storage backend: Atomic JSON, SQLite WAL, or MongoDB Atlas
- Per-user rate limiting: command cooldown, download cooldown, per-user concurrency cap, & daily quota
- Admin suite (ADMIN_USER_IDS): bypass limits, /admin, /ban, /unban, /vip, /users, /broadcast, /cancelall, /backup, /exportcsv
- Modern Telegram HTML <blockquote> cards, in-place menu navigation, & paginated numbered search results
- Animated live download & upload progress cards (▰▱ bar, spinner, size, speed, ETA, cancel)
- Rich /settings (Default Quality, Auto-Download, Video/Document mode, Thumbnails, Spoiler, Remux, Page Size)
- Tools: /video, /audio (MP3), /clip, /rename, /setprefix, /setsuffix, /setthumb, /favorites, /history, inline @bot search
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
import csv
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
from html import escape
import inspect
import io
import json
import logging
import math
import os
from pathlib import Path
import re
import secrets
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
from typing import Any, Callable
from urllib.parse import urlparse

import aiohttp
from dotenv import load_dotenv
from PIL import Image
from pornhub_api import Client as PHClient, DownloadConfigHLS
from telethon import Button, TelegramClient, events, functions as tl_functions, types as tl_types, utils as tl_utils
from telethon.errors import FloodWaitError, MessageNotModifiedError, UserNotParticipantError
from telethon.helpers import generate_random_long
from telethon.tl.functions.upload import SaveBigFilePartRequest, SaveFilePartRequest
from telethon.tl.types import DocumentAttributeAudio, DocumentAttributeVideo, InputFile, InputFileBig

try:
    from base_api import (
        BotDetection,
        DownloadCancelled,
        DownloadFailed,
        NetworkError,
        NotFound,
        ProxyError,
        RegionBlocked,
        VideoUnavailable,
    )
except ImportError:
    from base_api.modules.errors import DownloadCancelled, DownloadFailed  # type: ignore
    BotDetection = NetworkError = NotFound = ProxyError = RegionBlocked = VideoUnavailable = Exception  # type: ignore

try:
    from base_api.modules.errors import AccessDeniedError, MediaLoadError  # type: ignore
except ImportError:
    AccessDeniedError = type("AccessDeniedError", (Exception,), {})
    MediaLoadError = type("MediaLoadError", (Exception,), {})

if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass

load_dotenv()

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger("pornhub-dl-bot")

try:
    from base_api import configure_app_logging  # type: ignore

    configure_app_logging(level=logging.WARNING)
except Exception:
    pass


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

def _parse_int_set(raw: str) -> set[int]:
    out: set[int] = set()
    for part in raw.split(","):
        part = part.strip()
        if part and part.lstrip("-").isdigit():
            out.add(int(part))
    return out


def _parse_float(raw: str | None) -> float | None:
    if not raw or not raw.strip():
        return None
    try:
        return float(raw.strip())
    except ValueError:
        return None


@dataclass(slots=True)
class Config:
    bot_token: str
    api_id: int
    api_hash: str
    admin_user_ids: set[int] = field(default_factory=set)
    allowed_user_ids: set[int] = field(default_factory=set)
    max_upload_mb: int = 2000
    upload_workers: int = 8
    download_workers: int = 8
    max_concurrent_downloads: int = 3
    max_user_concurrent_downloads: int = 1
    command_cooldown_sec: int = 3
    download_cooldown_sec: int = 30
    daily_download_limit: int = 15
    page_size: int = 5
    download_dir: Path | None = None
    bot_data_file: Path = field(default_factory=lambda: Path("bot_data.json"))
    custom_thumbs_dir: Path = field(default_factory=lambda: Path("user_thumbs"))
    vpn_dir: Path = field(default_factory=lambda: Path("vpn_configs"))
    database_url: str = ""
    mongodb_uri: str = ""
    mongodb_db: str = "pornhub_bot"
    sqlite_db_file: Path = field(default_factory=lambda: Path("bot_data.db"))
    max_queue_size: int = 50
    global_upload_slots: int = 16
    api_concurrency: int = 8
    io_thread_workers: int = 12
    download_timeout_sec: int = 1800
    upload_timeout_sec: int = 1800
    meta_cache_ttl_sec: int = 900
    tg_proxy: str | None = None
    tg_auto_proxy: bool = True
    proxy_url: str | None = None
    proxy_list_url: str | None = None
    request_delay_sec: float | None = None
    max_bandwidth_mbps: float | None = None
    ffmpeg_path: str | None = None
    force_sub_channel: str = ""
    log_channel_id: int | None = None
    auto_post_channel: str = ""
    min_free_disk_mb: int = 1500
    referral_reward_threshold: int = 3
    referral_reward_days: int = 2
    health_port: int = 0
    max_fetch_results: int = 25

    @classmethod
    def from_env(cls) -> "Config":
        token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
        api_id_raw = os.getenv("TELEGRAM_API_ID", "").strip()
        api_hash = os.getenv("TELEGRAM_API_HASH", "").strip()
        missing = [
            k for k, v in (
                ("TELEGRAM_BOT_TOKEN", token),
                ("TELEGRAM_API_ID", api_id_raw),
                ("TELEGRAM_API_HASH", api_hash),
            ) if not v
        ]
        if missing:
            raise RuntimeError(
                f"Missing required environment variables: {', '.join(missing)}. "
                "Edit .env and restart."
            )

        dl_dir_raw = os.getenv("DOWNLOAD_DIR", "").strip()
        dl_dir = Path(dl_dir_raw).resolve() if dl_dir_raw else None
        if dl_dir:
            dl_dir.mkdir(parents=True, exist_ok=True)

        thumbs_dir = Path(os.getenv("CUSTOM_THUMBS_DIR", "user_thumbs")).resolve()
        thumbs_dir.mkdir(parents=True, exist_ok=True)
        vpn_dir = Path(os.getenv("VPN_DIR", "vpn_configs")).resolve()
        vpn_dir.mkdir(parents=True, exist_ok=True)

        log_ch_raw = os.getenv("LOG_CHANNEL_ID", "").strip()
        log_ch = int(log_ch_raw) if log_ch_raw and log_ch_raw.lstrip("-").isdigit() else None

        return cls(
            bot_token=token,
            api_id=int(api_id_raw),
            api_hash=api_hash,
            admin_user_ids=_parse_int_set(os.getenv("ADMIN_USER_IDS", "")),
            allowed_user_ids=_parse_int_set(os.getenv("ALLOWED_USER_IDS", "")),
            max_upload_mb=max(50, int(os.getenv("MAX_UPLOAD_MB", "2000"))),
            upload_workers=max(1, min(16, int(os.getenv("UPLOAD_WORKERS", "8")))),
            download_workers=max(1, min(16, int(os.getenv("DOWNLOAD_WORKERS", "8")))),
            max_concurrent_downloads=max(1, int(os.getenv("MAX_CONCURRENT_DOWNLOADS", "3"))),
            max_user_concurrent_downloads=max(1, int(os.getenv("MAX_USER_CONCURRENT_DOWNLOADS", "1"))),
            command_cooldown_sec=max(0, int(os.getenv("COMMAND_COOLDOWN_SEC", "3"))),
            download_cooldown_sec=max(0, int(os.getenv("DOWNLOAD_COOLDOWN_SEC", "30"))),
            daily_download_limit=max(0, int(os.getenv("DAILY_DOWNLOAD_LIMIT", "15"))),
            page_size=max(3, min(10, int(os.getenv("PAGE_SIZE", "5")))),
            download_dir=dl_dir,
            bot_data_file=Path(os.getenv("BOT_DATA_FILE", "bot_data.json")),
            custom_thumbs_dir=thumbs_dir,
            vpn_dir=vpn_dir,
            database_url=os.getenv("DATABASE_URL", "").strip(),
            mongodb_uri=os.getenv("MONGODB_URI", "").strip(),
            mongodb_db=os.getenv("MONGODB_DB", "pornhub_bot").strip() or "pornhub_bot",
            sqlite_db_file=Path(os.getenv("SQLITE_DB_FILE", "bot_data.db")),
            max_queue_size=max(5, int(os.getenv("MAX_QUEUE_SIZE", "50"))),
            global_upload_slots=max(2, int(os.getenv("GLOBAL_UPLOAD_SLOTS", "16"))),
            api_concurrency=max(1, int(os.getenv("API_CONCURRENCY", "8"))),
            io_thread_workers=max(2, int(os.getenv("IO_THREAD_WORKERS", "12"))),
            download_timeout_sec=max(60, int(os.getenv("DOWNLOAD_TIMEOUT_SEC", "1800"))),
            upload_timeout_sec=max(60, int(os.getenv("UPLOAD_TIMEOUT_SEC", "1800"))),
            meta_cache_ttl_sec=max(60, int(os.getenv("META_CACHE_TTL_SEC", "900"))),
            tg_proxy=os.getenv("TG_PROXY", "").strip() or None,
            tg_auto_proxy=os.getenv("TG_AUTO_PROXY", "true").strip().lower() in {"1", "true", "yes", "on"},
            proxy_url=os.getenv("PROXY_URL", "").strip() or None,
            proxy_list_url=os.getenv("PROXY_LIST_URL", "").strip() or None,
            request_delay_sec=_parse_float(os.getenv("REQUEST_DELAY_SEC")),
            max_bandwidth_mbps=_parse_float(os.getenv("MAX_BANDWIDTH_MBPS")),
            ffmpeg_path=os.getenv("FFMPEG_PATH", "").strip() or None,
            force_sub_channel=os.getenv("FORCE_SUB_CHANNEL", "").strip(),
            log_channel_id=log_ch,
            auto_post_channel=os.getenv("AUTO_POST_CHANNEL", "").strip(),
            min_free_disk_mb=max(200, int(os.getenv("MIN_FREE_DISK_MB", "1500"))),
            referral_reward_threshold=max(1, int(os.getenv("REFERRAL_REWARD_THRESHOLD", "3"))),
            referral_reward_days=max(1, int(os.getenv("REFERRAL_REWARD_DAYS", "2"))),
            health_port=max(0, int(os.getenv("HEALTH_PORT", "0"))),
            max_fetch_results=max(5, min(50, int(os.getenv("MAX_FETCH_RESULTS", "25")))),
        )


# ---------------------------------------------------------------------------
# Pluggable Storage Backend (Atomic JSON / SQLite WAL / MongoDB Atlas)
# ---------------------------------------------------------------------------

def _default_data() -> dict[str, Any]:
    return {
        "users": {},
        "banned": [],
        "vip": [],
        "allowed": [],
        "media_cache": {},
        "promo_codes": {},
        "settings": {
            "maintenance": False,
            "paused": False,
            "force_sub_channel": "",
            "log_channel_id": None,
            "proxy_url": "",
            "proxy_list_url": "",
            "auto_rotate_proxy": True,
            "auto_post_channel": "",
            "vpn_autoconnect": False,
            "star_price_30d": 100,
        },
        "stats": {
            "total_downloads": 0,
            "total_bytes": 0,
            "started_at": datetime.now(timezone.utc).isoformat(),
        },
    }


def _default_user_record(user_id: int, username: str = "", full_name: str = "") -> dict[str, Any]:
    return {
        "user_id": user_id,
        "username": username,
        "full_name": full_name,
        "joined_at": datetime.now(timezone.utc).isoformat(),
        "downloads_total": 0,
        "downloads_today": 0,
        "quota_day": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "default_quality": "ask",
        "auto_download": False,
        "send_as_document": False,
        "use_spoiler": False,
        "attach_thumbnail": True,
        "remux_mp4": True,
        "caption_mode": "full",
        "page_size": 5,
        "prefix": "",
        "suffix": "",
        "favorites": [],
        "history": [],
        "recent_searches": [],
        "watchlist": [],
        "watermark": "",
        "vip_until": 0.0,
        "referred_by": None,
        "referrals": [],
    }


class StorageBackend:
    """Thread-safe persistence layer supporting Atomic JSON, SQLite WAL, and MongoDB Atlas."""

    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self._lock = threading.RLock()
        self.mode = self._detect_mode()
        self._mongo_col = None
        self._sqlite_conn: sqlite3.Connection | None = None
        self.data: dict[str, Any] = _default_data()
        self._init_backend()
        self.load()

    def _detect_mode(self) -> str:
        db_url = self.cfg.database_url.lower()
        if self.cfg.mongodb_uri or db_url.startswith("mongodb"):
            return "mongodb"
        if db_url.startswith("sqlite") or db_url == "sqlite":
            return "sqlite"
        return "json"

    def _init_backend(self) -> None:
        if self.mode == "mongodb":
            try:
                from pymongo import MongoClient

                uri = self.cfg.mongodb_uri or self.cfg.database_url
                client = MongoClient(uri, serverSelectionTimeoutMS=8000)
                self._mongo_col = client[self.cfg.mongodb_db]["bot_state"]
                logger.info("Storage backend: MongoDB (%s)", self.cfg.mongodb_db)
            except Exception as exc:
                logger.warning("MongoDB init failed (%s); falling back to JSON.", exc)
                self.mode = "json"
        elif self.mode == "sqlite":
            db_path = self.cfg.sqlite_db_file
            if self.cfg.database_url.startswith("sqlite:///"):
                db_path = Path(self.cfg.database_url.replace("sqlite:///", "", 1))
            db_path.parent.mkdir(parents=True, exist_ok=True)
            self._sqlite_conn = sqlite3.connect(str(db_path), check_same_thread=False)
            self._sqlite_conn.execute("PRAGMA journal_mode=WAL;")
            self._sqlite_conn.execute(
                "CREATE TABLE IF NOT EXISTS kv_store (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
            )
            self._sqlite_conn.commit()
            logger.info("Storage backend: SQLite WAL (%s)", db_path)
        else:
            self.cfg.bot_data_file.parent.mkdir(parents=True, exist_ok=True)
            logger.info("Storage backend: Atomic JSON (%s)", self.cfg.bot_data_file)

    def load(self) -> None:
        with self._lock:
            loaded: dict[str, Any] | None = None
            if self.mode == "mongodb" and self._mongo_col is not None:
                doc = self._mongo_col.find_one({"_id": "state"})
                if doc and "payload" in doc:
                    loaded = doc["payload"]
            elif self.mode == "sqlite" and self._sqlite_conn is not None:
                row = self._sqlite_conn.execute(
                    "SELECT value FROM kv_store WHERE key = 'state'"
                ).fetchone()
                if row:
                    loaded = json.loads(row[0])
            else:
                if self.cfg.bot_data_file.exists():
                    try:
                        loaded = json.loads(self.cfg.bot_data_file.read_text(encoding="utf-8"))
                    except Exception as exc:
                        logger.warning("Corrupt JSON state (%s); starting fresh.", exc)

            base = _default_data()
            if isinstance(loaded, dict):
                for key in base:
                    if key in loaded:
                        if isinstance(base[key], dict) and isinstance(loaded[key], dict):
                            base[key].update(loaded[key])
                        else:
                            base[key] = loaded[key]
            # Seed force_sub / log_channel from env if unset in persisted state
            if not base["settings"].get("force_sub_channel") and self.cfg.force_sub_channel:
                base["settings"]["force_sub_channel"] = self.cfg.force_sub_channel
            if base["settings"].get("log_channel_id") is None and self.cfg.log_channel_id is not None:
                base["settings"]["log_channel_id"] = self.cfg.log_channel_id
            if not base["settings"].get("proxy_url") and self.cfg.proxy_url:
                base["settings"]["proxy_url"] = self.cfg.proxy_url
            if not base["settings"].get("proxy_list_url") and self.cfg.proxy_list_url:
                base["settings"]["proxy_list_url"] = self.cfg.proxy_list_url
            if not base["settings"].get("auto_post_channel") and self.cfg.auto_post_channel:
                base["settings"]["auto_post_channel"] = self.cfg.auto_post_channel
            self.data = base

    def save(self) -> None:
        with self._lock:
            payload = json.dumps(self.data, ensure_ascii=False, indent=2)
            if self.mode == "mongodb" and self._mongo_col is not None:
                self._mongo_col.replace_one({"_id": "state"}, {"_id": "state", "payload": self.data}, upsert=True)
            elif self.mode == "sqlite" and self._sqlite_conn is not None:
                self._sqlite_conn.execute(
                    "INSERT OR REPLACE INTO kv_store (key, value) VALUES ('state', ?)",
                    (payload,),
                )
                self._sqlite_conn.commit()
            else:
                tmp = self.cfg.bot_data_file.with_suffix(".tmp")
                tmp.write_text(payload, encoding="utf-8")
                os.replace(tmp, self.cfg.bot_data_file)

    def get_user(self, user_id: int, username: str = "", full_name: str = "") -> dict[str, Any]:
        with self._lock:
            key = str(user_id)
            rec = self.data["users"].get(key)
            if rec is None:
                rec = _default_user_record(user_id, username, full_name)
                rec["page_size"] = self.cfg.page_size
                self.data["users"][key] = rec
                self.save()
            else:
                changed = False
                if username and rec.get("username") != username:
                    rec["username"] = username
                    changed = True
                if full_name and rec.get("full_name") != full_name:
                    rec["full_name"] = full_name
                    changed = True
                today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
                if rec.get("quota_day") != today:
                    rec["quota_day"] = today
                    rec["downloads_today"] = 0
                    changed = True
                if changed:
                    self.save()
            return rec

    def is_admin(self, user_id: int) -> bool:
        return user_id in self.cfg.admin_user_ids

    def is_vip(self, user_id: int) -> bool:
        if user_id in self.data["vip"] or self.is_admin(user_id):
            return True
        rec = self.data["users"].get(str(user_id))
        if rec and float(rec.get("vip_until", 0.0)) > time.time():
            return True
        return False

    def grant_vip_days(self, user_id: int, days: int) -> float:
        with self._lock:
            rec = self.get_user(user_id)
            base = max(time.time(), float(rec.get("vip_until", 0.0)))
            rec["vip_until"] = base + days * 86400.0
            self.save()
            return float(rec["vip_until"])

    def put_media_cache(self, key: str, file_id: str, title: str, size_bytes: int) -> None:
        with self._lock:
            cache = self.data.setdefault("media_cache", {})
            cache[key] = {"file_id": file_id, "title": title[:80], "size": size_bytes, "ts": int(time.time())}
            if len(cache) > 500:
                oldest = sorted(cache.items(), key=lambda kv: kv[1].get("ts", 0))[:100]
                for k, _ in oldest:
                    cache.pop(k, None)
            self.save()

    def is_banned(self, user_id: int) -> bool:
        return user_id in self.data["banned"] and not self.is_admin(user_id)

    def is_allowed(self, user_id: int) -> bool:
        if self.is_admin(user_id):
            return True
        if self.is_banned(user_id):
            return False
        combined = self.cfg.allowed_user_ids | set(self.data["allowed"])
        if not combined:
            return True
        return user_id in combined

    def record_download(self, user_id: int, title: str, url: str, quality: str, size_bytes: int) -> None:
        with self._lock:
            rec = self.get_user(user_id)
            rec["downloads_total"] = int(rec.get("downloads_total", 0)) + 1
            rec["downloads_today"] = int(rec.get("downloads_today", 0)) + 1
            history = list(rec.get("history", []))
            history.insert(0, {
                "title": title[:80],
                "url": url,
                "quality": quality,
                "at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M"),
            })
            rec["history"] = history[:20]
            self.data["stats"]["total_downloads"] = int(self.data["stats"].get("total_downloads", 0)) + 1
            self.data["stats"]["total_bytes"] = int(self.data["stats"].get("total_bytes", 0)) + max(0, size_bytes)
            self.save()

    def export_users_csv(self) -> bytes:
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(["user_id", "username", "full_name", "vip", "banned", "downloads_today", "downloads_total", "joined_at"])
        with self._lock:
            for rec in self.data["users"].values():
                uid = int(rec["user_id"])
                writer.writerow([
                    uid,
                    rec.get("username", ""),
                    rec.get("full_name", ""),
                    uid in self.data["vip"],
                    uid in self.data["banned"],
                    rec.get("downloads_today", 0),
                    rec.get("downloads_total", 0),
                    rec.get("joined_at", ""),
                ])
        return buf.getvalue().encode("utf-8")


# ---------------------------------------------------------------------------
# Media, Formatting, & FFmpeg Helpers
# ---------------------------------------------------------------------------

PORNHUB_URL_RE = re.compile(
    r"https?://(?:(?:www|m|rt|cn|de|es|fr|it|jp|nl|pl|pt|cz)\.)?"
    r"pornhub(?:premium)?\.com/(?:view_video\.php\?viewkey=[A-Za-z0-9_-]+|shorties/[A-Za-z0-9_-]+|embed/[A-Za-z0-9_-]+)",
    re.IGNORECASE,
)

PORNHUB_COLLECTION_RE = re.compile(
    r"https?://(?:(?:www|m|rt|cn|de|es|fr|it|jp|nl|pl|pt|cz)\.)?"
    r"pornhub(?:premium)?\.com/(?:playlist/\d+|channels/[A-Za-z0-9_.-]+|pornstar/[A-Za-z0-9_.-]+|model/[A-Za-z0-9_.-]+|users/[A-Za-z0-9_.-]+)",
    re.IGNORECASE,
)


def extract_collection_url(text: str) -> str | None:
    if not text:
        return None
    m = PORNHUB_COLLECTION_RE.search(text.strip())
    return m.group(0) if m else None

SPINNER_FRAMES = ("⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏")
QUICK_CATEGORIES = ("Trending", "Popular", "HD 1080p", "4K", "Amateur", "Verified", "Shorties", "Top Rated")


def extract_pornhub_url(text: str) -> str | None:
    if not text:
        return None
    m = PORNHUB_URL_RE.search(text.strip())
    return m.group(0) if m else None


def extract_all_pornhub_urls(text: str, limit: int = 5) -> list[str]:
    """Extract up to `limit` unique Pornhub URLs from a message."""
    if not text:
        return []
    seen: set[str] = set()
    urls: list[str] = []
    for m in PORNHUB_URL_RE.finditer(text):
        u = m.group(0)
        if u not in seen:
            seen.add(u)
            urls.append(u)
            if len(urls) >= limit:
                break
    return urls


def _parse_int_metric(raw: str) -> int:
    digits = re.sub(r"[^0-9]", "", raw or "")
    return int(digits) if digits else 0


def _parse_duration_sec(raw: str) -> int:
    s = (raw or "").strip()
    if not s:
        return 0
    if ":" in s:
        parts = [int(p) for p in s.split(":") if p.isdigit()]
        total = 0
        for p in parts:
            total = total * 60 + p
        return total
    return _parse_int_metric(s)


def sanitize_filename(name: str, max_length: int = 90) -> str:
    cleaned = re.sub(r'[\\/*?:"<>|\r\n\t]+', "_", name or "video").strip(" ._")
    return (cleaned or "video")[:max_length]


def format_bytes(num_bytes: float) -> str:
    units = ("B", "KB", "MB", "GB", "TB")
    size = float(max(0.0, num_bytes))
    for unit in units:
        if size < 1024.0 or unit == units[-1]:
            return f"{size:.2f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= 1024.0
    return f"{size:.2f} TB"


def format_duration(seconds: int | float | str | None) -> str:
    if seconds is None:
        return "Unknown"
    if isinstance(seconds, str):
        s = seconds.strip()
        if ":" in s:
            return s
        try:
            seconds = int(float(s))
        except ValueError:
            return s or "Unknown"
    total = max(0, int(seconds))
    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    return f"{hours}:{minutes:02d}:{secs:02d}" if hours else f"{minutes:02d}:{secs:02d}"


def format_eta(seconds: float | None) -> str:
    if seconds is None or seconds < 0 or math.isinf(seconds) or math.isnan(seconds):
        return "--:--"
    return format_duration(int(seconds))


def progress_bar(current: float, total: float, width: int = 12) -> str:
    if total <= 0:
        return "▱" * width
    ratio = min(1.0, max(0.0, current / total))
    filled = int(round(ratio * width))
    return "▰" * filled + "▱" * (width - filled)


def safe_callback_bytes(prefix: str, value: str, max_bytes: int = 64) -> bytes:
    """Encode prefix + value into UTF-8 bytes strictly within Telegram's 64-byte limit."""
    p_bytes = prefix.encode("utf-8")
    budget = max(0, max_bytes - len(p_bytes))
    v_bytes = value.encode("utf-8")[:budget]
    # Decode with ignore to avoid splitting a multi-byte UTF-8 sequence, then re-encode
    clean_val = v_bytes.decode("utf-8", errors="ignore")
    return (prefix + clean_val).encode("utf-8")


def normalize_thumbnail_jpeg(raw_bytes: bytes, dest_path: Path) -> Path | None:
    """Resize any image bytes to a <=320x320 JPEG suitable for Telegram video thumbnails."""
    try:
        with Image.open(io.BytesIO(raw_bytes)) as img:
            rgb = img.convert("RGB")
            rgb.thumbnail((320, 320))
            rgb.save(dest_path, format="JPEG", quality=85, optimize=True)
        return dest_path
    except Exception as exc:
        logger.debug("Thumbnail normalization failed: %s", exc)
        return None


async def download_thumbnail(url: str | None, dest_path: Path) -> Path | None:
    if not url:
        return None
    try:
        timeout = aiohttp.ClientTimeout(total=15)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(url) as resp:
                if resp.status != 200:
                    return None
                raw = await resp.read()
                if not raw:
                    return None
                return normalize_thumbnail_jpeg(raw, dest_path)
    except Exception as exc:
        logger.debug("Thumbnail fetch failed: %s", exc)
        return None


@dataclass(slots=True)
class ProbeInfo:
    duration: int = 0
    width: int = 0
    height: int = 0


async def probe_video(file_path: Path) -> ProbeInfo:
    ffprobe = shutil.which("ffprobe")
    if not ffprobe or not file_path.exists():
        return ProbeInfo()
    try:
        proc = await asyncio.create_subprocess_exec(
            ffprobe,
            "-v", "error",
            "-print_format", "json",
            "-show_format", "-show_streams",
            str(file_path),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=25)
        if proc.returncode != 0:
            return ProbeInfo()
        data = json.loads(stdout.decode("utf-8", errors="ignore"))
        dur = int(float(data.get("format", {}).get("duration", 0) or 0))
        w = h = 0
        for st in data.get("streams", []):
            if st.get("codec_type") == "video":
                w = int(st.get("width", 0) or 0)
                h = int(st.get("height", 0) or 0)
                if not dur and st.get("duration"):
                    dur = int(float(st["duration"]))
                break
        return ProbeInfo(duration=dur, width=w, height=h)
    except Exception as exc:
        logger.debug("ffprobe failed: %s", exc)
        return ProbeInfo()


async def extract_audio_mp3(video_path: Path, out_path: Path, ffmpeg_bin: str | None = None) -> Path:
    ffmpeg = ffmpeg_bin or shutil.which("ffmpeg")
    if not ffmpeg:
        raise RuntimeError("ffmpeg is not installed on this server.")
    proc = await asyncio.create_subprocess_exec(
        ffmpeg, "-y", "-i", str(video_path),
        "-vn", "-acodec", "libmp3lame", "-q:a", "2",
        str(out_path),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    _, stderr = await asyncio.wait_for(proc.communicate(), timeout=600)
    if proc.returncode != 0 or not out_path.exists():
        raise RuntimeError(f"Audio extraction failed: {stderr.decode(errors='ignore')[-300:]}")
    return out_path


TIMESTAMP_RE = re.compile(r"^(?:(?:\d{1,2}:)?\d{1,2}:\d{2}(?:\.\d+)?|\d+(?:\.\d+)?)$")


def is_valid_timestamp(ts: str) -> bool:
    return bool(TIMESTAMP_RE.match((ts or "").strip()))


async def trim_video_clip(
    video_path: Path,
    out_path: Path,
    start: str,
    end: str,
    ffmpeg_bin: str | None = None,
) -> Path:
    if not is_valid_timestamp(start) or not is_valid_timestamp(end):
        raise ValueError("Invalid timestamp format. Use HH:MM:SS, MM:SS, or seconds.")
    ffmpeg = ffmpeg_bin or shutil.which("ffmpeg")
    if not ffmpeg:
        raise RuntimeError("ffmpeg is not installed on this server.")
    proc = await asyncio.create_subprocess_exec(
        ffmpeg, "-y", "-ss", start, "-to", end,
        "-i", str(video_path), "-c", "copy", "-movflags", "+faststart",
        str(out_path),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    _, stderr = await asyncio.wait_for(proc.communicate(), timeout=600)
    if proc.returncode != 0 or not out_path.exists():
        raise RuntimeError(f"Clip trimming failed: {stderr.decode(errors='ignore')[-300:]}")
    return out_path


async def generate_preview_clip(
    video_path: Path,
    out_path: Path,
    ffmpeg_bin: str | None = None,
) -> Path:
    ffmpeg = ffmpeg_bin or shutil.which("ffmpeg")
    if not ffmpeg:
        raise RuntimeError("ffmpeg is not installed on this server.")
    probe = await probe_video(video_path)
    start_sec = min(15, max(0, probe.duration // 4)) if probe.duration > 6 else 0
    proc = await asyncio.create_subprocess_exec(
        ffmpeg, "-y", "-ss", str(start_sec), "-t", "5",
        "-i", str(video_path),
        "-vf", "scale=480:-2", "-an",
        "-c:v", "libx264", "-preset", "ultrafast", "-crf", "28",
        "-movflags", "+faststart",
        str(out_path),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    _, stderr = await asyncio.wait_for(proc.communicate(), timeout=120)
    if proc.returncode != 0 or not out_path.exists():
        raise RuntimeError(f"Preview generation failed: {stderr.decode(errors='ignore')[-250:]}")
    return out_path


async def generate_contact_sheet(
    video_path: Path,
    out_path: Path,
    ffmpeg_bin: str | None = None,
) -> Path:
    ffmpeg = ffmpeg_bin or shutil.which("ffmpeg")
    if not ffmpeg:
        raise RuntimeError("ffmpeg is not installed on this server.")
    probe = await probe_video(video_path)
    dur = max(9, probe.duration or 60)
    frames: list[Image.Image] = []
    tmp_dir = out_path.parent / f"grid_{secrets.token_hex(3)}"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    try:
        for i in range(9):
            ts = max(1, int((dur * (i + 1)) / 10))
            frame_p = tmp_dir / f"f_{i}.jpg"
            proc = await asyncio.create_subprocess_exec(
                ffmpeg, "-y", "-ss", str(ts), "-i", str(video_path),
                "-frames:v", "1", "-vf", "scale=320:-2", "-q:v", "4",
                str(frame_p),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            await asyncio.wait_for(proc.communicate(), timeout=25)
            if frame_p.exists():
                with Image.open(frame_p) as im:
                    frames.append(im.convert("RGB"))
        if not frames:
            raise RuntimeError("Could not extract frames for 3x3 contact sheet.")
        while len(frames) < 9:
            frames.append(frames[-1].copy())
        fw, fh = frames[0].size
        sheet = Image.new("RGB", (fw * 3, fh * 3), (18, 18, 18))
        for idx, img in enumerate(frames[:9]):
            if img.size != (fw, fh):
                img = img.resize((fw, fh))
            r, c = divmod(idx, 3)
            sheet.paste(img, (c * fw, r * fh))
        sheet.save(out_path, format="JPEG", quality=85, optimize=True)
        return out_path
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


async def apply_watermark_ffmpeg(
    video_path: Path,
    out_path: Path,
    text: str,
    ffmpeg_bin: str | None = None,
) -> Path:
    ffmpeg = ffmpeg_bin or shutil.which("ffmpeg")
    if not ffmpeg or not text.strip():
        return video_path
    safe_txt = text.strip().replace("\\", "").replace(":", "\\:").replace("'", "")[:40]
    vf = (
        f"drawtext=text='{safe_txt}':fontcolor=white@0.75:fontsize=24:"
        "box=1:boxcolor=black@0.45:boxborderw=6:x=w-tw-16:y=h-th-16"
    )
    proc = await asyncio.create_subprocess_exec(
        ffmpeg, "-y", "-i", str(video_path),
        "-vf", vf, "-c:v", "libx264", "-preset", "veryfast", "-crf", "24",
        "-c:a", "copy", "-movflags", "+faststart",
        str(out_path),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    _, _ = await asyncio.wait_for(proc.communicate(), timeout=600)
    if proc.returncode == 0 and out_path.exists():
        return out_path
    return video_path


async def fetch_and_mux_subtitles(
    raw_video: Any,
    video_path: Path,
    work_dir: Path,
    ffmpeg_bin: str | None = None,
) -> Path:
    """Download .vtt/.srt subtitles if exposed by pornhub_api and soft-mux into MP4."""
    ffmpeg = ffmpeg_bin or shutil.which("ffmpeg")
    if not ffmpeg or raw_video is None:
        return video_path

    sub_url: str | None = None
    for attr in ("subtitles", "captions", "subtitle_url"):
        val = getattr(raw_video, attr, None)
        if isinstance(val, str) and val.startswith("http"):
            sub_url = val
            break
        if isinstance(val, dict) and val:
            first = next(iter(val.values()), None)
            if isinstance(first, str) and first.startswith("http"):
                sub_url = first
                break
        if isinstance(val, (list, tuple)) and val:
            first = val[0]
            if isinstance(first, str) and first.startswith("http"):
                sub_url = first
                break
            if isinstance(first, dict) and isinstance(first.get("url"), str):
                sub_url = first["url"]
                break
    if not sub_url:
        return video_path

    sub_path = work_dir / "subs.vtt"
    try:
        timeout = aiohttp.ClientTimeout(total=10)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(sub_url) as resp:
                if resp.status != 200:
                    return video_path
                data = await resp.read()
                if not data:
                    return video_path
                sub_path.write_bytes(data)
    except Exception:
        return video_path

    out_path = work_dir / f"{video_path.stem}_sub.mp4"
    try:
        proc = await asyncio.create_subprocess_exec(
            ffmpeg, "-y", "-i", str(video_path), "-i", str(sub_path),
            "-c:v", "copy", "-c:a", "copy", "-c:s", "mov_text",
            str(out_path),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        await asyncio.wait_for(proc.communicate(), timeout=120)
        if proc.returncode == 0 and out_path.exists():
            return out_path
    except Exception:
        pass
    return video_path


async def split_large_video(
    video_path: Path,
    max_part_mb: int,
    work_dir: Path,
    ffmpeg_bin: str | None = None,
) -> list[Path]:
    """Split a video larger than Telegram's upload cap into sequential MP4 parts."""
    size_bytes = video_path.stat().st_size
    max_bytes = max(50, max_part_mb - 20) * 1024 * 1024
    if size_bytes <= max_bytes:
        return [video_path]

    ffmpeg = ffmpeg_bin or shutil.which("ffmpeg")
    if not ffmpeg:
        raise RuntimeError(
            f"File is {format_bytes(size_bytes)} (> {max_part_mb} MB) and ffmpeg is missing for splitting."
        )
    probe = await probe_video(video_path)
    num_parts = math.ceil(size_bytes / max_bytes)
    seg_time = max(30, int(probe.duration / num_parts)) if probe.duration > 0 else 600
    pattern = work_dir / f"{video_path.stem}_part%02d.mp4"

    proc = await asyncio.create_subprocess_exec(
        ffmpeg, "-y", "-i", str(video_path),
        "-c", "copy", "-map", "0",
        "-f", "segment", "-segment_time", str(seg_time),
        "-reset_timestamps", "1",
        str(pattern),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    _, stderr = await asyncio.wait_for(proc.communicate(), timeout=900)
    if proc.returncode != 0:
        raise RuntimeError(f"ffmpeg split failed: {stderr.decode(errors='ignore')[-300:]}")
    parts = sorted(work_dir.glob(f"{video_path.stem}_part*.mp4"))
    return parts or [video_path]


# ---------------------------------------------------------------------------
# Fast 512 KB Parallel MTProto Uploader (Telethon + cryptg)
# ---------------------------------------------------------------------------

async def fast_upload_file(
    client: TelegramClient,
    file_path: Path,
    workers: int,
    global_slots: asyncio.Semaphore,
    progress_cb: Callable[[int, int], Any] | None = None,
    stop_event: asyncio.Event | None = None,
) -> InputFile | InputFileBig:
    """Parallel 512 KB chunk MTProto uploader matching hqporner-dl-bot."""
    file_size = file_path.stat().st_size
    if file_size == 0:
        raise RuntimeError("Cannot upload an empty file.")

    part_size = 512 * 1024  # 512 KB max MTProto chunk
    is_big = file_size > 10 * 1024 * 1024
    part_count = (file_size + part_size - 1) // part_size
    file_id = generate_random_long()
    uploaded = 0
    md5_hash = hashlib.md5() if not is_big else None
    part_queue: asyncio.Queue[tuple[int, bytes] | None] = asyncio.Queue(maxsize=workers * 2)

    async def _reader() -> None:
        with file_path.open("rb") as fh:
            for part_idx in range(part_count):
                if stop_event and stop_event.is_set():
                    break
                chunk = fh.read(part_size)
                if md5_hash is not None:
                    md5_hash.update(chunk)
                await part_queue.put((part_idx, chunk))
        for _ in range(workers):
            await part_queue.put(None)

    async def _worker() -> None:
        nonlocal uploaded
        while True:
            item = await part_queue.get()
            if item is None:
                part_queue.task_done()
                return
            part_idx, chunk = item
            try:
                if stop_event and stop_event.is_set():
                    raise asyncio.CancelledError()
                req = (
                    SaveBigFilePartRequest(file_id, part_idx, part_count, chunk)
                    if is_big
                    else SaveFilePartRequest(file_id, part_idx, chunk)
                )
                for attempt in range(4):
                    try:
                        async with global_slots:
                            ok = await client(req)
                        if ok:
                            break
                    except FloodWaitError as fw:
                        await asyncio.sleep(fw.seconds + 1)
                    except Exception:
                        if attempt == 3:
                            raise
                        await asyncio.sleep(1.5 * (attempt + 1))
                uploaded += len(chunk)
                if progress_cb:
                    res = progress_cb(min(uploaded, file_size), file_size)
                    if inspect.isawaitable(res):
                        await res
            finally:
                part_queue.task_done()

    reader_task = asyncio.create_task(_reader())
    worker_tasks = [asyncio.create_task(_worker()) for _ in range(workers)]
    try:
        await asyncio.gather(reader_task, *worker_tasks)
    except BaseException:
        reader_task.cancel()
        for wt in worker_tasks:
            wt.cancel()
        raise

    if stop_event and stop_event.is_set():
        raise asyncio.CancelledError()

    if is_big:
        return InputFileBig(id=file_id, parts=part_count, name=file_path.name)
    return InputFile(
        id=file_id,
        parts=part_count,
        name=file_path.name,
        md5_checksum=md5_hash.hexdigest() if md5_hash else "",
    )


# ---------------------------------------------------------------------------
# Pornhub API v6 Service + Metadata TTL Cache
# ---------------------------------------------------------------------------

@dataclass(slots=True)
class VideoMeta:
    url: str
    title: str
    duration: str = "Unknown"
    views: str = "Unknown"
    author: str = "Unknown"
    thumbnail_url: str | None = None
    qualities: list[str] = field(default_factory=list)
    raw_video: Any = None


@dataclass(slots=True)
class SearchHit:
    url: str
    title: str
    duration: str = ""
    views: str = ""
    thumbnail_url: str | None = None


def _safe_attr(obj: Any, *names: str, default: Any = None) -> Any:
    for name in names:
        try:
            val = getattr(obj, name, None)
            if val is not None:
                return val
        except Exception:
            continue
    return default


async def _resolve_attr(obj: Any, *names: str, default: Any = None) -> Any:
    """Read an attribute, calling/awaiting it if it is a sync/async method or coroutine."""
    for name in names:
        try:
            val = getattr(obj, name, None)
            if callable(val):
                val = val()
            if inspect.isawaitable(val):
                val = await val
            if val is not None:
                return val
        except Exception:
            continue
    return default


def _normalize_qualities(raw: Any) -> list[str]:
    if not raw:
        return []
    nums: set[int] = set()
    extras: list[str] = []
    for item in raw:
        text = str(item).strip().lower().rstrip("p")
        if text.isdigit():
            nums.add(int(text))
        elif text:
            extras.append(str(item).strip())
    return [f"{q}p" for q in sorted(nums, reverse=True)] + extras


class MetadataCache:
    """Bounded LRU + TTL cache for Pornhub VideoMeta objects."""

    def __init__(self, ttl_sec: int = 900, max_items: int = 256) -> None:
        self.ttl_sec = ttl_sec
        self.max_items = max_items
        self._store: OrderedDict[str, tuple[float, VideoMeta]] = OrderedDict()

    def get(self, url: str) -> VideoMeta | None:
        entry = self._store.get(url)
        if not entry:
            return None
        ts, meta = entry
        if time.monotonic() - ts > self.ttl_sec:
            self._store.pop(url, None)
            return None
        self._store.move_to_end(url)
        return meta

    def set(self, url: str, meta: VideoMeta) -> None:
        self._store[url] = (time.monotonic(), meta)
        self._store.move_to_end(url)
        while len(self._store) > self.max_items:
            self._store.popitem(last=False)


class PornhubService:
    """Async wrapper over EchterAlsFake/unofficial-api-for-pornhub (pornhub_api v6)."""

    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.cache = MetadataCache(ttl_sec=cfg.meta_cache_ttl_sec)
        self._api_sem: asyncio.Semaphore | None = None
        self._client = self._build_client()

    def _get_api_sem(self) -> asyncio.Semaphore:
        if self._api_sem is None:
            self._api_sem = asyncio.Semaphore(self.cfg.api_concurrency)
        return self._api_sem

    def set_proxy(self, proxy_url: str | None) -> None:
        """Hot-reload pornhub_api.Client with a new proxy URL (or None to disable)."""
        old_client = getattr(self, "_client", None)
        self.cfg.proxy_url = proxy_url.strip() if proxy_url and proxy_url.strip() else None
        self._client = self._build_client()
        self.cache = MetadataCache(ttl_sec=self.cfg.meta_cache_ttl_sec)
        if old_client is not None:
            close_fn = getattr(old_client, "close", None) or getattr(old_client, "aclose", None)
            if callable(close_fn):
                try:
                    res = close_fn()
                    if inspect.isawaitable(res):
                        asyncio.get_running_loop().create_task(res)
                except Exception:
                    pass

    def _build_client(self) -> PHClient:
        rc_kwargs: dict[str, Any] = {}
        if self.cfg.proxy_url:
            rc_kwargs["proxy"] = self.cfg.proxy_url
        if self.cfg.request_delay_sec is not None:
            rc_kwargs["delay"] = self.cfg.request_delay_sec
            rc_kwargs["request_delay"] = self.cfg.request_delay_sec
        if self.cfg.max_bandwidth_mbps is not None:
            rc_kwargs["max_bandwidth_mb"] = self.cfg.max_bandwidth_mbps
        if self.cfg.ffmpeg_path:
            rc_kwargs["ffmpeg_path"] = self.cfg.ffmpeg_path

        if rc_kwargs:
            try:
                try:
                    from base_api import RuntimeConfig  # type: ignore
                except ImportError:
                    from base_api.modules.config import RuntimeConfig  # type: ignore

                sig = inspect.signature(RuntimeConfig)
                filtered = {k: v for k, v in rc_kwargs.items() if k in sig.parameters}
                rc = RuntimeConfig(**filtered)
                csig = inspect.signature(PHClient)
                if "config" in csig.parameters:
                    return PHClient(config=rc)
                if "runtime_config" in csig.parameters:
                    return PHClient(runtime_config=rc)
            except Exception as exc:
                logger.warning("RuntimeConfig setup skipped (%s); using default Client.", exc)
        return PHClient()

    async def _hydrate_video(self, video: Any) -> None:
        load_fields = getattr(video, "load_fields", None)
        if callable(load_fields):
            for field_name in (
                "title", "duration", "views", "author", "image",
                "thumbnail", "available_qualities", "video_qualities",
            ):
                try:
                    res = load_fields(field_name)
                    if inspect.isawaitable(res):
                        await res
                except Exception:
                    continue

    async def get_metadata(self, url: str, use_cache: bool = True) -> VideoMeta:
        if use_cache:
            cached = self.cache.get(url)
            if cached is not None:
                return cached

        async with self._get_api_sem():
            video = await self._client.get_video(url)
            await self._hydrate_video(video)

        title = str(await _resolve_attr(video, "title", default="Untitled Video"))
        duration = str(await _resolve_attr(video, "duration", "length", default="Unknown"))
        views_raw = await _resolve_attr(video, "views", default="Unknown")
        views = f"{views_raw:,}" if isinstance(views_raw, int) else str(views_raw)

        author_obj = await _resolve_attr(video, "author", "channel", "uploader")
        if author_obj is not None and hasattr(author_obj, "name"):
            author = str(await _resolve_attr(author_obj, "name", default="Unknown"))
        elif author_obj is not None:
            author = str(author_obj)
        else:
            stars = await _resolve_attr(video, "pornstars", default=[])
            if stars:
                star_names = []
                for p in list(stars)[:3]:
                    star_names.append(str(await _resolve_attr(p, "name", default=str(p))))
                author = ", ".join(star_names)
            else:
                author = "Unknown"

        thumb = await _resolve_attr(video, "image", "thumbnail", "thumbnail_url", "thumb")
        raw_q = await _resolve_attr(video, "available_qualities", "video_qualities", "qualities", default=[])
        meta = VideoMeta(
            url=str(_safe_attr(video, "url", default=url)),
            title=title,
            duration=duration,
            views=views,
            author=author,
            thumbnail_url=str(thumb) if thumb else None,
            qualities=_normalize_qualities(raw_q),
            raw_video=video,
        )
        self.cache.set(url, meta)
        self.cache.set(meta.url, meta)
        return meta

    async def fetch_collection(self, url: str, limit: int | None = None) -> tuple[str, list[SearchHit]]:
        """Fetch videos from a Pornhub playlist, channel, pornstar, or model URL."""
        max_items = limit or self.cfg.max_fetch_results
        lower = url.lower()
        loader = None
        label = "Collection"
        if "/playlist/" in lower:
            loader = getattr(self._client, "get_playlist", None)
            label = "Playlist"
        elif "/channels/" in lower:
            loader = getattr(self._client, "get_channel", None)
            label = "Channel"
        elif any(seg in lower for seg in ("/pornstar/", "/model/", "/users/")):
            loader = (
                getattr(self._client, "get_pornstar", None)
                or getattr(self._client, "get_user", None)
                or getattr(self._client, "get_model", None)
            )
            label = "Creator"

        if not callable(loader):
            # Fallback to keyword search using the slug from URL
            slug = url.rstrip("/").split("/")[-1].replace("-", " ")
            return f"{label}: {slug}", await self.search(slug, limit=max_items)

        async with self._get_api_sem():
            obj = loader(url)
            if inspect.isawaitable(obj):
                obj = await obj

        title = str(_safe_attr(obj, "name", "title", default=label))
        raw_videos = _safe_attr(obj, "videos", "uploads", default=obj)
        if callable(raw_videos):
            raw_videos = raw_videos()
        if inspect.isawaitable(raw_videos):
            raw_videos = await raw_videos

        hits: list[SearchHit] = []

        def _to_hit(item: Any) -> SearchHit | None:
            if hasattr(item, "succeeded") and hasattr(item, "unwrap"):
                if not item.succeeded:
                    return None
                item = item.unwrap()
            u = _safe_attr(item, "url")
            if not u:
                return None
            t = str(_safe_attr(item, "title", default="Untitled Video"))
            d = str(_safe_attr(item, "duration", "length", default=""))
            v_raw = _safe_attr(item, "views", default="")
            v = f"{v_raw:,}" if isinstance(v_raw, int) else str(v_raw)
            return SearchHit(url=str(u), title=t, duration=d, views=v)

        if hasattr(raw_videos, "__aiter__"):
            async for entry in raw_videos:
                h = _to_hit(entry)
                if h:
                    hits.append(h)
                if len(hits) >= max_items:
                    break
        elif raw_videos is not None:
            try:
                for entry in raw_videos:
                    h = _to_hit(entry)
                    if h:
                        hits.append(h)
                    if len(hits) >= max_items:
                        break
            except TypeError:
                pass
        return f"{label}: {title}", hits

    async def get_random_video_url(self) -> str:
        """Pick a random/trending Pornhub video URL."""
        import random

        rand_fn = getattr(self._client, "get_random_video", None)
        if callable(rand_fn):
            try:
                async with self._get_api_sem():
                    v = rand_fn()
                    if inspect.isawaitable(v):
                        v = await v
                u = _safe_attr(v, "url")
                if u:
                    return str(u)
            except Exception:
                pass
        hits = await self.search(random.choice(["trending", "popular", "hd", "top rated"]), limit=15)
        if not hits:
            raise NotFound("Could not fetch a random video right now.")
        return random.choice(hits).url

    async def search(self, query: str, limit: int | None = None) -> list[SearchHit]:
        max_items = limit or self.cfg.max_fetch_results
        search_fn = getattr(self._client, "search", None) or getattr(self._client, "search_videos", None)
        if not callable(search_fn):
            raise RuntimeError("Installed pornhub_api does not expose a search method.")

        async with self._get_api_sem():
            raw = search_fn(query)
            if inspect.isawaitable(raw):
                raw = await raw

        hits: list[SearchHit] = []

        def _extract(item: Any) -> SearchHit | None:
            if hasattr(item, "succeeded") and hasattr(item, "unwrap"):
                if not item.succeeded:
                    return None
                item = item.unwrap()
            u = _safe_attr(item, "url")
            if not u:
                return None
            t = str(_safe_attr(item, "title", default="Untitled Video"))
            d = str(_safe_attr(item, "duration", "length", default=""))
            v_raw = _safe_attr(item, "views", default="")
            v = f"{v_raw:,}" if isinstance(v_raw, int) else str(v_raw)
            th = _safe_attr(item, "image", "thumbnail", "thumbnail_url", "thumb")
            return SearchHit(url=str(u), title=t, duration=d, views=v, thumbnail_url=str(th) if th else None)

        if hasattr(raw, "__aiter__"):
            async for entry in raw:
                hit = _extract(entry)
                if hit:
                    hits.append(hit)
                if len(hits) >= max_items:
                    break
        else:
            for entry in raw:
                hit = _extract(entry)
                if hit:
                    hits.append(hit)
                if len(hits) >= max_items:
                    break

        return hits

    async def download(
        self,
        video: Any,
        output_dir: Path,
        quality: str = "best",
        remux: bool = True,
        stop_event: asyncio.Event | None = None,
        callback: Callable[[int, int | None], None] | None = None,
        thumbnail_bytes: bytes | None = None,
    ) -> Path:
        output_dir.mkdir(parents=True, exist_ok=True)
        before = {p.resolve() for p in output_dir.iterdir() if p.is_file()}

        cfg_sig = inspect.signature(DownloadConfigHLS)
        cfg_kwargs: dict[str, Any] = {"quality": quality, "path": str(output_dir)}
        optional = {
            "remux": remux,
            "callback": callback,
            "stop_event": stop_event,
            "return_report": True,
            "cleanup_on_stop": True,
            "metadata": video,
            "thumbnail": thumbnail_bytes,
        }
        for k, v in optional.items():
            if v is not None and k in cfg_sig.parameters:
                cfg_kwargs[k] = v

        dl_cfg = DownloadConfigHLS(**cfg_kwargs)
        dl_sig = inspect.signature(video.download)
        coro = video.download(configuration=dl_cfg) if "configuration" in dl_sig.parameters else video.download(dl_cfg)
        result = await asyncio.wait_for(coro, timeout=self.cfg.download_timeout_sec)

        if stop_event and stop_event.is_set():
            raise DownloadCancelled("Download cancelled by user.")

        out_path = self._locate_output(result, output_dir, before)
        if not out_path or not out_path.exists():
            raise DownloadFailed("Download finished, but no output media file was found.")
        return out_path

    @staticmethod
    def _locate_output(result: Any, output_dir: Path, before: set[Path]) -> Path | None:
        if isinstance(result, (str, Path)) and Path(result).exists():
            return Path(result)
        if isinstance(result, dict):
            for k in ("path", "output_path", "file_path", "filepath"):
                if result.get(k) and Path(result[k]).exists():
                    return Path(result[k])
        for attr in ("path", "output_path", "file_path", "filepath"):
            val = getattr(result, attr, None)
            if val and Path(val).exists():
                return Path(val)
        candidates = [
            p for p in output_dir.iterdir()
            if p.is_file() and p.resolve() not in before
            and p.suffix.lower() in {".mp4", ".ts", ".mkv", ".webm", ".mov"}
        ]
        return max(candidates, key=lambda p: p.stat().st_size) if candidates else None


def friendly_error(exc: Exception) -> str:
    if isinstance(exc, (DownloadCancelled, asyncio.CancelledError)):
        return "Download cancelled."
    if isinstance(exc, asyncio.TimeoutError):
        return "Operation timed out. Try a lower quality or retry later."
    if isinstance(exc, NotFound):
        return "Video not found. Verify the link is public and valid."
    if isinstance(exc, VideoUnavailable):
        return "This video is unavailable, private, or removed."
    if isinstance(exc, RegionBlocked):
        return "This video is region-blocked for the server. Configure PROXY_URL in .env."
    if isinstance(exc, MediaLoadError):
        msg = str(exc)
        if "403" in msg:
            return (
                "HTTP 403 Access Denied while loading video stream. "
                "Rotate to a clean proxy (/proxy) or connect Proton/WireGuard VPN (/vpn)."
            )
        return f"Failed to load video stream: {msg}"
    if isinstance(exc, AccessDeniedError):
        return (
            "HTTP 403 Access Denied from Pornhub. Cloud/datacenter IPs (Kaggle, Colab, or some VPS ranges) "
            "are often blocked — connect userspace wireproxy (/vpn) or set/rotate a proxy (/proxy)."
        )
    if isinstance(exc, BotDetection):
        return "Blocked by anti-bot protection. Retry later or configure PROXY_URL."
    if isinstance(exc, ProxyError):
        return "Proxy connection failed. Check PROXY_URL in .env."
    if isinstance(exc, NetworkError):
        return f"Network error: {exc}"
    if isinstance(exc, DownloadFailed):
        return f"Download failed: {exc}"
    return str(exc)


# ---------------------------------------------------------------------------
# Runtime Job & Callback State
# ---------------------------------------------------------------------------

@dataclass(slots=True)
class DownloadJob:
    job_id: str
    user_id: int
    chat_id: int
    url: str
    title: str
    quality: str
    mode: str = "video"  # video | audio | clip
    stop_event: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task | None = None
    created_at: float = field(default_factory=time.monotonic)


class RuntimeState:
    def __init__(self) -> None:
        self.tokens: dict[str, tuple[str, float]] = {}
        self.search_sessions: dict[str, tuple[str, list[SearchHit], float]] = {}
        self.jobs: dict[str, DownloadJob] = {}
        self.user_jobs: dict[int, set[str]] = {}
        self.cmd_cooldowns: dict[int, float] = {}
        self.dl_cooldowns: dict[int, float] = {}
        self.awaiting_input: dict[int, str] = {}

    def put_url(self, url: str) -> str:
        if len(self.tokens) > 800:
            cutoff = time.monotonic() - 3600
            for k in [k for k, (_, ts) in self.tokens.items() if ts < cutoff]:
                self.tokens.pop(k, None)
        tok = secrets.token_urlsafe(6)
        self.tokens[tok] = (url, time.monotonic())
        return tok

    def get_url(self, tok: str) -> str | None:
        entry = self.tokens.get(tok)
        return entry[0] if entry else None

    def put_search(self, query: str, hits: list[SearchHit]) -> str:
        if len(self.search_sessions) > 200:
            cutoff = time.monotonic() - 1800
            for k in [k for k, (_, _, ts) in self.search_sessions.items() if ts < cutoff]:
                self.search_sessions.pop(k, None)
        sid = secrets.token_hex(4)
        self.search_sessions[sid] = (query, hits, time.monotonic())
        return sid

    def get_search(self, sid: str) -> tuple[str, list[SearchHit]] | None:
        entry = self.search_sessions.get(sid)
        return (entry[0], entry[1]) if entry else None

    def add_job(self, job: DownloadJob) -> None:
        self.jobs[job.job_id] = job
        self.user_jobs.setdefault(job.user_id, set()).add(job.job_id)

    def remove_job(self, job_id: str) -> None:
        job = self.jobs.pop(job_id, None)
        if job:
            s = self.user_jobs.get(job.user_id)
            if s:
                s.discard(job_id)
                if not s:
                    self.user_jobs.pop(job.user_id, None)

    def cancel_job(self, job_id: str) -> bool:
        job = self.jobs.get(job_id)
        if not job:
            return False
        job.stop_event.set()
        if job.task and not job.task.done():
            job.task.cancel()
        return True

    def cancel_user_jobs(self, user_id: int) -> int:
        ids = list(self.user_jobs.get(user_id, set()))
        for jid in ids:
            self.cancel_job(jid)
        return len(ids)

    def cancel_all(self) -> int:
        ids = list(self.jobs.keys())
        for jid in ids:
            self.cancel_job(jid)
        return len(ids)


# ---------------------------------------------------------------------------
# Admin Proxy Manager (Single Proxy & ProxyScrape / Text Proxy List Loader)
# ---------------------------------------------------------------------------

PROXY_LINE_RE = re.compile(
    r"^(?:https?|socks4|socks5)://(?:[^:@\s]+:[^@\s]+@)?[A-Za-z0-9.-]+:\d{2,5}$",
    re.IGNORECASE,
)


def parse_telethon_proxy(proxy_url: str | None) -> dict[str, Any] | None:
    """Convert http(s)/socks4/socks5 URL into a Telethon proxy dict (requires python-socks)."""
    if not proxy_url or not proxy_url.strip():
        return None
    parsed = urlparse(proxy_url.strip())
    scheme = (parsed.scheme or "").lower()
    if scheme == "https":
        scheme = "http"
    if scheme not in {"http", "socks4", "socks5"} or not parsed.hostname or not parsed.port:
        return None
    proxy_type: Any = scheme
    try:
        import python_socks  # type: ignore

        mapping = {
            "http": python_socks.ProxyType.HTTP,
            "socks4": python_socks.ProxyType.SOCKS4,
            "socks5": python_socks.ProxyType.SOCKS5,
        }
        proxy_type = mapping[scheme]
    except ImportError:
        pass
    cfg: dict[str, Any] = {
        "proxy_type": proxy_type,
        "addr": parsed.hostname,
        "port": int(parsed.port),
        "rdns": True,
    }
    if parsed.username:
        cfg["username"] = parsed.username
    if parsed.password:
        cfg["password"] = parsed.password
    return cfg


async def can_reach_telegram(timeout_sec: float = 3.5) -> bool:
    """Quick TCP check to see if Telegram DC2 (149.154.167.51:443) is reachable directly."""
    try:
        _, writer = await asyncio.wait_for(
            asyncio.open_connection("149.154.167.51", 443),
            timeout=timeout_sec,
        )
        writer.close()
        await writer.wait_closed()
        return True
    except Exception:
        return False


def mask_proxy_url(proxy_url: str | None) -> str:
    """Hide embedded credentials when displaying a proxy URL in Telegram."""
    if not proxy_url:
        return "None (Direct)"
    return re.sub(r"://([^:@/]+):([^@/]+)@", r"://\1:***@", proxy_url)


def parse_proxy_list_text(raw_text: str) -> list[str]:
    """Parse newline-separated protocol://ip:port lines (e.g. ProxyScrape v4 format)."""
    out: list[str] = []
    seen: set[str] = set()
    for line in (raw_text or "").splitlines():
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        if "://" not in s and re.match(r"^[A-Za-z0-9.-]+:\d{2,5}$", s):
            s = f"http://{s}"
        if PROXY_LINE_RE.match(s) and s not in seen:
            seen.add(s)
            out.append(s)
    return out


class ProxyPoolManager:
    """Fetches, tests, and rotates HTTP/SOCKS proxies from a text API (e.g. ProxyScrape)."""

    def __init__(self) -> None:
        self.working: list[str] = []
        self._idx: int = -1

    async def fetch_and_test(self, list_url: str, max_probe: int = 15, timeout_sec: float = 4.0, test_url: str = "https://api.ipify.org?format=json") -> list[str]:
        timeout = aiohttp.ClientTimeout(total=12)
        connector = aiohttp.TCPConnector(limit=4, force_close=True)
        async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
            async with session.get(list_url) as resp:
                if resp.status != 200:
                    raise RuntimeError(f"Proxy list endpoint returned HTTP {resp.status}.")
                raw_bytes = await resp.content.read(512 * 1024)
                raw_text = raw_bytes.decode("utf-8", errors="ignore")

            candidates = parse_proxy_list_text(raw_text)
            if not candidates:
                raise RuntimeError("No valid protocol://ip:port proxies found in the response.")

            http_candidates = [p for p in candidates if p.lower().startswith(("http://", "https://"))][:max_probe]
            socks_candidates = [p for p in candidates if p.lower().startswith(("socks4://", "socks5://"))][:5]

            sem = asyncio.Semaphore(3)
            verified: list[tuple[float, str]] = []
            probe_timeout = aiohttp.ClientTimeout(total=timeout_sec)

            async def _probe(proxy_url: str) -> None:
                async with sem:
                    t0 = time.monotonic()
                    try:
                        async with session.get(
                            test_url,
                            proxy=proxy_url,
                            timeout=probe_timeout,
                        ) as r:
                            if r.status in {200, 301, 302}:
                                verified.append((time.monotonic() - t0, proxy_url))
                    except Exception:
                        pass

            await asyncio.gather(*(_probe(p) for p in http_candidates), return_exceptions=True)

        verified.sort(key=lambda pair: pair[0])
        self.working = [p for _, p in verified] + socks_candidates
        self._idx = 0 if self.working else -1
        return self.working

    def current(self) -> str | None:
        if 0 <= self._idx < len(self.working):
            return self.working[self._idx]
        return None

    def next_proxy(self) -> str | None:
        if not self.working:
            return None
        self._idx = (self._idx + 1) % len(self.working)
        return self.working[self._idx]

    async def fetch_and_test_pornhub(self, list_url: str) -> list[str]:
        """Fetch proxy list and verify which proxies are NOT 403-blocked by Pornhub."""
        return await self.fetch_and_test(
            list_url,
            max_probe=20,
            timeout_sec=5.0,
            test_url="https://www.pornhub.com/",
        )


# ---------------------------------------------------------------------------
# Proton VPN Manager (OpenVPN .ovpn & WireGuard .conf — Admin Only)
# ---------------------------------------------------------------------------

_DANGEROUS_OVPN_DIRECTIVES = {
    "script-security", "up", "down", "route-up", "route-pre-down",
    "ipchange", "client-connect", "client-disconnect", "learn-address",
    "auth-user-pass-verify", "tls-verify", "plugin",
}
_DANGEROUS_WG_KEYS = {"preup", "postup", "predown", "postdown"}


def sanitize_vpn_config(raw_text: str, kind: str) -> str:
    """Validate and strip shell-execution directives from uploaded .ovpn / .conf files."""
    if not raw_text or not raw_text.strip():
        raise ValueError("Uploaded VPN config file is empty.")
    if len(raw_text.encode("utf-8", errors="ignore")) > 256 * 1024:
        raise ValueError("VPN config file is too large (max 256 KB).")

    clean_lines: list[str] = []
    for raw_line in raw_text.splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#") or stripped.startswith(";"):
            clean_lines.append(raw_line)
            continue
        if kind == "openvpn":
            directive = stripped.split()[0].lower()
            if directive in _DANGEROUS_OVPN_DIRECTIVES:
                continue
            if directive == "auth-user-pass":
                # Managed via our 0600 auth file at runtime
                continue
            clean_lines.append(raw_line)
        elif kind == "wireguard":
            key = stripped.split("=", 1)[0].strip().lower()
            if key in _DANGEROUS_WG_KEYS:
                continue
            clean_lines.append(raw_line)
        else:
            raise ValueError("Unsupported VPN config type.")

    result = "\n".join(clean_lines).strip() + "\n"
    if kind == "wireguard" and ("[interface]" not in result.lower() or "[peer]" not in result.lower()):
        raise ValueError("Invalid WireGuard .conf file (missing [Interface] or [Peer] section).")
    if kind == "openvpn" and "remote " not in result.lower():
        raise ValueError("Invalid OpenVPN .ovpn file (missing 'remote' directive).")
    return result


class ProtonVPNManager:
    """Admin-controlled Proton VPN runner supporting OpenVPN (.ovpn) and WireGuard (.conf)."""

    def __init__(self, vpn_dir: Path) -> None:
        self.vpn_dir = vpn_dir
        self.vpn_dir.mkdir(parents=True, exist_ok=True)
        self._meta_file = self.vpn_dir / "vpn_meta.json"
        self._auth_file = self.vpn_dir / "proton_auth.txt"
        self._ovpn_proc: asyncio.subprocess.Process | None = None
        self._wireproxy_proc: asyncio.subprocess.Process | None = None
        self._wg_active_conf: Path | None = None
        self._local_proxy_url: str | None = None
        self._connected: bool = False
        self._last_error: str = ""
        self._meta: dict[str, Any] = self._load_meta()

    def _load_meta(self) -> dict[str, Any]:
        if self._meta_file.exists():
            try:
                return json.loads(self._meta_file.read_text(encoding="utf-8"))
            except Exception:
                pass
        return {"kind": "", "filename": "", "config_path": ""}

    def _save_meta(self) -> None:
        self._meta_file.write_text(json.dumps(self._meta, indent=2), encoding="utf-8")

    @property
    def kind(self) -> str:
        return str(self._meta.get("kind", ""))

    @property
    def filename(self) -> str:
        return str(self._meta.get("filename", ""))

    @property
    def config_path(self) -> Path | None:
        raw = self._meta.get("config_path", "")
        p = Path(raw) if raw else None
        return p if p and p.exists() else None

    @property
    def has_auth(self) -> bool:
        return self._auth_file.exists() and self._auth_file.stat().st_size > 0

    @property
    def is_connected(self) -> bool:
        if self.kind == "openvpn":
            return self._ovpn_proc is not None and self._ovpn_proc.returncode is None
        if self.kind == "wireguard":
            if self._wireproxy_proc is not None:
                return self._wireproxy_proc.returncode is None
            return self._connected and self._wg_active_conf is not None
        return False

    @property
    def local_proxy_url(self) -> str | None:
        return self._local_proxy_url if self.is_connected else None

    def save_config(self, filename: str, raw_bytes: bytes) -> tuple[str, Path]:
        lower = filename.lower()
        if lower.endswith(".ovpn"):
            kind = "openvpn"
            target_name = "proton.ovpn"
        elif lower.endswith(".conf"):
            kind = "wireguard"
            target_name = "wg0.conf"
        else:
            raise ValueError("Unsupported file. Upload a Proton VPN .ovpn (OpenVPN) or .conf (WireGuard) file.")

        text = raw_bytes.decode("utf-8", errors="strict")
        sanitized = sanitize_vpn_config(text, kind)
        dest = self.vpn_dir / target_name
        dest.write_text(sanitized, encoding="utf-8")
        try:
            os.chmod(dest, 0o600)
        except Exception:
            pass

        self._meta = {"kind": kind, "filename": filename, "config_path": str(dest)}
        self._save_meta()
        self._last_error = ""
        return kind, dest

    def save_auth(self, username: str, password: str) -> None:
        if not username.strip() or not password.strip():
            raise ValueError("Both username and password are required.")
        self._auth_file.write_text(f"{username.strip()}\n{password.strip()}\n", encoding="utf-8")
        try:
            os.chmod(self._auth_file, 0o600)
        except Exception:
            pass

    async def clear_config(self) -> None:
        await self.disconnect()
        for p in (self.vpn_dir / "proton.ovpn", self.vpn_dir / "wg0.conf", self._auth_file):
            if p.exists():
                p.unlink(missing_ok=True)
        self._meta = {"kind": "", "filename": "", "config_path": ""}
        self._save_meta()
        self._last_error = ""

    async def connect(self) -> tuple[bool, str]:
        cfg = self.config_path
        if not cfg:
            return False, "No Proton VPN config uploaded. Reply to a .ovpn or .conf file with /setvpn."
        if self.is_connected:
            return True, f"Proton VPN ({self.kind}) is already connected."

        if not Path("/dev/net/tun").exists():
            # Userspace WireGuard fallback via wireproxy (no /dev/net/tun or root required!)
            if self.kind == "wireguard":
                wp_bin = shutil.which("wireproxy") or (
                    str(self.vpn_dir / "wireproxy") if (self.vpn_dir / "wireproxy").exists() else None
                )
                if wp_bin:
                    wp_conf = self.vpn_dir / "wireproxy.conf"
                    wp_conf.write_text(
                        f"WGConfig = {cfg}\n\n"
                        "[Socks5]\nBindAddress = 127.0.0.1:25344\n\n"
                        "[http]\nBindAddress = 127.0.0.1:25345\n",
                        encoding="utf-8",
                    )
                    self._wireproxy_proc = await asyncio.create_subprocess_exec(
                        wp_bin, "-c", str(wp_conf),
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.STDOUT,
                    )
                    ready = False
                    for _ in range(20):
                        if self._wireproxy_proc.returncode is not None:
                            break
                        try:
                            _, writer = await asyncio.wait_for(
                                asyncio.open_connection("127.0.0.1", 25345),
                                timeout=0.3,
                            )
                            writer.close()
                            await writer.wait_closed()
                            ready = True
                            break
                        except Exception:
                            await asyncio.sleep(0.25)

                    if self._wireproxy_proc.returncode is not None or not ready:
                        out = b""
                        if self._wireproxy_proc.returncode is not None and self._wireproxy_proc.stdout:
                            out = await self._wireproxy_proc.stdout.read(2048)
                        if self._wireproxy_proc.returncode is None:
                            self._wireproxy_proc.terminate()
                        err = (
                            out.decode("utf-8", errors="ignore").strip()[-280:]
                            or "wireproxy failed to bind local port 25345 (check .conf syntax/keys)"
                        )
                        self._wireproxy_proc = None
                        self._last_error = err
                        return False, f"wireproxy failed: {err}"
                    self._local_proxy_url = "http://127.0.0.1:25345"
                    self._connected = True
                    self._last_error = ""
                    return True, f"Proton WireGuard connected in userspace via wireproxy ({self.filename})."

                msg = (
                    "/dev/net/tun is missing on this container VPS. "
                    "Install 'wireproxy' (userspace WireGuard proxy) to use your .conf without /dev/net/tun, "
                    "or use /admin -> Proxy -> Fetch & Test (PH)."
                )
                self._last_error = msg
                return False, msg

            msg = (
                "/dev/net/tun is unavailable for OpenVPN in this container VPS. "
                "Upload a WireGuard .conf with wireproxy installed, or use /admin -> Proxy."
            )
            self._last_error = msg
            return False, msg

        if self.kind == "openvpn":
            ovpn_bin = shutil.which("openvpn")
            if not ovpn_bin:
                msg = "openvpn binary not found. Install openvpn (apt install openvpn)."
                self._last_error = msg
                return False, msg
            if not self.has_auth:
                msg = "Proton OpenVPN credentials not set. Run /vpnauth <username> <password> first."
                self._last_error = msg
                return False, msg

            cmd = [
                ovpn_bin,
                "--config", str(cfg),
                "--auth-user-pass", str(self._auth_file),
                "--auth-nocache",
                "--connect-retry-max", "2",
            ]
            self._ovpn_proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
            )
            # Wait briefly to detect immediate startup failures
            await asyncio.sleep(3.5)
            if self._ovpn_proc.returncode is not None:
                out = b""
                if self._ovpn_proc.stdout:
                    out = await self._ovpn_proc.stdout.read(2048)
                err = out.decode("utf-8", errors="ignore").strip()[-280:] or f"exit code {self._ovpn_proc.returncode}"
                self._ovpn_proc = None
                self._last_error = err
                return False, f"OpenVPN exited early: {err}"
            self._connected = True
            self._last_error = ""
            return True, f"Proton VPN (OpenVPN) started using {self.filename}."

        if self.kind == "wireguard":
            wg_bin = shutil.which("wg-quick")
            if not wg_bin:
                msg = "wg-quick not found. Install wireguard-tools (apt install wireguard-tools iproute2)."
                self._last_error = msg
                return False, msg
            proc = await asyncio.create_subprocess_exec(
                wg_bin, "up", str(cfg),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            _, stderr = await asyncio.wait_for(proc.communicate(), timeout=25)
            if proc.returncode != 0:
                err = stderr.decode("utf-8", errors="ignore").strip()[-280:] or f"exit code {proc.returncode}"
                self._last_error = err
                return False, f"wg-quick up failed: {err}"
            self._wg_active_conf = cfg
            self._connected = True
            self._last_error = ""
            return True, f"Proton VPN (WireGuard) connected using {self.filename}."

        return False, "Unsupported VPN configuration type."

    async def disconnect(self) -> tuple[bool, str]:
        if self._wireproxy_proc is not None:
            try:
                if self._wireproxy_proc.returncode is None:
                    self._wireproxy_proc.terminate()
                    try:
                        await asyncio.wait_for(self._wireproxy_proc.wait(), timeout=5)
                    except asyncio.TimeoutError:
                        self._wireproxy_proc.kill()
            finally:
                self._wireproxy_proc = None
                self._local_proxy_url = None
                self._connected = False
            return True, "Proton WireGuard (wireproxy) disconnected."

        if self._ovpn_proc is not None:
            try:
                if self._ovpn_proc.returncode is None:
                    self._ovpn_proc.terminate()
                    try:
                        await asyncio.wait_for(self._ovpn_proc.wait(), timeout=6)
                    except asyncio.TimeoutError:
                        self._ovpn_proc.kill()
            finally:
                self._ovpn_proc = None
                self._connected = False
            return True, "Proton VPN (OpenVPN) disconnected."

        if self._wg_active_conf is not None:
            wg_bin = shutil.which("wg-quick")
            if wg_bin:
                proc = await asyncio.create_subprocess_exec(
                    wg_bin, "down", str(self._wg_active_conf),
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                await asyncio.wait_for(proc.communicate(), timeout=20)
            self._wg_active_conf = None
            self._connected = False
            return True, "Proton VPN (WireGuard) disconnected."

        self._connected = False
        return True, "Proton VPN is already disconnected."

    async def check_public_ip(self) -> str:
        try:
            timeout = aiohttp.ClientTimeout(total=10)
            proxy = self.local_proxy_url
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.get("https://api.ipify.org?format=json", proxy=proxy) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        return str(data.get("ip", "Unknown"))
        except Exception as exc:
            return f"Error ({exc})"
        return "Unknown"


# ---------------------------------------------------------------------------
# Optional HTTP Healthcheck Server (for Render / Koyeb / Railway / VPS)
# ---------------------------------------------------------------------------

async def start_health_server(port: int) -> asyncio.AbstractServer | None:
    if port <= 0:
        return None

    async def _handle(_reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            await asyncio.wait_for(_reader.read(1024), timeout=2)
            body = b'{"status":"ok","service":"pornhub-dl-bot"}'
            resp = (
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: application/json\r\n"
                + f"Content-Length: {len(body)}\r\n\r\n".encode()
                + body
            )
            writer.write(resp)
            await writer.drain()
        finally:
            writer.close()

    server = await asyncio.start_server(_handle, "0.0.0.0", port)
    logger.info("Healthcheck HTTP server listening on port %d", port)
    return server


# ---------------------------------------------------------------------------
# Main Bot Application
# ---------------------------------------------------------------------------

class PornhubBotApp:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.storage = StorageBackend(cfg)
        self.ph = PornhubService(cfg)
        self.state = RuntimeState()
        self.vpn = ProtonVPNManager(cfg.vpn_dir)
        self.proxy_pool = ProxyPoolManager()
        saved_proxy = self.storage.data['settings'].get('proxy_url', '').strip()
        if saved_proxy and saved_proxy != (self.cfg.proxy_url or ''):
            self.ph.set_proxy(saved_proxy)
        self.dl_sem: asyncio.Semaphore | None = None
        self.upload_slots: asyncio.Semaphore | None = None
        self.client: TelegramClient | None = None

    def _init_async_resources(self, tg_proxy_url: str | None = None) -> None:
        """Initialize loop-bound asyncio primitives & Telethon client inside the running event loop."""
        if self.dl_sem is None:
            self.dl_sem = asyncio.Semaphore(self.cfg.max_concurrent_downloads)
        if self.upload_slots is None:
            self.upload_slots = asyncio.Semaphore(self.cfg.global_upload_slots)
        if self.client is None:
            proxy_dict = parse_telethon_proxy(tg_proxy_url or self.cfg.tg_proxy)
            if proxy_dict:
                logger.info("Connecting Telethon via proxy: %s", mask_proxy_url(tg_proxy_url or self.cfg.tg_proxy))
            self.client = TelegramClient(
                session=str(self.cfg.bot_data_file.parent / "pornhub_bot_session"),
                api_id=self.cfg.api_id,
                api_hash=self.cfg.api_hash,
                proxy=proxy_dict,
            )

    # --- Access, Cooldown, & Force-Sub Guards ---

    async def _check_access(self, event: Any, is_command: bool = True) -> bool:
        user_id = event.sender_id
        if not user_id:
            return False
        sender = await event.get_sender()
        username = getattr(sender, "username", "") or ""
        first = getattr(sender, "first_name", "") or ""
        last = getattr(sender, "last_name", "") or ""
        full_name = f"{first} {last}".strip()
        self.storage.get_user(user_id, username=username, full_name=full_name)

        if self.storage.is_banned(user_id):
            await self._reply_or_answer(event, "🚫 You are banned from using this bot.")
            return False
        if not self.storage.is_allowed(user_id):
            await self._reply_or_answer(event, "🔒 This bot is restricted to authorized users.")
            return False
        if self.storage.data["settings"].get("maintenance") and not self.storage.is_admin(user_id):
            await self._reply_or_answer(event, "🛠 The bot is currently in maintenance mode. Please try again later.")
            return False

        # Force-sub channel check
        force_ch = self.storage.data["settings"].get("force_sub_channel", "").strip()
        if force_ch and not self.storage.is_admin(user_id):
            for ch in [c.strip() for c in force_ch.split(",") if c.strip()]:
                try:
                    await self.client(tl_functions.channels.GetParticipantRequest(ch, user_id))
                except UserNotParticipantError:
                    join_url = f"https://t.me/{ch.lstrip('@')}"
                    await self._reply_or_answer(
                        event,
                        f"📢 Please join <b>{escape(ch)}</b> to use this bot.",
                        buttons=[[Button.url(f"Join {ch}", join_url)]],
                    )
                    return False
                except Exception:
                    pass

        if is_command and not self.storage.is_vip(user_id) and self.cfg.command_cooldown_sec > 0:
            now = time.monotonic()
            last_ts = self.state.cmd_cooldowns.get(user_id, 0.0)
            wait = self.cfg.command_cooldown_sec - (now - last_ts)
            if wait > 0:
                await self._reply_or_answer(event, f"⏳ Slow down — wait {wait:.0f}s.")
                return False
            self.state.cmd_cooldowns[user_id] = now

        return True

    async def _reply_or_answer(self, event: Any, text: str, buttons: Any = None) -> None:
        if isinstance(event, events.CallbackQuery.Event):
            try:
                await event.answer(re.sub(r"<[^>]+>", "", text)[:190], alert=True)
            except Exception:
                pass
        else:
            await event.reply(text, parse_mode="html", buttons=buttons, link_preview=False)

    async def _safe_edit(self, msg: Any, text: str, buttons: Any = None) -> None:
        if msg is None:
            return
        try:
            await msg.edit(text, parse_mode="html", buttons=buttons, link_preview=False)
        except MessageNotModifiedError:
            pass
        except FloodWaitError as fw:
            await asyncio.sleep(min(fw.seconds, 10))
        except Exception as exc:
            logger.debug("Edit skipped: %s", exc)

    async def _log_event(self, text: str) -> None:
        ch = self.storage.data["settings"].get("log_channel_id")
        if not ch:
            return
        try:
            await self.client.send_message(int(ch), text, parse_mode="html", link_preview=False)
        except Exception as exc:
            logger.debug("Log channel mirror failed: %s", exc)

    # --- UI Builders (Modern HTML <blockquote> cards) ---

    def _video_card_text(self, meta: VideoMeta) -> str:
        return (
            f"🎬 <b>{escape(meta.title)}</b>\n"
            f"<blockquote>"
            f"👤 <b>Creator:</b> {escape(meta.author)}\n"
            f"⏱ <b>Duration:</b> {escape(format_duration(meta.duration))}\n"
            f"👁 <b>Views:</b> {escape(meta.views)}\n"
            f"🔗 <a href=\"{escape(meta.url, quote=True)}\">Open on Pornhub</a>"
            f"</blockquote>\n"
            f"Select a quality below:"
        )

    def _quality_buttons(self, tok: str, qualities: list[str], is_fav: bool = False) -> list[list[Any]]:
        choices = qualities if qualities else ["1080p", "720p", "480p", "240p"]
        rows: list[list[Any]] = []
        row: list[Any] = []
        for q in choices:
            row.append(Button.inline(f"🎬 {q}", data=f"dl:{tok}:{q}".encode()))
            if len(row) == 2:
                rows.append(row)
                row = []
        if row:
            rows.append(row)
        rows.append([
            Button.inline("⭐ Best", data=f"dl:{tok}:best".encode()),
            Button.inline("🪶 Worst", data=f"dl:{tok}:worst".encode()),
        ])
        rows.append([
            Button.inline("🎵 MP3 Audio", data=f"aud:{tok}".encode()),
            Button.inline("💔 Unfavorite" if is_fav else "❤️ Favorite", data=f"fav:{tok}".encode()),
        ])
        rows.append([
            Button.inline("🎞 5s Preview", data=f"prev:{tok}".encode()),
            Button.inline("🖼 3x3 Grid", data=f"grid:{tok}".encode()),
        ])
        rows.append([
            Button.inline("🔗 Related Videos", data=f"rel:{tok}".encode()),
            Button.inline("👤 More by Creator", data=f"cre:{tok}".encode()),
        ])
        rows.append([Button.inline("⭐ Follow Creator", data=f"fol:{tok}".encode())])
        rows.append([
            Button.inline("⬅️ Home", data=b"nav:home"),
            Button.inline("🔎 Discover", data=b"nav:discover"),
            Button.inline("✖ Close", data=b"close"),
        ])
        return rows

    def _home_view(self, user_id: int) -> tuple[str, list[list[Any]]]:
        rec = self.storage.get_user(user_id)
        is_admin = self.storage.is_admin(user_id)
        is_vip = self.storage.is_vip(user_id)
        role_badge = "👑 Admin" if is_admin else ("⭐ VIP" if is_vip else "👤 Standard")
        if is_vip or self.cfg.daily_download_limit == 0:
            quota_line = "♾ Unlimited"
        else:
            used = int(rec.get("downloads_today", 0))
            lim = self.cfg.daily_download_limit
            quota_line = f"<code>{progress_bar(used, lim, width=8)}</code> {used}/{lim}"

        text = (
            "🎬 <b>PH DL Bot — 2 GB MTProto Downloader</b>\n"
            "<blockquote>"
            f"🪪 <b>Status:</b> {role_badge} • 🎯 <b>Quality:</b> <code>{escape(str(rec['default_quality']).upper())}</code>\n"
            f"📅 <b>Daily Quota:</b> {quota_line}\n"
            f"📋 <b>Active Queue:</b> {len(self.state.jobs)}/{self.cfg.max_concurrent_downloads} slots\n\n"
            "Type any <b>actor, actress, category, or keyword</b> to search—or paste any Pornhub URL:"
            "</blockquote>"
        )
        buttons: list[list[Any]] = [
            [Button.inline("🔎 Search & Discover", data=b"nav:discover"), Button.inline("⚙️ Settings", data=b"nav:settings")],
            [Button.inline("❤️ Favorites", data=b"nav:favs"), Button.inline("🕘 History", data=b"nav:hist")],
            [Button.inline("📊 Profile & Stats", data=b"nav:profile"), Button.inline("📋 Queue", data=b"nav:queue")],
            [Button.inline("📖 Help", data=b"nav:help")],
        ]
        if is_admin:
            buttons.append([Button.inline("🛡 Admin Console", data=b"nav:admin")])
        return text, buttons

    def _discover_view(self, user_id: int) -> tuple[str, list[list[Any]]]:
        rec = self.storage.get_user(user_id)
        recent = rec.get("recent_searches", [])[:4]
        recent_block = (
            "\n<b>Recent Searches:</b> " + ", ".join(f"<code>{escape(q)}</code>" for q in recent)
            if recent else ""
        )
        text = (
            "🔎 <b>Search &amp; Discovery Hub</b>\n"
            "<blockquote>"
            "Tap a quick category below, run <code>/search &lt;query&gt;</code>, or use inline mode <code>@BotUsername query</code>."
            f"{recent_block}"
            "</blockquote>"
        )
        buttons: list[list[Any]] = []
        row: list[Any] = []
        for cat in QUICK_CATEGORIES:
            row.append(Button.inline(f"🔥 {cat}", data=safe_callback_bytes("qcat:", cat)))
            if len(row) == 2:
                buttons.append(row)
                row = []
        if row:
            buttons.append(row)
        if recent:
            buttons.append([Button.inline(f"🕘 {q[:18]}", data=safe_callback_bytes("qcat:", q)) for q in recent[:2]])
        buttons.append([Button.inline("⬅️ Back", data=b"nav:home"), Button.inline("✖ Close", data=b"close")])
        return text, buttons

    def _free_disk_str(self) -> str:
        try:
            target = self.cfg.download_dir or Path(tempfile.gettempdir())
            return format_bytes(shutil.disk_usage(target).free)
        except Exception:
            return "Unknown"

    def _admin_view(self) -> tuple[str, list[list[Any]]]:
        st = self.storage.data["settings"]
        stats = self.storage.data["stats"]
        text = (
            "🛡 <b>Admin Console</b>\n"
            "<blockquote>"
            f"👥 <b>Users:</b> {len(self.storage.data['users'])} • "
            f"⭐ <b>VIP:</b> {len(self.storage.data['vip'])} • "
            f"🚫 <b>Banned:</b> {len(self.storage.data['banned'])}\n"
            f"💾 <b>Free Disk:</b> {self._free_disk_str()} • ⚡ <b>Cached:</b> {len(self.storage.data.get('media_cache', {}))}\n"
            f"📋 <b>Active Jobs:</b> {len(self.state.jobs)}/{self.cfg.max_concurrent_downloads} • "
            f"📦 <b>Total:</b> {stats['total_downloads']} ({format_bytes(stats['total_bytes'])})\n"
            f"🛠 <b>Maintenance:</b> {'ON' if st['maintenance'] else 'OFF'} • "
            f"⏸ <b>Paused:</b> {'ON' if st['paused'] else 'OFF'}\n"
            f"📢 <b>Force-Sub:</b> <code>{escape(st['force_sub_channel'] or 'off')}</code> • "
            f"🪵 <b>Log:</b> <code>{st['log_channel_id'] or 'off'}</code>"
            "</blockquote>"
        )
        buttons = [
            [
                Button.inline(f"🛠 Maint: {'ON' if st['maintenance'] else 'OFF'}", data=b"adm:maint"),
                Button.inline(f"⏸ Pause: {'ON' if st['paused'] else 'OFF'}", data=b"adm:pause"),
            ],
            [
                Button.inline("👥 Manage Users", data=b"nav:adm_users"),
                Button.inline("🛑 Cancel All Jobs", data=b"adm:cancelall"),
            ],
            [
                Button.inline("💾 Backup JSON", data=b"adm:backup"),
                Button.inline("📊 Export CSV", data=b"adm:csv"),
            ],
            [
                Button.inline("🗑 Clear File Cache", data=b"adm:clrcache"),
            ],
            [
                Button.inline(f"🌐 Proton VPN ({'🟢 ON' if self.vpn.is_connected else '🔴 OFF'})", data=b"nav:vpn"),
                Button.inline(f"🔀 Proxy ({'🟢 ON' if self.cfg.proxy_url else '🔴 OFF'})", data=b"nav:proxy"),
            ],
            [Button.inline("⬅️ Home", data=b"nav:home"), Button.inline("✖ Close", data=b"close")],
        ]
        return text, buttons

    def _proxy_view(self) -> tuple[str, list[list[Any]]]:
        active = mask_proxy_url(self.cfg.proxy_url)
        auto_rot = bool(self.storage.data["settings"].get("auto_rotate_proxy", True))
        list_url = self.storage.data["settings"].get("proxy_list_url", "").strip() or (self.cfg.proxy_list_url or "")
        text = (
            "🔀 <b>Proxy Manager (Admin)</b>\n"
            "<blockquote>"
            f"📡 <b>Active Proxy:</b> <code>{escape(active)}</code>\n"
            f"📋 <b>Tested Pool:</b> {len(self.proxy_pool.working)} working proxy(s)\n"
            f"🔁 <b>Auto-Rotate on 403:</b> {'ON' if auto_rot else 'OFF'}\n"
            f"🔗 <b>List URL:</b> <code>{escape(list_url[:55] + ('…' if len(list_url) > 55 else '') if list_url else 'Not set')}</code>"
            "</blockquote>"
        )
        buttons = [
            [
                Button.inline("🔄 Fetch & Test (PH)", data=b"px:fetch"),
                Button.inline("⏭ Next Proxy", data=b"px:next"),
            ],
            [
                Button.inline("➕ Set Proxy", data=b"px:prompt_set"),
                Button.inline("🔗 Set List URL", data=b"px:prompt_list"),
            ],
            [
                Button.inline(f"🔁 Auto-Rotate: {'ON' if auto_rot else 'OFF'}", data=b"px:autorotate"),
                Button.inline("❌ Disable", data=b"px:off"),
            ],
            [Button.inline("⬅️ Back", data=b"nav:admin"), Button.inline("🏠 Home", data=b"nav:home"), Button.inline("✖ Close", data=b"close")],
        ]
        return text, buttons

    def _admin_users_view(self, page: int = 0) -> tuple[str, list[list[Any]]]:
        users = list(self.storage.data["users"].values())
        per_page = 5
        total_pages = max(1, math.ceil(len(users) / per_page))
        page = max(0, min(page, total_pages - 1))
        chunk = users[page * per_page : (page + 1) * per_page]

        lines = [f"👥 <b>User Manager ({len(users)} total • Page {page + 1}/{total_pages})</b>\n<blockquote>"]
        buttons: list[list[Any]] = []
        for u in chunk:
            uid = int(u["user_id"])
            uname = f"@{u['username']}" if u.get("username") else (u.get("full_name") or str(uid))
            vip_tag = "⭐" if uid in self.storage.data["vip"] else ""
            ban_tag = "🚫" if uid in self.storage.data["banned"] else ""
            lines.append(f"• <code>{uid}</code> {escape(uname[:22])} {vip_tag}{ban_tag} ({u.get('downloads_total', 0)} DLs)")
            buttons.append([
                Button.inline(f"{'⭐ -VIP' if vip_tag else '⭐ +VIP'} {uid}", data=f"admu:vip:{uid}:{page}".encode()),
                Button.inline(f"{'✅ Unban' if ban_tag else '🚫 Ban'}", data=f"admu:ban:{uid}:{page}".encode()),
                Button.inline("🔄 Quota", data=f"admu:rst:{uid}:{page}".encode()),
            ])
        if not chunk:
            lines.append("No registered users yet.")
        lines.append("</blockquote>")

        nav: list[Any] = []
        if page > 0:
            nav.append(Button.inline("◀ Prev", data=f"admu:page:{page - 1}".encode()))
        if page < total_pages - 1:
            nav.append(Button.inline("Next ▶", data=f"admu:page:{page + 1}".encode()))
        if nav:
            buttons.append(nav)
        buttons.append([Button.inline("⬅️ Back", data=b"nav:admin"), Button.inline("🏠 Home", data=b"nav:home"), Button.inline("✖ Close", data=b"close")])
        return "\n".join(lines), buttons

    def _vpn_view(self, public_ip: str | None = None) -> tuple[str, list[list[Any]]]:
        status_label = "🟢 Connected" if self.vpn.is_connected else "🔴 Disconnected"
        cfg_label = f"<code>{escape(self.vpn.filename)}</code> ({self.vpn.kind})" if self.vpn.config_path else "<i>None uploaded</i>"
        auth_label = "✅ Saved" if self.vpn.has_auth else ("N/A (WireGuard)" if self.vpn.kind == "wireguard" else "❌ Not set")
        wp_avail = bool(shutil.which("wireproxy") or (self.vpn.vpn_dir / "wireproxy").exists())
        tun_ok = "✅ Available" if Path("/dev/net/tun").exists() else ("⚡ Userspace (wireproxy)" if wp_avail else "❌ Missing (install wireproxy or use Proxy)")
        ip_line = f"\n🌍 <b>Public IP:</b> <code>{escape(public_ip)}</code>" if public_ip else ""
        err_line = f"\n⚠️ <b>Last Error:</b> {escape(self.vpn._last_error[:140])}" if self.vpn._last_error else ""
        text = (
            "🌐 <b>Proton VPN Manager (Admin)</b>\n"
            "<blockquote>"
            f"📡 <b>Status:</b> {status_label}\n"
            f"📄 <b>Config:</b> {cfg_label}\n"
            f"🔑 <b>OpenVPN Auth:</b> {auth_label}\n"
            f"🔌 <b>TUN Device:</b> {tun_ok}"
            f"{ip_line}{err_line}\n\n"
            "<b>Setup:</b> Reply to a Proton <code>.ovpn</code> or <code>.conf</code> file with <code>/setvpn</code>. "
            "For OpenVPN, set credentials with <code>/vpnauth user pass</code>."
            "</blockquote>"
        )
        toggle_btn = (
            Button.inline("🔴 Disconnect", data=b"vpn:disconnect")
            if self.vpn.is_connected
            else Button.inline("🟢 Connect", data=b"vpn:connect")
        )
        buttons = [
            [toggle_btn, Button.inline("🌍 Check IP", data=b"vpn:ip")],
            [Button.inline("📤 Upload .conf / .ovpn", data=b"vpn:prompt_upload"), Button.inline("🔑 Set OpenVPN Auth", data=b"vpn:prompt_auth")],
            [Button.inline(f"🔁 Boot Auto-Connect: {'ON' if self.storage.data['settings'].get('vpn_autoconnect', False) else 'OFF'}", data=b"vpn:autoconnect")],
            [Button.inline("🔄 Refresh", data=b"nav:vpn"), Button.inline("🗑 Clear Config", data=b"vpn:clear")],
            [Button.inline("⬅️ Back", data=b"nav:admin"), Button.inline("🏠 Home", data=b"nav:home"), Button.inline("✖ Close", data=b"close")],
        ]
        return text, buttons

    def _settings_text_and_buttons(self, rec: dict[str, Any]) -> tuple[str, list[list[Any]]]:
        text = (
            "⚙️ <b>Download Settings</b>\n"
            "<blockquote>"
            f"🎬 <b>Default Quality:</b> <code>{escape(str(rec['default_quality']).upper())}</code>\n"
            f"⚡ <b>Auto-Download:</b> {'ON' if rec['auto_download'] else 'OFF'}\n"
            f"📦 <b>Upload Mode:</b> {'Document' if rec['send_as_document'] else 'Video'}\n"
            f"🙈 <b>Spoiler Blur:</b> {'ON' if rec['use_spoiler'] else 'OFF'}\n"
            f"🖼 <b>Thumbnails:</b> {'ON' if rec['attach_thumbnail'] else 'OFF'}\n"
            f"🎞 <b>FFmpeg MP4 Remux:</b> {'ON' if rec['remux_mp4'] else 'OFF'}\n"
            f"📝 <b>Caption Style:</b> <code>{escape(str(rec.get('caption_mode', 'full')).upper())}</code>\n"
            f"⏱ <b>Default Duration Filter:</b> <code>{escape(str(rec.get('default_dur_filter', 'all')).upper())}</code>\n"
            f"📄 <b>Search Page Size:</b> {rec['page_size']}"
            "</blockquote>"
        )
        qualities = ["ask", "best", "1080p", "720p", "480p", "worst"]
        q_row1 = [
            Button.inline(f"{'✅ ' if rec['default_quality'] == q else ''}{q.upper()}", data=f"set:q:{q}".encode())
            for q in qualities[:3]
        ]
        q_row2 = [
            Button.inline(f"{'✅ ' if rec['default_quality'] == q else ''}{q.upper()}", data=f"set:q:{q}".encode())
            for q in qualities[3:]
        ]
        buttons = [
            q_row1,
            q_row2,
            [
                Button.inline(f"⚡ Auto-DL: {'ON' if rec['auto_download'] else 'OFF'}", data=b"set:auto"),
                Button.inline(f"📦 {'Document' if rec['send_as_document'] else 'Video'}", data=b"set:doc"),
            ],
            [
                Button.inline(f"🙈 Spoiler: {'ON' if rec['use_spoiler'] else 'OFF'}", data=b"set:spoiler"),
                Button.inline(f"🖼 Thumbs: {'ON' if rec['attach_thumbnail'] else 'OFF'}", data=b"set:thumb"),
            ],
            [
                Button.inline(f"🎞 Remux: {'ON' if rec['remux_mp4'] else 'OFF'}", data=b"set:remux"),
                Button.inline(f"📝 Caption: {str(rec.get('caption_mode', 'full')).upper()}", data=b"set:cap"),
            ],
            [
                Button.inline(f"⏱ Filter: {str(rec.get('default_dur_filter', 'all')).upper()}", data=b"set:dur"),
                Button.inline(f"📄 Page: {rec['page_size']}", data=b"set:page"),
            ],
            [Button.inline("⬅️ Home", data=b"nav:home"), Button.inline("✖ Close", data=b"close")],
        ]
        return text, buttons

    def _search_page_view(
        self,
        sid: str,
        page: int,
        page_size: int,
        sort_by: str = "def",
        dur_filter: str = "all",
        allow_batch: bool = False,
    ) -> tuple[str, list[list[Any]]]:
        sess = self.state.get_search(sid)
        if not sess:
            return "⌛ Search session expired. Please run <code>/search</code> again.", [
                [Button.inline("🔎 Discover", data=b"nav:discover"), Button.inline("✖ Close", data=b"close")]
            ]
        query, raw_hits = sess
        hits = list(raw_hits)

        if dur_filter == "short":
            hits = [h for h in hits if 0 < _parse_duration_sec(h.duration) < 300]
        elif dur_filter == "med":
            hits = [h for h in hits if 300 <= _parse_duration_sec(h.duration) <= 1200]
        elif dur_filter == "long":
            hits = [h for h in hits if _parse_duration_sec(h.duration) > 1200]

        if sort_by == "views":
            hits.sort(key=lambda h: _parse_int_metric(h.views), reverse=True)
        elif sort_by == "dur":
            hits.sort(key=lambda h: _parse_duration_sec(h.duration), reverse=True)
        elif sort_by == "short":
            hits.sort(key=lambda h: _parse_duration_sec(h.duration) or 999999)

        total_pages = max(1, math.ceil(len(hits) / page_size))
        page = max(0, min(page, total_pages - 1))
        start = page * page_size
        chunk = hits[start : start + page_size]

        sort_label = {"def": "Relevance", "views": "Most Viewed", "dur": "Longest", "short": "Shortest"}.get(sort_by, "Relevance")
        dur_label = {"all": "All", "short": "<5m", "med": "5-20m", "long": "20m+"}.get(dur_filter, "All")
        lines = [f"🔎 <b>{escape(query)}</b> • {sort_label} • ⏱ {dur_label} ({len(hits)} found • P{page + 1}/{total_pages})\n<blockquote>"]
        num_row: list[Any] = []
        if not chunk:
            lines.append("No videos match this duration filter. Tap All below.")
        for idx, hit in enumerate(chunk, start=1):
            dur = f" • ⏱ {escape(hit.duration)}" if hit.duration else ""
            views = f" • 👁 {escape(hit.views)}" if hit.views else ""
            lines.append(f"<b>{idx}.</b> {escape(hit.title[:70])}{dur}{views}")
            tok = self.state.put_url(hit.url)
            num_row.append(Button.inline(str(idx), data=f"pick:{tok}".encode()))
        lines.append("</blockquote>\nTap a number or filter below:")

        sort_row = [
            Button.inline(f"{'✅ ' if sort_by == 'def' else ''}🆕 Default", data=f"sf:{sid}:def:{dur_filter}".encode()),
            Button.inline(f"{'✅ ' if sort_by == 'views' else ''}🔥 Views", data=f"sf:{sid}:views:{dur_filter}".encode()),
            Button.inline(f"{'✅ ' if sort_by == 'dur' else ''}⏱ Long", data=f"sf:{sid}:dur:{dur_filter}".encode()),
            Button.inline(f"{'✅ ' if sort_by == 'short' else ''}⚡ Short", data=f"sf:{sid}:short:{dur_filter}".encode()),
        ]
        dur_row = [
            Button.inline(f"{'✅ ' if dur_filter == 'all' else ''}All", data=f"sd:{sid}:all:{sort_by}".encode()),
            Button.inline(f"{'✅ ' if dur_filter == 'short' else ''}<5m", data=f"sd:{sid}:short:{sort_by}".encode()),
            Button.inline(f"{'✅ ' if dur_filter == 'med' else ''}5-20m", data=f"sd:{sid}:med:{sort_by}".encode()),
            Button.inline(f"{'✅ ' if dur_filter == 'long' else ''}20m+", data=f"sd:{sid}:long:{sort_by}".encode()),
        ]
        buttons: list[list[Any]] = []
        if num_row:
            buttons.append(num_row)
        buttons.extend([sort_row, dur_row])
        nav: list[Any] = []
        if page > 0:
            nav.append(Button.inline("◀ Prev", data=f"sp:{sid}:{page - 1}:{sort_by}:{dur_filter}".encode()))
        if page < total_pages - 1:
            nav.append(Button.inline("Next ▶", data=f"sp:{sid}:{page + 1}:{sort_by}:{dur_filter}".encode()))
        if nav:
            buttons.append(nav)
        if allow_batch and hits:
            buttons.append([Button.inline("⬇️ Batch Download Top 5", data=f"colb:{sid}".encode())])
        buttons.append([Button.inline("⬅️ Discover", data=b"nav:discover"), Button.inline("🏠 Home", data=b"nav:home"), Button.inline("✖ Close", data=b"close")])
        return "\n".join(lines), buttons

    # --- Core Download & Upload Pipeline ---

    async def _with_proxy_retry(
        self,
        coro_factory: Callable[[], Any],
        stop_event: asyncio.Event | None = None,
    ) -> Any:
        """Execute a Pornhub API operation and auto-rotate proxy on 403/ProxyError if enabled."""
        try:
            return await coro_factory()
        except Exception as exc:
            if stop_event and stop_event.is_set():
                raise
            is_block = isinstance(exc, (AccessDeniedError, MediaLoadError, BotDetection, ProxyError)) or "403" in str(exc)
            auto_rot = bool(self.storage.data["settings"].get("auto_rotate_proxy", True))
            if not is_block or not auto_rot:
                raise

            # If pool is empty, try fetching from PROXY_LIST_URL once
            list_url = self.storage.data["settings"].get("proxy_list_url", "").strip() or (self.cfg.proxy_list_url or "")
            if not self.proxy_pool.working and list_url:
                try:
                    await self.proxy_pool.fetch_and_test_pornhub(list_url)
                except Exception:
                    pass

            for _ in range(2):
                nxt = self.proxy_pool.next_proxy()
                if not nxt:
                    break
                logger.info("Auto-rotating Pornhub proxy after 403/block -> %s", mask_proxy_url(nxt))
                self.storage.data["settings"]["proxy_url"] = nxt
                self.storage.save()
                self.ph.set_proxy(nxt)
                try:
                    return await coro_factory()
                except Exception as retry_exc:
                    exc = retry_exc
            raise exc

    async def _present_video_card(self, event: Any, url: str) -> None:
        user_id = event.sender_id
        rec = self.storage.get_user(user_id)
        status = (
            await event.respond("🔍 <i>Fetching video metadata…</i>", parse_mode="html")
            if isinstance(event, events.CallbackQuery.Event)
            else await event.reply("🔍 <i>Fetching video metadata…</i>", parse_mode="html")
        )
        try:
            meta = await self._with_proxy_retry(lambda: self.ph.get_metadata(url, use_cache=False))
        except Exception as exc:
            await self._safe_edit(status, f"⚠️ {escape(friendly_error(exc))}")
            return

        if rec.get("auto_download") and rec.get("default_quality", "ask") != "ask":
            await self._enqueue_job(
                status_msg=status,
                user_id=user_id,
                chat_id=event.chat_id,
                url=meta.url,
                quality=rec["default_quality"],
                meta=meta,
            )
            return

        tok = self.state.put_url(meta.url)
        is_fav = any(f.get("url") == meta.url for f in rec.get("favorites", []))
        buttons = self._quality_buttons(tok, meta.qualities, is_fav=is_fav)
        caption = self._video_card_text(meta)

        if meta.thumbnail_url and rec.get("attach_thumbnail", True):
            try:
                await self.client.send_file(
                    event.chat_id,
                    file=meta.thumbnail_url,
                    caption=caption,
                    parse_mode="html",
                    buttons=buttons,
                )
                await status.delete()
                return
            except Exception as exc:
                logger.debug("Remote thumbnail preview skipped: %s", exc)

        await self._safe_edit(status, caption, buttons=buttons)

    async def _enqueue_job(
        self,
        status_msg: Any,
        user_id: int,
        chat_id: int,
        url: str,
        quality: str,
        mode: str = "video",
        meta: VideoMeta | None = None,
        custom_name: str | None = None,
        clip_range: tuple[str, str] | None = None,
    ) -> None:
        if self.storage.data["settings"].get("paused") and not self.storage.is_admin(user_id):
            await self._safe_edit(status_msg, "⏸ Downloads are temporarily paused by an admin.")
            return

        is_vip = self.storage.is_vip(user_id)
        rec = self.storage.get_user(user_id)

        if not is_vip:
            if len(self.state.jobs) >= self.cfg.max_queue_size:
                await self._safe_edit(status_msg, "⚠️ Server download queue is full. Try again shortly.")
                return
            if len(self.state.user_jobs.get(user_id, set())) >= self.cfg.max_user_concurrent_downloads:
                await self._safe_edit(
                    status_msg,
                    f"⚠️ You already have {self.cfg.max_user_concurrent_downloads} active download(s). "
                    "Use /cancel to stop it first.",
                )
                return
            if self.cfg.daily_download_limit > 0 and rec["downloads_today"] >= self.cfg.daily_download_limit:
                await self._safe_edit(
                    status_msg,
                    f"⚠️ Daily download limit reached ({rec['downloads_today']}/{self.cfg.daily_download_limit}).",
                )
                return
            now = time.monotonic()
            last_dl = self.state.dl_cooldowns.get(user_id, 0.0)
            wait = self.cfg.download_cooldown_sec - (now - last_dl)
            if wait > 0:
                await self._safe_edit(status_msg, f"⏳ Please wait {wait:.0f}s before starting another download.")
                return
            self.state.dl_cooldowns[user_id] = now

        job = DownloadJob(
            job_id=secrets.token_hex(4),
            user_id=user_id,
            chat_id=chat_id,
            url=url,
            title=meta.title if meta else url,
            quality=quality,
            mode=mode,
        )
        self.state.add_job(job)

        async def _runner() -> None:
            base_dir = self.cfg.download_dir or Path(tempfile.gettempdir())
            work_dir = base_dir / f"phdl_{job.job_id}"
            work_dir.mkdir(parents=True, exist_ok=True)
            loop = asyncio.get_running_loop()
            cancel_btn = [[Button.inline("🛑 Cancel", data=f"cancel:{job.job_id}".encode())]]
            last_edit = [0.0]
            spin_idx = [0]

            try:
                if self.dl_sem.locked():
                    await self._safe_edit(
                        status_msg,
                        f"⏳ <b>Queued</b> (position #{len(self.state.jobs)})\n"
                        f"<blockquote>🎬 {escape(job.title[:80])}\n🎯 Quality: <code>{escape(quality)}</code></blockquote>",
                        buttons=cancel_btn,
                    )

                async with self.dl_sem:
                    # 1. Instant-send check via Telegram file_id cache
                    cache_key = f"{url}|{quality}|{mode}"
                    can_use_cache = (
                        mode in {"video", "audio"}
                        and not custom_name
                        and not rec.get("watermark")
                        and not rec.get("prefix")
                        and not rec.get("suffix")
                    )
                    cached_media = self.storage.data.get("media_cache", {}).get(cache_key) if can_use_cache else None
                    if cached_media and cached_media.get("file_id"):
                        try:
                            await self._safe_edit(status_msg, "⚡ <i>Found in cache — sending instantly…</i>")
                            await self.client.send_file(
                                chat_id,
                                file=cached_media["file_id"],
                                caption=f"🎬 <b>{escape(cached_media.get('title', job.title))}</b>\n<blockquote>⚡ Instant Cache • 🎯 <code>{escape(quality)}</code></blockquote>",
                                parse_mode="html",
                                force_document=(mode == "video" and bool(rec.get("send_as_document", False))),
                            )
                            self.storage.record_download(user_id, cached_media.get("title", job.title), url, quality, int(cached_media.get("size", 0)))
                            try:
                                await status_msg.delete()
                            except Exception:
                                pass
                            return
                        except Exception as cache_exc:
                            logger.debug("Cached file_id send failed (%s); falling back to download.", cache_exc)

                    # 2. Low-disk space guard (prune stale temp dirs if needed)
                    free_bytes = shutil.disk_usage(work_dir).free
                    min_bytes = self.cfg.min_free_disk_mb * 1024 * 1024
                    if free_bytes < min_bytes:
                        for stale in base_dir.glob("phdl_*"):
                            if stale != work_dir and stale.is_dir() and (time.time() - stale.stat().st_mtime) > 900:
                                shutil.rmtree(stale, ignore_errors=True)
                        free_bytes = shutil.disk_usage(work_dir).free
                    if free_bytes < min_bytes:
                        await self._safe_edit(
                            status_msg,
                            f"⚠️ Low disk space on server ({format_bytes(free_bytes)} free; "
                            f"minimum {self.cfg.min_free_disk_mb} MB required). Try again shortly.",
                        )
                        return

                    local_meta = meta or await self.ph.get_metadata(url)
                    job.title = local_meta.title

                    # Prepare thumbnail (custom user thumb > video thumbnail)
                    custom_thumb = self.cfg.custom_thumbs_dir / f"{user_id}.jpg"
                    thumb_path: Path | None = None
                    if rec.get("attach_thumbnail", True):
                        if custom_thumb.exists():
                            thumb_path = custom_thumb
                        else:
                            thumb_path = await download_thumbnail(local_meta.thumbnail_url, work_dir / "thumb.jpg")
                    thumb_bytes = thumb_path.read_bytes() if thumb_path and thumb_path.exists() else None

                    dl_start = time.monotonic()
                    await self._safe_edit(
                        status_msg,
                        f"⠋ <b>Downloading ({escape(quality)})</b>\n"
                        f"<blockquote>🎬 {escape(local_meta.title[:80])}\n"
                        f"<code>{progress_bar(0, 1)}</code> 0.0%</blockquote>",
                        buttons=cancel_btn,
                    )

                    def _dl_cb(current: int, total: int | None) -> None:
                        now = time.monotonic()
                        if now - last_edit[0] < 3.0 and (not total or current < total):
                            return
                        last_edit[0] = now
                        frame = SPINNER_FRAMES[spin_idx[0] % len(SPINNER_FRAMES)]
                        spin_idx[0] += 1
                        elapsed = max(0.1, now - dl_start)
                        if total and total > 0:
                            pct = min(100.0, (current / total) * 100.0)
                            bar = progress_bar(current, total)
                            eta = format_eta((elapsed / max(1, current)) * max(0, total - current))
                            stat = f"<code>{bar}</code> <b>{pct:.1f}%</b>\n📦 {current}/{total} • ⏱ ETA {eta}"
                        else:
                            stat = f"📦 Downloaded: <b>{format_bytes(current)}</b>"
                        txt = (
                            f"{frame} <b>Downloading ({escape(quality)})</b>\n"
                            f"<blockquote>🎬 {escape(local_meta.title[:80])}\n{stat}</blockquote>"
                        )
                        asyncio.run_coroutine_threadsafe(
                            self._safe_edit(status_msg, txt, buttons=cancel_btn), loop
                        )

                    async def _do_dl() -> Path:
                        fresh_meta = await self.ph.get_metadata(local_meta.url, use_cache=False)
                        return await self.ph.download(
                            video=fresh_meta.raw_video,
                            output_dir=work_dir,
                            quality=quality,
                            remux=bool(rec.get("remux_mp4", True)),
                            stop_event=job.stop_event,
                            callback=_dl_cb,
                            thumbnail_bytes=thumb_bytes,
                        )

                    media_path = await self._with_proxy_retry(_do_dl, stop_event=job.stop_event)

                    # Optional post-processing (audio / clip / rename)
                    stem = sanitize_filename(
                        f"{rec.get('prefix', '')}{custom_name or local_meta.title}{rec.get('suffix', '')}"
                    )

                    if mode == "audio":
                        await self._safe_edit(status_msg, "🎵 <i>Extracting MP3 audio…</i>", buttons=cancel_btn)
                        media_path = await extract_audio_mp3(
                            media_path, work_dir / f"{stem}.mp3", self.cfg.ffmpeg_path
                        )
                    elif mode == "clip" and clip_range:
                        await self._safe_edit(
                            status_msg,
                            f"✂️ <i>Trimming clip ({escape(clip_range[0])} → {escape(clip_range[1])})…</i>",
                            buttons=cancel_btn,
                        )
                        media_path = await trim_video_clip(
                            media_path,
                            work_dir / f"{stem}_clip.mp4",
                            clip_range[0],
                            clip_range[1],
                            self.cfg.ffmpeg_path,
                        )
                    else:
                        if rec.get("remux_mp4", True):
                            media_path = await fetch_and_mux_subtitles(
                                local_meta.raw_video, media_path, work_dir, self.cfg.ffmpeg_path
                            )
                        wm = str(rec.get("watermark", "")).strip()
                        if wm:
                            await self._safe_edit(status_msg, f"💧 <i>Applying watermark…</i>", buttons=cancel_btn)
                            media_path = await apply_watermark_ffmpeg(
                                media_path, work_dir / f"{stem}_wm.mp4", wm, self.cfg.ffmpeg_path
                            )
                        target = work_dir / f"{stem}{media_path.suffix or '.mp4'}"
                        if target.resolve() != media_path.resolve():
                            shutil.move(str(media_path), str(target))
                            media_path = target

                    # Split if > MAX_UPLOAD_MB
                    parts = (
                        [media_path]
                        if mode == "audio"
                        else await split_large_video(media_path, self.cfg.max_upload_mb, work_dir, self.cfg.ffmpeg_path)
                    )

                    total_uploaded_bytes = 0
                    for part_idx, part_path in enumerate(parts, start=1):
                        size_bytes = part_path.stat().st_size
                        total_uploaded_bytes += size_bytes
                        part_label = f" (Part {part_idx}/{len(parts)})" if len(parts) > 1 else ""
                        up_start = time.monotonic()
                        last_edit[0] = 0.0

                        async def _up_cb(current: int, total: int) -> None:
                            now = time.monotonic()
                            if now - last_edit[0] < 3.0 and current < total:
                                return
                            last_edit[0] = now
                            frame = SPINNER_FRAMES[spin_idx[0] % len(SPINNER_FRAMES)]
                            spin_idx[0] += 1
                            elapsed = max(0.1, now - up_start)
                            speed = current / elapsed
                            eta = format_eta((total - current) / max(1.0, speed))
                            pct = (current / total) * 100.0 if total else 0.0
                            bar = progress_bar(current, total)
                            await self._safe_edit(
                                status_msg,
                                f"{frame} <b>Uploading to Telegram{part_label}</b>\n"
                                f"<blockquote>🎬 {escape(local_meta.title[:80])}\n"
                                f"<code>{bar}</code> <b>{pct:.1f}%</b>\n"
                                f"📦 {format_bytes(current)} / {format_bytes(total)} • ⚡ {format_bytes(speed)}/s • ⏱ {eta}</blockquote>",
                                buttons=cancel_btn,
                            )

                        uploaded_file = await asyncio.wait_for(
                            fast_upload_file(
                                client=self.client,
                                file_path=part_path,
                                workers=self.cfg.upload_workers,
                                global_slots=self.upload_slots,
                                progress_cb=_up_cb,
                                stop_event=job.stop_event,
                            ),
                            timeout=self.cfg.upload_timeout_sec,
                        )

                        cap_mode = rec.get("caption_mode", "full")
                        if cap_mode == "none":
                            caption = ""
                        elif cap_mode == "minimal":
                            caption = f"🎬 <b>{escape(local_meta.title)}{part_label}</b>"
                        else:
                            caption = (
                                f"🎬 <b>{escape(local_meta.title)}{part_label}</b>\n"
                                f"<blockquote>👤 {escape(local_meta.author)} • 🎯 <code>{escape(quality)}</code> • "
                                f"📦 {format_bytes(size_bytes)}</blockquote>"
                            )

                        probe = await probe_video(part_path)
                        sent_msg = None
                        if mode == "audio":
                            attrs = [
                                DocumentAttributeAudio(
                                    duration=probe.duration,
                                    title=local_meta.title[:64],
                                    performer=local_meta.author[:64],
                                )
                            ]
                            sent_msg = await self.client.send_file(
                                chat_id,
                                file=uploaded_file,
                                caption=caption,
                                parse_mode="html",
                                attributes=attrs,
                                thumb=str(thumb_path) if thumb_path and thumb_path.exists() else None,
                            )
                        elif rec.get("send_as_document", False):
                            sent_msg = await self.client.send_file(
                                chat_id,
                                file=uploaded_file,
                                caption=caption,
                                parse_mode="html",
                                force_document=True,
                                thumb=str(thumb_path) if thumb_path and thumb_path.exists() else None,
                            )
                        else:
                            attrs = [
                                DocumentAttributeVideo(
                                    duration=probe.duration,
                                    w=probe.width or 1280,
                                    h=probe.height or 720,
                                    supports_streaming=True,
                                )
                            ]
                            if rec.get("use_spoiler", False):
                                thumb_input = (
                                    await self.client.upload_file(str(thumb_path))
                                    if thumb_path and thumb_path.exists()
                                    else None
                                )
                                media = tl_types.InputMediaUploadedDocument(
                                    file=uploaded_file,
                                    mime_type="video/mp4",
                                    attributes=attrs,
                                    thumb=thumb_input,
                                    spoiler=True,
                                )
                                sent_msg = await self.client.send_file(
                                    chat_id,
                                    file=media,
                                    caption=caption,
                                    parse_mode="html",
                                )
                            else:
                                sent_msg = await self.client.send_file(
                                    chat_id,
                                    file=uploaded_file,
                                    caption=caption,
                                    parse_mode="html",
                                    attributes=attrs,
                                    supports_streaming=True,
                                    thumb=str(thumb_path) if thumb_path and thumb_path.exists() else None,
                                )

                        if len(parts) == 1 and can_use_cache and sent_msg and getattr(sent_msg, "media", None):
                            try:
                                fid = tl_utils.pack_bot_file_id(sent_msg.media)
                                if fid:
                                    self.storage.put_media_cache(cache_key, fid, local_meta.title, size_bytes)
                            except Exception:
                                pass

                    auto_ch = str(self.storage.data["settings"].get("auto_post_channel", "")).strip()
                    if auto_ch:
                        try:
                            target_ch: Any = int(auto_ch) if auto_ch.lstrip("-").isdigit() else auto_ch
                            await self.client.send_file(
                                target_ch,
                                file=uploaded_file,
                                caption=caption,
                                parse_mode="html",
                                supports_streaming=(mode == "video"),
                            )
                        except Exception as exc:
                            logger.debug("Auto-post channel mirror skipped: %s", exc)
                    self.storage.record_download(user_id, local_meta.title, local_meta.url, quality, total_uploaded_bytes)
                    await self._log_event(
                        f"📥 <b>Download Complete</b>\n"
                        f"👤 User: <code>{user_id}</code>\n"
                        f"🎬 {escape(local_meta.title[:80])}\n"
                        f"🎯 {escape(quality)} • 📦 {format_bytes(total_uploaded_bytes)}"
                    )
                    try:
                        await status_msg.delete()
                    except Exception:
                        await self._safe_edit(status_msg, "✅ Upload complete!")

            except asyncio.CancelledError:
                await self._safe_edit(status_msg, "🛑 Download cancelled.")
            except Exception as exc:
                logger.exception("Job %s failed", job.job_id)
                await self._safe_edit(status_msg, f"⚠️ {escape(friendly_error(exc))}")
            finally:
                self.state.remove_job(job.job_id)
                shutil.rmtree(work_dir, ignore_errors=True)

        job.task = asyncio.create_task(_runner(), name=f"ph-job-{job.job_id}")

    # --- Handler Registration ---

    async def _background_watchdog(self) -> None:
        """Periodically verify wireproxy/proxy health and auto-rotate stale proxies."""
        while True:
            await asyncio.sleep(900)  # every 15 minutes
            try:
                if self.vpn._wireproxy_proc is not None and self.vpn._wireproxy_proc.returncode is not None:
                    logger.warning("wireproxy exited unexpectedly; restarting...")
                    ok, _ = await self.vpn.connect()
                    if ok and self.vpn.local_proxy_url:
                        self.ph.set_proxy(self.vpn.local_proxy_url)
                    continue

                if self.cfg.proxy_url and not self.cfg.proxy_url.startswith("http://127.0.0.1"):
                    if not self.storage.data["settings"].get("auto_rotate_proxy", True):
                        continue
                    try:
                        timeout = aiohttp.ClientTimeout(total=8)
                        async with aiohttp.ClientSession(timeout=timeout) as s:
                            async with s.get("https://www.pornhub.com/", proxy=self.cfg.proxy_url) as r:
                                if r.status in {200, 301, 302}:
                                    continue
                    except Exception:
                        pass
                    nxt = self.proxy_pool.next_proxy()
                    if nxt:
                        logger.info("Watchdog rotating unresponsive proxy -> %s", mask_proxy_url(nxt))
                        self.storage.data["settings"]["proxy_url"] = nxt
                        self.storage.save()
                        self.ph.set_proxy(nxt)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.debug("Watchdog check skipped: %s", exc)

    async def _background_watchlist(self) -> None:
        """Periodically check followed creators and notify users of new uploads."""
        while True:
            await asyncio.sleep(1800)  # every 30 minutes
            try:
                for uid_str, rec in list(self.storage.data["users"].items()):
                    wl = rec.get("watchlist", [])
                    if not wl:
                        continue
                    uid = int(uid_str)
                    changed = False
                    for entry in wl:
                        try:
                            hits = await self.ph.search(entry["query"], limit=1)
                            if hits and hits[0].url != entry.get("last_url", ""):
                                entry["last_url"] = hits[0].url
                                changed = True
                                tok = self.state.put_url(hits[0].url)
                                await self.client.send_message(
                                    uid,
                                    f"🔔 <b>New upload for {escape(entry['name'])}</b>\n"
                                    f"<blockquote>🎬 {escape(hits[0].title[:80])}</blockquote>",
                                    parse_mode="html",
                                    buttons=[[Button.inline("🎬 Open Video", data=f"pick:{tok}".encode())]],
                                )
                        except Exception:
                            continue
                    if changed:
                        self.storage.save()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.debug("Watchlist loop error: %s", exc)

    async def _register_bot_commands(self) -> None:
        """Automatically register Telegram slash-command menus for users and admins."""
        user_cmds = [
            tl_types.BotCommand(command="start", description="Open Home Dashboard"),
            tl_types.BotCommand(command="search", description="Search videos (or just type in DM)"),
            tl_types.BotCommand(command="video", description="Fetch video card & quality picker"),
            tl_types.BotCommand(command="info", description="Show video metadata without downloading"),
            tl_types.BotCommand(command="random", description="Pick a random trending video"),
            tl_types.BotCommand(command="related", description="Find related videos"),
            tl_types.BotCommand(command="audio", description="Extract MP3 audio from a video"),
            tl_types.BotCommand(command="clip", description="Trim a clip: /clip start end url"),
            tl_types.BotCommand(command="rename", description="Custom filename: /rename name | url"),
            tl_types.BotCommand(command="playlist", description="Browse a Pornhub playlist URL"),
            tl_types.BotCommand(command="channel", description="Browse a Pornhub channel URL"),
            tl_types.BotCommand(command="model", description="Browse a pornstar/model URL"),
            tl_types.BotCommand(command="follow", description="Follow creator/keyword for alerts"),
            tl_types.BotCommand(command="unfollow", description="Unfollow from watchlist"),
            tl_types.BotCommand(command="watchlist", description="View your followed creators"),
            tl_types.BotCommand(command="favorites", description="View saved favorite videos"),
            tl_types.BotCommand(command="history", description="View recent downloads"),
            tl_types.BotCommand(command="settings", description="Quality, remux, caption & filter settings"),
            tl_types.BotCommand(command="setthumb", description="Reply to a photo to set thumbnail"),
            tl_types.BotCommand(command="clearthumb", description="Remove custom thumbnail"),
            tl_types.BotCommand(command="setprefix", description="Set filename prefix"),
            tl_types.BotCommand(command="setsuffix", description="Set filename suffix"),
            tl_types.BotCommand(command="setwatermark", description="Set FFmpeg text watermark"),
            tl_types.BotCommand(command="premium", description="VIP membership via Telegram Stars"),
            tl_types.BotCommand(command="refer", description="Get referral link for free VIP"),
            tl_types.BotCommand(command="redeem", description="Redeem a VIP promo code"),
            tl_types.BotCommand(command="queue", description="Show active download queue"),
            tl_types.BotCommand(command="profile", description="View your quota & stats"),
            tl_types.BotCommand(command="cancel", description="Cancel your active downloads"),
            tl_types.BotCommand(command="help", description="Show usage guide"),
        ]
        try:
            await self.client(
                tl_functions.bots.SetBotCommandsRequest(
                    scope=tl_types.BotCommandScopeDefault(),
                    lang_code="",
                    commands=user_cmds,
                )
            )
            logger.info("Registered %d default slash commands on Telegram.", len(user_cmds))
        except Exception as exc:
            logger.warning("Default SetBotCommandsRequest failed: %s", exc)

        admin_only_cmds = [
            tl_types.BotCommand(command="admin", description="[Admin] Open Admin Console"),
            tl_types.BotCommand(command="vpn", description="[Admin] Proton / WireGuard VPN Manager"),
            tl_types.BotCommand(command="setvpn", description="[Admin] Save .conf / .ovpn file"),
            tl_types.BotCommand(command="proxy", description="[Admin] ProxyScrape & Proxy Manager"),
            tl_types.BotCommand(command="loadproxies", description="[Admin] Fetch & test proxy list"),
            tl_types.BotCommand(command="users", description="[Admin] List registered users"),
            tl_types.BotCommand(command="promo", description="[Admin] Create promo: /promo code days"),
            tl_types.BotCommand(command="broadcast", description="[Admin] Broadcast message to all users"),
            tl_types.BotCommand(command="cancelall", description="[Admin] Cancel all active jobs"),
            tl_types.BotCommand(command="backup", description="[Admin] Download JSON backup"),
            tl_types.BotCommand(command="exportcsv", description="[Admin] Export users CSV"),
        ]
        for admin_id in self.cfg.admin_user_ids:
            try:
                peer = await self.client.get_input_entity(admin_id)
                await self.client(
                    tl_functions.bots.SetBotCommandsRequest(
                        scope=tl_types.BotCommandScopePeer(peer=peer),
                        lang_code="",
                        commands=user_cmds + admin_only_cmds,
                    )
                )
            except Exception:
                pass

    def register_handlers(self) -> None:
        @self.client.on(events.NewMessage(pattern=r"^/start(?:\s+(.+))?$"))
        async def cmd_start(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            arg = (event.pattern_match.group(1) or "").strip()
            if arg.startswith("ref_") and arg[4:].isdigit():
                inviter_id = int(arg[4:])
                uid = event.sender_id
                rec = self.storage.get_user(uid)
                if inviter_id != uid and rec.get("referred_by") is None and str(inviter_id) in self.storage.data["users"]:
                    rec["referred_by"] = inviter_id
                    inv_rec = self.storage.get_user(inviter_id)
                    refs = list(inv_rec.get("referrals", []))
                    if uid not in refs:
                        refs.append(uid)
                        inv_rec["referrals"] = refs
                        if len(refs) % self.cfg.referral_reward_threshold == 0:
                            self.storage.grant_vip_days(inviter_id, self.cfg.referral_reward_days)
                            try:
                                await self.client.send_message(
                                    inviter_id,
                                    f"🎉 You reached {len(refs)} referrals and earned <b>{self.cfg.referral_reward_days} days of VIP</b>!",
                                    parse_mode="html",
                                )
                            except Exception:
                                pass
                    self.storage.save()
            txt, btns = self._home_view(event.sender_id)
            await event.reply(txt, parse_mode="html", buttons=btns, link_preview=False)

        @self.client.on(events.NewMessage(pattern=r"^/premium(?:\s|$)"))
        async def cmd_premium(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            price = int(self.storage.data["settings"].get("star_price_30d", 100))
            await event.reply(
                "⭐ <b>VIP Membership (Telegram Stars)</b>\n<blockquote>"
                "• Unlimited daily downloads\n"
                "• Zero command &amp; download cooldowns\n"
                "• Priority queue access\n\n"
                f"<b>Price:</b> {price} ⭐ for 30 days</blockquote>",
                parse_mode="html",
                buttons=[[Button.inline(f"⭐ Buy 30-Day VIP ({price} Stars)", data=b"buy:vip30")], [Button.inline("⬅️ Home", data=b"nav:home")]],
            )

        @self.client.on(events.NewMessage(pattern=r"^/paysupport(?:\s|$)"))
        async def cmd_paysupport(event: events.NewMessage.Event) -> None:
            await event.reply("⭐ For Telegram Stars billing or refund inquiries, contact the bot administrator.")

        @self.client.on(events.NewMessage(pattern=r"^/refer(?:\s|$)"))
        async def cmd_refer(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            me = await self.client.get_me()
            rec = self.storage.get_user(event.sender_id)
            link = f"https://t.me/{me.username}?start=ref_{event.sender_id}"
            await event.reply(
                "🎁 <b>Invite Friends &amp; Earn VIP</b>\n<blockquote>"
                f"Share your link: <code>{escape(link)}</code>\n"
                f"👥 <b>Your Referrals:</b> {len(rec.get('referrals', []))}\n"
                f"⭐ Every {self.cfg.referral_reward_threshold} friends = +{self.cfg.referral_reward_days} VIP days!</blockquote>",
                parse_mode="html",
            )

        @self.client.on(events.NewMessage(pattern=r"^/promo\s+(\S+)\s+(\d+)$"))
        async def cmd_promo(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            pcode, days = event.pattern_match.group(1).strip().upper(), int(event.pattern_match.group(2))
            self.storage.data.setdefault("promo_codes", {})[pcode] = days
            self.storage.save()
            await event.reply(f"🎟 Promo <code>{escape(pcode)}</code> created for <b>{days} VIP days</b>.", parse_mode="html")

        @self.client.on(events.NewMessage(pattern=r"^/redeem\s+(\S+)$"))
        async def cmd_redeem(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            pcode = event.pattern_match.group(1).strip().upper()
            promos = self.storage.data.setdefault("promo_codes", {})
            days = promos.pop(pcode, None)
            if not days:
                await event.reply("⚠️ Invalid or already used promo code.")
                return
            self.storage.grant_vip_days(event.sender_id, int(days))
            await event.reply(f"🎉 Redeemed <code>{escape(pcode)}</code>! You received <b>{days} days of VIP</b>.", parse_mode="html")

        @self.client.on(events.Raw(types=(tl_types.UpdateBotPrecheckoutQuery,)))
        async def on_precheckout(update: Any) -> None:
            try:
                await self.client(tl_functions.messages.SetBotPrecheckoutResultsRequest(query_id=update.query_id, success=True))
            except Exception as exc:
                logger.debug("Precheckout error: %s", exc)

        @self.client.on(events.NewMessage(pattern=r"^/help(?:\s|$)"))
        async def cmd_help(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            admin_block = (
                "\n<b>Admin Commands:</b>\n"
                "<code>/admin</code>, <code>/users</code>, <code>/user &lt;id&gt;</code>, "
                "<code>/ban</code>, <code>/unban</code>, <code>/vip</code>, <code>/unvip</code>, "
                "<code>/allow</code>, <code>/disallow</code>, <code>/maintenance [on|off]</code>, "
                "<code>/pause [on|off]</code>, <code>/resetquota &lt;id|all&gt;</code>, "
                "<code>/setforcesub &lt;@ch|off&gt;</code>, <code>/setlogchannel &lt;id|off&gt;</code>, "
                "<code>/cancelall</code>, <code>/broadcast &lt;msg&gt;</code>, <code>/backup</code>, <code>/exportcsv</code>"
                if self.storage.is_admin(event.sender_id)
                else ""
            )
            await event.reply(
                "📖 <b>Help &amp; Tools</b>\n"
                "<blockquote>"
                "• Paste any Pornhub URL to download.\n"
                "• Use inline search in any chat: <code>@BotUsername query</code>\n"
                "• <code>/setprefix &lt;text|clear&gt;</code> &amp; <code>/setsuffix &lt;text|clear&gt;</code> — Add filename prefix/suffix\n"
                "• Reply to a photo with <code>/setthumb</code> (or <code>/clearthumb</code>) for custom video thumbnails\n"
                "• Files larger than 2 GB are automatically split via FFmpeg."
                f"{admin_block}"
                "</blockquote>",
                parse_mode="html",
            )

        @self.client.on(events.NewMessage(pattern=re.compile(r"^/search(?:\s+(.+))?$", re.DOTALL)))
        async def cmd_search(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            query = (event.pattern_match.group(1) or "").strip()
            if not query:
                await event.reply("Usage: <code>/search your query here</code>", parse_mode="html")
                return
            status = await event.reply(f"🔎 <i>Searching for</i> <b>{escape(query)}</b>…", parse_mode="html")
            try:
                hits = await self._with_proxy_retry(lambda: self.ph.search(query, limit=self.cfg.max_fetch_results))
            except Exception as exc:
                await self._safe_edit(status, f"⚠️ {escape(friendly_error(exc))}")
                return
            if not hits:
                await self._safe_edit(status, f"No results found for <b>{escape(query)}</b>.")
                return
            rec = self.storage.get_user(event.sender_id)
            recent = [q for q in rec.get("recent_searches", []) if q != query]
            recent.insert(0, query)
            rec["recent_searches"] = recent[:10]
            self.storage.save()
            sid = self.state.put_search(query, hits)
            txt, btns = self._search_page_view(sid, 0, int(rec.get("page_size", self.cfg.page_size)))
            await self._safe_edit(status, txt, buttons=btns)

        @self.client.on(events.NewMessage(pattern=r"^/video(?:\s+(.+))?$"))
        async def cmd_video(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            url = extract_pornhub_url(event.pattern_match.group(1) or "")
            if not url:
                await event.reply("Usage: <code>/video https://www.pornhub.com/view_video.php?viewkey=...</code>", parse_mode="html")
                return
            await self._present_video_card(event, url)

        @self.client.on(events.NewMessage(pattern=r"^/info(?:\s+(.+))?$"))
        async def cmd_info(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            url = extract_pornhub_url(event.pattern_match.group(1) or "")
            if not url:
                await event.reply("Usage: <code>/info &lt;pornhub_url&gt;</code>", parse_mode="html")
                return
            status = await event.reply("🔍 <i>Fetching metadata…</i>", parse_mode="html")
            try:
                meta = await self._with_proxy_retry(lambda: self.ph.get_metadata(url))
            except Exception as exc:
                await self._safe_edit(status, f"⚠️ {escape(friendly_error(exc))}")
                return
            q_str = ", ".join(meta.qualities) if meta.qualities else "Unknown"
            await self._safe_edit(
                status,
                f"ℹ️ <b>{escape(meta.title)}</b>\n<blockquote>"
                f"👤 <b>Creator:</b> {escape(meta.author)}\n"
                f"⏱ <b>Duration:</b> {escape(format_duration(meta.duration))}\n"
                f"👁 <b>Views:</b> {escape(meta.views)}\n"
                f"🎬 <b>Qualities:</b> <code>{escape(q_str)}</code>\n"
                f"🔗 <a href=\"{escape(meta.url, quote=True)}\">Open on Pornhub</a></blockquote>",
                buttons=[[Button.inline("🏠 Home", data=b"nav:home"), Button.inline("✖ Close", data=b"close")]],
            )

        @self.client.on(events.NewMessage(pattern=r"^/(?:playlist|channel|model)(?:\s+(.+))?$"))
        async def cmd_collection(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            col_url = extract_collection_url(event.pattern_match.group(1) or "")
            if not col_url:
                await event.reply("Usage: <code>/playlist</code>, <code>/channel</code>, or <code>/model &lt;pornhub_url&gt;</code>", parse_mode="html")
                return
            status = await event.reply("📂 <i>Loading collection…</i>", parse_mode="html")
            try:
                title, hits = await self._with_proxy_retry(lambda: self.ph.fetch_collection(col_url, limit=self.cfg.max_fetch_results))
            except Exception as exc:
                await self._safe_edit(status, f"⚠️ {escape(friendly_error(exc))}")
                return
            if not hits:
                await self._safe_edit(status, "No videos found in that collection.")
                return
            rec = self.storage.get_user(event.sender_id)
            sid = self.state.put_search(title, hits)
            txt, btns = self._search_page_view(sid, 0, int(rec.get("page_size", self.cfg.page_size)), allow_batch=True)
            await self._safe_edit(status, txt, buttons=btns)

        @self.client.on(events.NewMessage(pattern=r"^/setwatermark(?:\s+(.+))?$"))
        async def cmd_setwatermark(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            val = (event.pattern_match.group(1) or "").strip()
            rec = self.storage.get_user(event.sender_id)
            rec["watermark"] = "" if val.lower() in {"", "clear", "none", "off"} else val[:40]
            self.storage.save()
            await event.reply(f"💧 Watermark set to: <code>{escape(rec['watermark'] or '(none)')}</code>", parse_mode="html")

        @self.client.on(events.NewMessage(pattern=r"^/follow(?:\s+(.+))?$"))
        async def cmd_follow(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            q = (event.pattern_match.group(1) or "").strip()
            if not q:
                await event.reply("Usage: <code>/follow &lt;creator or keyword&gt;</code>", parse_mode="html")
                return
            rec = self.storage.get_user(event.sender_id)
            wl = list(rec.get("watchlist", []))
            if any(w.get("query", "").lower() == q.lower() for w in wl):
                await event.reply(f"⭐ Already following <code>{escape(q)}</code>.", parse_mode="html")
                return
            last_url = ""
            try:
                hits = await self._with_proxy_retry(lambda: self.ph.search(q, limit=1))
                if hits:
                    last_url = hits[0].url
            except Exception:
                pass
            wl.append({"name": q[:50], "query": q[:60], "last_url": last_url})
            rec["watchlist"] = wl[:15]
            self.storage.save()
            await event.reply(f"⭐ Now following <b>{escape(q)}</b>! You'll get alerts when new videos appear.", parse_mode="html")

        @self.client.on(events.NewMessage(pattern=r"^/unfollow(?:\s+(.+))?$"))
        async def cmd_unfollow(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            q = (event.pattern_match.group(1) or "").strip().lower()
            rec = self.storage.get_user(event.sender_id)
            before = len(rec.get("watchlist", []))
            rec["watchlist"] = [w for w in rec.get("watchlist", []) if w.get("query", "").lower() != q]
            self.storage.save()
            await event.reply("✅ Unfollowed." if len(rec["watchlist"]) < before else "Not found in your watchlist.")

        @self.client.on(events.NewMessage(pattern=r"^/watchlist(?:\s|$)"))
        async def cmd_watchlist(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            rec = self.storage.get_user(event.sender_id)
            wl = rec.get("watchlist", [])
            if not wl:
                await event.reply("⭐ Your watchlist is empty. Use <code>/follow &lt;creator&gt;</code>.", parse_mode="html")
                return
            lines = ["⭐ <b>Your Watchlist</b>\n<blockquote>"]
            for i, w in enumerate(wl, start=1):
                lines.append(f"<b>{i}.</b> {escape(w['name'])}")
            lines.append("</blockquote>")
            await event.reply("\n".join(lines), parse_mode="html")

        @self.client.on(events.NewMessage(pattern=r"^/setautopost\s+(\S+)$"))
        async def cmd_setautopost(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            val = event.pattern_match.group(1).strip()
            self.storage.data["settings"]["auto_post_channel"] = "" if val.lower() == "off" else val
            self.storage.save()
            await event.reply(
                f"📡 Auto-post channel set to: <code>{escape(self.storage.data['settings']['auto_post_channel'] or 'off')}</code>",
                parse_mode="html",
            )

        @self.client.on(events.NewMessage(pattern=r"^/random(?:\s|$)"))
        async def cmd_random(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            status = await event.reply("🎲 <i>Picking a random video…</i>", parse_mode="html")
            try:
                url = await self._with_proxy_retry(lambda: self.ph.get_random_video_url())
            except Exception as exc:
                await self._safe_edit(status, f"⚠️ {escape(friendly_error(exc))}")
                return
            try:
                await status.delete()
            except Exception:
                pass
            await self._present_video_card(event, url)

        @self.client.on(events.NewMessage(pattern=r"^/related(?:\s+(.+))?$"))
        async def cmd_related(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            url = await self._extract_url_from_event(event, event.pattern_match.group(1))
            if not url:
                await event.reply("Usage: <code>/related &lt;pornhub_url&gt;</code>", parse_mode="html")
                return
            status = await event.reply("🔗 <i>Finding related videos…</i>", parse_mode="html")
            try:
                title, hits = await self._with_proxy_retry(lambda: self.ph.get_related_videos(url, limit=self.cfg.max_fetch_results))
            except Exception as exc:
                await self._safe_edit(status, f"⚠️ {escape(friendly_error(exc))}")
                return
            if not hits:
                await self._safe_edit(status, "No related videos found.")
                return
            rec = self.storage.get_user(event.sender_id)
            sid = self.state.put_search(title, hits)
            txt, btns = self._search_page_view(sid, 0, int(rec.get("page_size", self.cfg.page_size)), dur_filter=str(rec.get("default_dur_filter", "all")))
            await self._safe_edit(status, txt, buttons=btns)

        @self.client.on(events.NewMessage(pattern=r"^/audio(?:\s+(.+))?$"))
        async def cmd_audio(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            url = extract_pornhub_url(event.pattern_match.group(1) or "")
            if not url:
                await event.reply("Usage: <code>/audio &lt;pornhub_url&gt;</code>", parse_mode="html")
                return
            status = await event.reply("⏳ <i>Preparing audio extraction…</i>", parse_mode="html")
            await self._enqueue_job(status, event.sender_id, event.chat_id, url, quality="worst", mode="audio")

        @self.client.on(events.NewMessage(pattern=r"^/clip\s+(\S+)\s+(\S+)\s+(.+)$"))
        async def cmd_clip(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            start_ts, end_ts, rest = event.pattern_match.group(1), event.pattern_match.group(2), event.pattern_match.group(3)
            url = extract_pornhub_url(rest)
            if not url or not is_valid_timestamp(start_ts) or not is_valid_timestamp(end_ts):
                await event.reply("Usage: <code>/clip 00:01:00 00:02:30 &lt;pornhub_url&gt;</code>", parse_mode="html")
                return
            rec = self.storage.get_user(event.sender_id)
            q = rec["default_quality"] if rec["default_quality"] != "ask" else "720p"
            status = await event.reply("⏳ <i>Preparing clip download…</i>", parse_mode="html")
            await self._enqueue_job(
                status, event.sender_id, event.chat_id, url,
                quality=q, mode="clip", clip_range=(start_ts, end_ts),
            )

        @self.client.on(events.NewMessage(pattern=r"^/rename\s+(.+?)\s*\|\s*(.+)$"))
        async def cmd_rename(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            new_name = event.pattern_match.group(1).strip()
            url = extract_pornhub_url(event.pattern_match.group(2))
            if not url or not new_name:
                await event.reply("Usage: <code>/rename My Title | &lt;pornhub_url&gt;</code>", parse_mode="html")
                return
            rec = self.storage.get_user(event.sender_id)
            q = rec["default_quality"] if rec["default_quality"] != "ask" else "best"
            status = await event.reply(f"⏳ <i>Downloading as</i> <code>{escape(new_name)}</code>…", parse_mode="html")
            await self._enqueue_job(status, event.sender_id, event.chat_id, url, quality=q, custom_name=new_name)

        @self.client.on(events.NewMessage(pattern=r"^/setprefix(?:\s+(.+))?$"))
        async def cmd_setprefix(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            val = (event.pattern_match.group(1) or "").strip()
            rec = self.storage.get_user(event.sender_id)
            rec["prefix"] = "" if val.lower() in {"", "clear", "none"} else val[:32]
            self.storage.save()
            await event.reply(f"✅ Filename prefix set to: <code>{escape(rec['prefix'] or '(none)')}</code>", parse_mode="html")

        @self.client.on(events.NewMessage(pattern=r"^/setsuffix(?:\s+(.+))?$"))
        async def cmd_setsuffix(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            val = (event.pattern_match.group(1) or "").strip()
            rec = self.storage.get_user(event.sender_id)
            rec["suffix"] = "" if val.lower() in {"", "clear", "none"} else val[:32]
            self.storage.save()
            await event.reply(f"✅ Filename suffix set to: <code>{escape(rec['suffix'] or '(none)')}</code>", parse_mode="html")

        @self.client.on(events.NewMessage(pattern=r"^/setthumb(?:\s|$)"))
        async def cmd_setthumb(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            reply = await event.get_reply_message()
            if not reply or not reply.photo:
                await event.reply("Reply to a photo with <code>/setthumb</code> to set your custom thumbnail.", parse_mode="html")
                return
            raw = await reply.download_media(bytes)
            dest = self.cfg.custom_thumbs_dir / f"{event.sender_id}.jpg"
            if raw and normalize_thumbnail_jpeg(raw, dest):
                await event.reply("✅ Custom thumbnail saved (≤320×320 JPEG).")
            else:
                await event.reply("⚠️ Could not process that image.")

        @self.client.on(events.NewMessage(pattern=r"^/clearthumb(?:\s|$)"))
        async def cmd_clearthumb(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            dest = self.cfg.custom_thumbs_dir / f"{event.sender_id}.jpg"
            if dest.exists():
                dest.unlink()
            await event.reply("✅ Custom thumbnail cleared.")

        @self.client.on(events.NewMessage(pattern=r"^/settings(?:\s|$)"))
        async def cmd_settings(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            rec = self.storage.get_user(event.sender_id)
            txt, btns = self._settings_text_and_buttons(rec)
            await event.reply(txt, parse_mode="html", buttons=btns)

        @self.client.on(events.NewMessage(pattern=r"^/favorites(?:\s|$)"))
        async def cmd_favorites(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            rec = self.storage.get_user(event.sender_id)
            favs = rec.get("favorites", [])
            if not favs:
                await event.reply("❤️ You have no saved favorites yet.")
                return
            lines = ["❤️ <b>Your Favorites</b>\n<blockquote>"]
            for idx, item in enumerate(favs[:15], start=1):
                lines.append(f"<b>{idx}.</b> <a href=\"{escape(item['url'], quote=True)}\">{escape(item['title'][:65])}</a>")
            lines.append("</blockquote>")
            await event.reply("\n".join(lines), parse_mode="html", link_preview=False)

        @self.client.on(events.NewMessage(pattern=r"^/history(?:\s|$)"))
        async def cmd_history(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            rec = self.storage.get_user(event.sender_id)
            hist = rec.get("history", [])
            if not hist:
                await event.reply("🕘 No download history yet.")
                return
            lines = ["🕘 <b>Recent Downloads</b>\n<blockquote>"]
            for idx, item in enumerate(hist[:12], start=1):
                lines.append(
                    f"<b>{idx}.</b> <a href=\"{escape(item['url'], quote=True)}\">{escape(item['title'][:60])}</a> "
                    f"(<code>{escape(item.get('quality', ''))}</code> • {escape(item.get('at', ''))})"
                )
            lines.append("</blockquote>")
            await event.reply("\n".join(lines), parse_mode="html", link_preview=False)

        @self.client.on(events.NewMessage(pattern=r"^/queue(?:\s|$)"))
        async def cmd_queue(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            jobs = list(self.state.jobs.values())
            if not jobs:
                await event.reply("📭 Download queue is empty.")
                return
            lines = [f"📋 <b>Active Queue ({len(jobs)}/{self.cfg.max_queue_size})</b>\n<blockquote>"]
            for j in jobs[:15]:
                lines.append(f"• <code>{j.job_id}</code> [{escape(j.quality)}] — {escape(j.title[:55])}")
            lines.append("</blockquote>")
            await event.reply("\n".join(lines), parse_mode="html")

        @self.client.on(events.NewMessage(pattern=r"^/(?:profile|stats)(?:\s|$)"))
        async def cmd_profile(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            rec = self.storage.get_user(event.sender_id)
            role = "Admin" if self.storage.is_admin(event.sender_id) else ("VIP" if self.storage.is_vip(event.sender_id) else "Standard")
            quota = "Unlimited" if self.storage.is_vip(event.sender_id) or self.cfg.daily_download_limit == 0 else f"{rec['downloads_today']}/{self.cfg.daily_download_limit}"
            stats = self.storage.data["stats"]
            await event.reply(
                "📊 <b>Profile &amp; Bot Stats</b>\n"
                "<blockquote>"
                f"🆔 <b>User ID:</b> <code>{event.sender_id}</code> ({role})\n"
                f"📅 <b>Today's Quota:</b> {quota}\n"
                f"⬇️ <b>Your Total Downloads:</b> {rec['downloads_total']}\n"
                f"🌐 <b>Global Downloads:</b> {stats['total_downloads']} ({format_bytes(stats['total_bytes'])})\n"
                f"💾 <b>Storage Backend:</b> <code>{self.storage.mode}</code>"
                "</blockquote>",
                parse_mode="html",
            )

        @self.client.on(events.NewMessage(pattern=r"^/cancel(?:\s|$)"))
        async def cmd_cancel(event: events.NewMessage.Event) -> None:
            if not await self._check_access(event):
                return
            n = self.state.cancel_user_jobs(event.sender_id)
            await event.reply(f"🛑 Cancelled {n} active download(s)." if n else "You have no active downloads.")

        # --- Admin Suite ---

        def _admin_only(uid: int) -> bool:
            return self.storage.is_admin(uid)

        @self.client.on(events.NewMessage(pattern=r"^/setcommands(?:\s|$)"))
        async def cmd_setcommands(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            await self._register_bot_commands()
            await event.reply("✅ Refreshed Telegram slash-command menus for users and admins.")

        @self.client.on(events.NewMessage(pattern=r"^/admin(?:\s|$)"))
        async def cmd_admin(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            txt, btns = self._admin_view()
            await event.reply(txt, parse_mode="html", buttons=btns)

        @self.client.on(events.NewMessage(pattern=r"^/users(?:\s|$)"))
        async def cmd_users(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            users = list(self.storage.data["users"].values())[:25]
            lines = [f"👥 <b>Users ({len(self.storage.data['users'])})</b>\n<blockquote>"]
            for u in users:
                uname = f"@{u['username']}" if u.get("username") else u.get("full_name", "")
                lines.append(f"• <code>{u['user_id']}</code> {escape(uname)} — {u.get('downloads_total', 0)} DLs")
            lines.append("</blockquote>")
            await event.reply("\n".join(lines), parse_mode="html")

        @self.client.on(events.NewMessage(pattern=r"^/user\s+(\d+)$"))
        async def cmd_user_info(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            uid = int(event.pattern_match.group(1))
            rec = self.storage.data["users"].get(str(uid))
            if not rec:
                await event.reply("User not found.")
                return
            await event.reply(
                f"👤 <b>User <code>{uid}</code></b>\n"
                f"<blockquote>Name: {escape(rec.get('full_name', ''))} (@{escape(rec.get('username', ''))})\n"
                f"VIP: {uid in self.storage.data['vip']} • Banned: {uid in self.storage.data['banned']}\n"
                f"Downloads: {rec.get('downloads_today', 0)} today / {rec.get('downloads_total', 0)} total</blockquote>",
                parse_mode="html",
            )

        @self.client.on(events.NewMessage(pattern=r"^/(ban|unban|vip|unvip|allow|disallow)\s+(\d+)$"))
        async def cmd_user_flags(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            action = event.pattern_match.group(1)
            uid = int(event.pattern_match.group(2))
            mapping = {
                "ban": ("banned", True),
                "unban": ("banned", False),
                "vip": ("vip", True),
                "unvip": ("vip", False),
                "allow": ("allowed", True),
                "disallow": ("allowed", False),
            }
            bucket, add = mapping[action]
            items = set(self.storage.data[bucket])
            if add:
                items.add(uid)
            else:
                items.discard(uid)
            self.storage.data[bucket] = sorted(items)
            self.storage.save()
            await event.reply(f"✅ Updated <b>{action}</b> for <code>{uid}</code>.", parse_mode="html")

        @self.client.on(events.NewMessage(pattern=r"^/(maintenance|pause)(?:\s+(on|off))?$"))
        async def cmd_toggle_mode(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            key = "maintenance" if event.pattern_match.group(1) == "maintenance" else "paused"
            arg = (event.pattern_match.group(2) or "").lower()
            cur = bool(self.storage.data["settings"].get(key, False))
            new_val = not cur if not arg else (arg == "on")
            self.storage.data["settings"][key] = new_val
            self.storage.save()
            await event.reply(f"✅ <b>{key}</b> set to <code>{'ON' if new_val else 'OFF'}</code>.", parse_mode="html")

        @self.client.on(events.NewMessage(pattern=r"^/resetquota\s+(\S+)$"))
        async def cmd_resetquota(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            target = event.pattern_match.group(1).lower()
            if target == "all":
                for rec in self.storage.data["users"].values():
                    rec["downloads_today"] = 0
                self.storage.save()
                await event.reply("✅ Reset daily quota for all users.")
            elif target.isdigit() and target in self.storage.data["users"]:
                self.storage.data["users"][target]["downloads_today"] = 0
                self.storage.save()
                await event.reply(f"✅ Reset daily quota for <code>{target}</code>.", parse_mode="html")
            else:
                await event.reply("User ID not found.")

        @self.client.on(events.NewMessage(pattern=r"^/setforcesub\s+(.+)$"))
        async def cmd_setforcesub(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            val = event.pattern_match.group(1).strip()
            self.storage.data["settings"]["force_sub_channel"] = "" if val.lower() == "off" else val
            self.storage.save()
            await event.reply(f"✅ Force-sub channel set to: <code>{escape(self.storage.data['settings']['force_sub_channel'] or 'off')}</code>", parse_mode="html")

        @self.client.on(events.NewMessage(pattern=r"^/setlogchannel\s+(\S+)$"))
        async def cmd_setlogchannel(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            val = event.pattern_match.group(1).strip()
            if val.lower() == "off":
                self.storage.data["settings"]["log_channel_id"] = None
            elif val.lstrip("-").isdigit():
                self.storage.data["settings"]["log_channel_id"] = int(val)
            else:
                await event.reply("Provide a numeric channel ID or <code>off</code>.", parse_mode="html")
                return
            self.storage.save()
            await event.reply(f"✅ Log channel set to: <code>{self.storage.data['settings']['log_channel_id'] or 'off'}</code>", parse_mode="html")

        @self.client.on(events.NewMessage(pattern=r"^/cancelall(?:\s|$)"))
        async def cmd_cancelall(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            n = self.state.cancel_all()
            await event.reply(f"🛑 Cancelled {n} active job(s).")

        @self.client.on(events.NewMessage(pattern=re.compile(r"^/broadcast\s+(.+)$", re.DOTALL)))
        async def cmd_broadcast(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            body = event.pattern_match.group(1).strip()
            sent = failed = 0
            for uid_str in list(self.storage.data["users"].keys()):
                try:
                    await self.client.send_message(int(uid_str), body, parse_mode="html")
                    sent += 1
                    await asyncio.sleep(0.05)
                except Exception:
                    failed += 1
            await event.reply(f"📣 Broadcast complete: <b>{sent}</b> sent, <b>{failed}</b> failed.", parse_mode="html")

        @self.client.on(events.NewMessage(pattern=r"^/backup(?:\s|$)"))
        async def cmd_backup(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            raw = json.dumps(self.storage.data, ensure_ascii=False, indent=2).encode("utf-8")
            bio = io.BytesIO(raw)
            bio.name = f"pornhub_bot_backup_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json"
            await self.client.send_file(event.chat_id, bio, caption="💾 JSON state backup")

        @self.client.on(events.NewMessage(pattern=r"^/exportcsv(?:\s|$)"))
        async def cmd_exportcsv(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            bio = io.BytesIO(self.storage.export_users_csv())
            bio.name = f"pornhub_bot_users_{datetime.now(timezone.utc).strftime('%Y%m%d')}.csv"
            await self.client.send_file(event.chat_id, bio, caption="📊 Users CSV export")

        @self.client.on(events.NewMessage(pattern=r"^/vpn(?:\s|$)"))
        async def cmd_vpn(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            txt, btns = self._vpn_view()
            await event.reply(txt, parse_mode="html", buttons=btns)

        @self.client.on(events.NewMessage(pattern=r"^/setvpn(?:\s|$)"))
        async def cmd_setvpn(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            target_msg = event if event.document else await event.get_reply_message()
            if not target_msg or not target_msg.document:
                await event.reply(
                    "Reply to a Proton VPN <code>.ovpn</code> (OpenVPN) or <code>.conf</code> (WireGuard) file with <code>/setvpn</code>.",
                    parse_mode="html",
                )
                return
            fname = target_msg.file.name if target_msg.file and target_msg.file.name else "proton.conf"
            raw = await target_msg.download_media(bytes)
            if not raw:
                await event.reply("⚠️ Could not download the attached config file.")
                return
            try:
                if self.vpn.is_connected:
                    await self.vpn.disconnect()
                kind, _ = self.vpn.save_config(fname, raw)
            except Exception as exc:
                await event.reply(f"⚠️ {escape(str(exc))}", parse_mode="html")
                return
            txt, btns = self._vpn_view()
            await event.reply(f"✅ Saved Proton VPN ({kind}) config: <code>{escape(fname)}</code>\n\n" + txt, parse_mode="html", buttons=btns)

        @self.client.on(events.NewMessage(pattern=r"^/vpnauth\s+(\S+)\s+(\S+)$"))
        async def cmd_vpnauth(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            user, pwd = event.pattern_match.group(1), event.pattern_match.group(2)
            try:
                await event.delete()
            except Exception:
                pass
            try:
                self.vpn.save_auth(user, pwd)
            except Exception as exc:
                await event.respond(f"⚠️ {escape(str(exc))}", parse_mode="html")
                return
            txt, btns = self._vpn_view()
            await event.respond("✅ Proton OpenVPN credentials saved (<code>0600</code>). Your command message was deleted for privacy.\n\n" + txt, parse_mode="html", buttons=btns)

        @self.client.on(events.NewMessage(pattern=r"^/vpnconnect(?:\s|$)"))
        async def cmd_vpnconnect(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            status = await event.reply("🔌 <i>Connecting Proton VPN…</i>", parse_mode="html")
            ok, msg_txt = await self.vpn.connect()
            if ok and self.vpn.local_proxy_url:
                self.ph.set_proxy(self.vpn.local_proxy_url)
            ip = await self.vpn.check_public_ip() if ok else None
            txt, btns = self._vpn_view(public_ip=ip)
            prefix = f"{'✅' if ok else '⚠️'} {escape(msg_txt)}\n\n"
            await self._safe_edit(status, prefix + txt, buttons=btns)

        @self.client.on(events.NewMessage(pattern=r"^/vpndisconnect(?:\s|$)"))
        async def cmd_vpndisconnect(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            _, msg_txt = await self.vpn.disconnect()
            txt, btns = self._vpn_view()
            await event.reply(f"🔴 {escape(msg_txt)}\n\n" + txt, parse_mode="html", buttons=btns)

        @self.client.on(events.NewMessage(pattern=r"^/vpnip(?:\s|$)"))
        async def cmd_vpnip(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            ip = await self.vpn.check_public_ip()
            txt, btns = self._vpn_view(public_ip=ip)
            await event.reply(txt, parse_mode="html", buttons=btns)

        @self.client.on(events.NewMessage(pattern=r"^/proxy(?:\s|$)"))
        async def cmd_proxy(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            txt, btns = self._proxy_view()
            await event.reply(txt, parse_mode="html", buttons=btns)

        @self.client.on(events.NewMessage(pattern=r"^/setproxy\s+(\S+)$"))
        async def cmd_setproxy(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            val = event.pattern_match.group(1).strip()
            if val.lower() in {"off", "none", "clear"}:
                self.storage.data["settings"]["proxy_url"] = ""
                self.storage.save()
                self.ph.set_proxy(None)
                txt, btns = self._proxy_view()
                await event.reply("✅ Proxy disabled.\n\n" + txt, parse_mode="html", buttons=btns)
                return
            if not PROXY_LINE_RE.match(val):
                await event.reply(
                    "⚠️ Invalid proxy format. Use <code>http://ip:port</code> or <code>socks5://user:pass@host:port</code>.",
                    parse_mode="html",
                )
                return
            self.storage.data["settings"]["proxy_url"] = val
            self.storage.save()
            self.ph.set_proxy(val)
            txt, btns = self._proxy_view()
            await event.reply(f"✅ Active proxy set to <code>{escape(mask_proxy_url(val))}</code>.\n\n" + txt, parse_mode="html", buttons=btns)

        @self.client.on(events.NewMessage(pattern=r"^/loadproxies(?:\s+(\S+))?$"))
        async def cmd_loadproxies(event: events.NewMessage.Event) -> None:
            if not _admin_only(event.sender_id):
                return
            arg = (event.pattern_match.group(1) or "").strip()
            list_url = arg or self.storage.data["settings"].get("proxy_list_url", "").strip() or (self.cfg.proxy_list_url or "")
            if not list_url:
                await event.reply("Usage: <code>/loadproxies &lt;proxy_list_url&gt;</code>", parse_mode="html")
                return
            self.storage.data["settings"]["proxy_list_url"] = list_url
            self.storage.save()
            status = await event.reply("🔄 <i>Fetching and testing proxies from list…</i>", parse_mode="html")
            try:
                working = await self.proxy_pool.fetch_and_test(list_url)
            except Exception as exc:
                await self._safe_edit(status, f"⚠️ {escape(str(exc))}")
                return
            if not working:
                await self._safe_edit(status, "⚠️ No reachable proxies responded within timeout. Try again or use a private SOCKS5 proxy.")
                return
            best = self.proxy_pool.current()
            if best:
                self.storage.data["settings"]["proxy_url"] = best
                self.storage.save()
                self.ph.set_proxy(best)
            txt, btns = self._proxy_view()
            await self._safe_edit(status, f"✅ Found {len(working)} working proxy(s); activated fastest.\n\n" + txt, buttons=btns)


        # --- Direct URL Handler ---

        @self.client.on(events.NewMessage(func=lambda e: isinstance(getattr(e.message, "action", None), tl_types.MessageActionPaymentSentMe)))
        async def on_stars_payment(event: events.NewMessage.Event) -> None:
            self.storage.grant_vip_days(event.sender_id, 30)
            await event.reply("⭐ Payment received! <b>30 days of VIP</b> have been activated on your account.", parse_mode="html")

        @self.client.on(events.NewMessage(func=lambda e: not (e.raw_text or "").startswith("/")))
        async def on_url_or_admin_input(event: events.NewMessage.Event) -> None:
            if getattr(event.message, "action", None) is not None:
                return
            uid = event.sender_id
            pending = self.state.awaiting_input.get(uid) if uid else None
            if pending and self.storage.is_admin(uid):
                self.state.awaiting_input.pop(uid, None)
                if pending == "vpn_config":
                    if event.document:
                        fname = event.file.name if event.file and event.file.name else "vpn.conf"
                        raw = await event.download_media(bytes)
                    else:
                        txt_body = (event.raw_text or "").strip()
                        fname = "vpn.conf" if "[interface]" in txt_body.lower() else "vpn.ovpn"
                        raw = txt_body.encode("utf-8")
                    if not raw:
                        await event.reply("⚠️ Empty VPN configuration.")
                        return
                    try:
                        if self.vpn.is_connected:
                            await self.vpn.disconnect()
                        kind, _ = self.vpn.save_config(fname, raw)
                    except Exception as exc:
                        await event.reply(f"⚠️ {escape(str(exc))}", parse_mode="html")
                        return
                    txt, btns = self._vpn_view()
                    await event.reply(f"✅ Saved VPN ({kind}) config: <code>{escape(fname)}</code>\n\n" + txt, parse_mode="html", buttons=btns)
                    return

                if pending == "vpn_auth":
                    parts = (event.raw_text or "").strip().split(maxsplit=1)
                    try:
                        await event.delete()
                    except Exception:
                        pass
                    if len(parts) != 2:
                        await event.respond("⚠️ Send <code>username password</code> separated by a space.", parse_mode="html")
                        return
                    self.vpn.save_auth(parts[0], parts[1])
                    txt, btns = self._vpn_view()
                    await event.respond("✅ OpenVPN credentials saved (message deleted).\n\n" + txt, parse_mode="html", buttons=btns)
                    return

                if pending == "px_set":
                    val = (event.raw_text or "").strip()
                    if val.lower() in {"off", "none", "clear"}:
                        self.storage.data["settings"]["proxy_url"] = ""
                        self.storage.save()
                        self.ph.set_proxy(None)
                        txt, btns = self._proxy_view()
                        await event.reply("✅ Proxy disabled.\n\n" + txt, parse_mode="html", buttons=btns)
                        return
                    if not PROXY_LINE_RE.match(val):
                        await event.reply("⚠️ Invalid proxy format. Use <code>http://ip:port</code> or <code>socks5://user:pass@host:port</code>.", parse_mode="html")
                        return
                    self.storage.data["settings"]["proxy_url"] = val
                    self.storage.save()
                    self.ph.set_proxy(val)
                    txt, btns = self._proxy_view()
                    await event.reply(f"✅ Active proxy set to <code>{escape(mask_proxy_url(val))}</code>.\n\n" + txt, parse_mode="html", buttons=btns)
                    return

                if pending == "px_list":
                    val = (event.raw_text or "").strip()
                    if not val.startswith(("http://", "https://")):
                        await event.reply("⚠️ Please send a valid HTTP/HTTPS proxy list URL.")
                        return
                    self.storage.data["settings"]["proxy_list_url"] = val
                    self.storage.save()
                    txt, btns = self._proxy_view()
                    await event.reply("✅ Proxy list URL updated.\n\n" + txt, parse_mode="html", buttons=btns)
                    return

            raw_text = (event.raw_text or "").strip()
            col_url = extract_collection_url(raw_text)
            if col_url:
                if not await self._check_access(event, is_command=True):
                    return
                status = await event.reply("📂 <i>Loading collection…</i>", parse_mode="html")
                try:
                    title, hits = await self._with_proxy_retry(lambda: self.ph.fetch_collection(col_url, limit=self.cfg.max_fetch_results))
                except Exception as exc:
                    await self._safe_edit(status, f"⚠️ {escape(friendly_error(exc))}")
                    return
                if not hits:
                    await self._safe_edit(status, "No videos found in that collection.")
                    return
                rec = self.storage.get_user(event.sender_id)
                sid = self.state.put_search(title, hits)
                txt, btns = self._search_page_view(sid, 0, int(rec.get("page_size", self.cfg.page_size)), allow_batch=True)
                await self._safe_edit(status, txt, buttons=btns)
                return

            urls = extract_all_pornhub_urls(raw_text, limit=5)
            if urls:
                if not await self._check_access(event, is_command=False):
                    return
                for u in urls:
                    await self._present_video_card(event, u)
                return

            # In private chats, treat any plain text (actor, actress, category, keyword) as a search query
            if not getattr(event, "is_private", False):
                return
            if len(raw_text) < 2 or len(raw_text) > 100 or "http://" in raw_text.lower() or "https://" in raw_text.lower():
                return
            if not await self._check_access(event, is_command=True):
                return

            status = await event.reply(f"🔎 <i>Searching for</i> <b>{escape(raw_text)}</b>…", parse_mode="html")
            try:
                hits = await self._with_proxy_retry(lambda: self.ph.search(raw_text, limit=self.cfg.max_fetch_results))
            except Exception as exc:
                await self._safe_edit(status, f"⚠️ {escape(friendly_error(exc))}")
                return
            if not hits:
                await self._safe_edit(status, f"No results found for <b>{escape(raw_text)}</b>.")
                return
            rec = self.storage.get_user(event.sender_id)
            recent = [q for q in rec.get("recent_searches", []) if q != raw_text]
            recent.insert(0, raw_text)
            rec["recent_searches"] = recent[:10]
            self.storage.save()
            sid = self.state.put_search(raw_text, hits)
            txt, btns = self._search_page_view(sid, 0, int(rec.get("page_size", self.cfg.page_size)))
            await self._safe_edit(status, txt, buttons=btns)

        # --- Inline Query (@bot <query>) ---

        @self.client.on(events.InlineQuery)
        async def on_inline_query(event: events.InlineQuery.Event) -> None:
            uid = event.sender_id
            if not uid or not self.storage.is_allowed(uid):
                return
            if self.storage.data["settings"].get("maintenance") and not self.storage.is_admin(uid):
                return
            query = (event.text or "").strip()
            if len(query) < 2:
                return
            try:
                hits = await self.ph.search(query, limit=10)
            except Exception:
                return
            results = []
            for hit in hits:
                results.append(
                    event.builder.article(
                        title=hit.title[:80],
                        description=f"⏱ {hit.duration} • 👁 {hit.views}".strip(" •"),
                        text=hit.url,
                    )
                )
            await event.answer(results, cache_time=60)

        # --- Callback Queries ---

        @self.client.on(events.CallbackQuery)
        async def on_callback(event: events.CallbackQuery.Event) -> None:
            try:
                data = event.data.decode("utf-8", errors="ignore")
                if data == "buy:vip30":
                    await event.answer()
                    price = int(self.storage.data["settings"].get("star_price_30d", 100))
                    try:
                        invoice = tl_types.InputMediaInvoice(
                            title="VIP Membership (30 Days)",
                            description="Unlimited daily downloads & zero cooldowns.",
                            invoice=tl_types.Invoice(
                                currency="XTR",
                                prices=[tl_types.LabeledPrice(label="30-Day VIP", amount=price)],
                            ),
                            payload=b"vip_30d",
                            provider="",
                            provider_data=tl_types.DataJSON(data="{}"),
                        )
                        await self.client.send_file(event.chat_id, invoice)
                    except Exception as exc:
                        await event.respond(f"⚠️ Could not create Stars invoice: {escape(str(exc))}", parse_mode="html")
                    return

                if data == "close":
                    await event.answer()
                    try:
                        await event.delete()
                    except Exception:
                        pass
                    return

                if not await self._check_access(event, is_command=False):
                    return

                if data.startswith("nav:"):
                    section = data.split(":", 1)[1]
                    await event.answer()
                    rec = self.storage.get_user(event.sender_id)
                    back_row = [[Button.inline("⬅️ Home", data=b"nav:home"), Button.inline("✖ Close", data=b"close")]]
                    msg = await event.get_message()
                    if section == "home":
                        txt, btns = self._home_view(event.sender_id)
                        await self._safe_edit(msg, txt, buttons=btns)
                    elif section == "discover":
                        txt, btns = self._discover_view(event.sender_id)
                        await self._safe_edit(msg, txt, buttons=btns)
                    elif section == "settings":
                        txt, btns = self._settings_text_and_buttons(rec)
                        await self._safe_edit(msg, txt, buttons=btns)
                    elif section == "profile":
                        role = "Admin" if self.storage.is_admin(event.sender_id) else ("VIP" if self.storage.is_vip(event.sender_id) else "Standard")
                        stats = self.storage.data["stats"]
                        await self._safe_edit(
                            msg,
                            f"📊 <b>Profile &amp; Stats</b>\n<blockquote>"
                            f"🆔 <b>User ID:</b> <code>{event.sender_id}</code> ({role})\n"
                            f"⬇️ <b>Your Downloads:</b> {rec['downloads_today']} today / {rec['downloads_total']} total\n"
                            f"🌐 <b>Server Total:</b> {stats['total_downloads']} ({format_bytes(stats['total_bytes'])})\n"
                            f"💾 <b>Backend:</b> <code>{self.storage.mode}</code></blockquote>",
                            buttons=back_row,
                        )
                    elif section == "favs":
                        favs = rec.get("favorites", [])[:5]
                        if not favs:
                            await self._safe_edit(msg, "❤️ <b>Favorites</b>\n<blockquote>No favorites yet.</blockquote>", buttons=back_row)
                        else:
                            lines = ["❤️ <b>Favorites (Tap to open)</b>\n<blockquote>"]
                            pick_row = []
                            for idx, f in enumerate(favs, start=1):
                                lines.append(f"<b>{idx}.</b> {escape(f['title'][:60])}")
                                pick_row.append(Button.inline(str(idx), data=f"pick:{self.state.put_url(f['url'])}".encode()))
                            lines.append("</blockquote>")
                            btns = [pick_row, [Button.inline("🗑 Clear Favorites", data=b"clr:favs")], back_row[0]]
                            await self._safe_edit(msg, "\n".join(lines), buttons=btns)
                    elif section == "hist":
                        hist = rec.get("history", [])[:5]
                        if not hist:
                            await self._safe_edit(msg, "🕘 <b>Recent Downloads</b>\n<blockquote>No history yet.</blockquote>", buttons=back_row)
                        else:
                            lines = ["🕘 <b>Recent Downloads (Tap to reopen)</b>\n<blockquote>"]
                            pick_row = []
                            for idx, h in enumerate(hist, start=1):
                                lines.append(f"<b>{idx}.</b> {escape(h['title'][:55])} (<code>{escape(h.get('quality', ''))}</code>)")
                                pick_row.append(Button.inline(str(idx), data=f"pick:{self.state.put_url(h['url'])}".encode()))
                            lines.append("</blockquote>")
                            btns = [pick_row, [Button.inline("🗑 Clear History", data=b"clr:hist")], back_row[0]]
                            await self._safe_edit(msg, "\n".join(lines), buttons=btns)
                    elif section == "queue":
                        jobs = list(self.state.jobs.values())
                        body = "\n".join(f"• <code>{j.job_id}</code> [{escape(j.quality)}] — {escape(j.title[:50])}" for j in jobs[:10]) or "Queue is empty."
                        await self._safe_edit(msg, f"📋 <b>Active Queue ({len(jobs)}/{self.cfg.max_queue_size})</b>\n<blockquote>{body}</blockquote>", buttons=back_row)
                    elif section == "help":
                        await self._safe_edit(
                            msg,
                            "📖 <b>Quick Help</b>\n<blockquote>"
                            "• Paste any Pornhub video link to download up to 2 GB.\n"
                            "• <code>/search &lt;query&gt;</code> or inline <code>@BotUsername query</code>\n"
                            "• <code>/audio &lt;url&gt;</code> • <code>/clip &lt;start&gt; &lt;end&gt; &lt;url&gt;</code> • <code>/rename name | url</code>\n"
                            "• Reply to a photo with <code>/setthumb</code> for custom thumbnails.</blockquote>",
                            buttons=back_row,
                        )
                    elif section == "admin" and self.storage.is_admin(event.sender_id):
                        txt, btns = self._admin_view()
                        await self._safe_edit(msg, txt, buttons=btns)
                    elif section == "adm_users" and self.storage.is_admin(event.sender_id):
                        txt, btns = self._admin_users_view(0)
                        await self._safe_edit(msg, txt, buttons=btns)
                    elif section == "vpn" and self.storage.is_admin(event.sender_id):
                        txt, btns = self._vpn_view()
                        await self._safe_edit(msg, txt, buttons=btns)
                    elif section == "proxy" and self.storage.is_admin(event.sender_id):
                        txt, btns = self._proxy_view()
                        await self._safe_edit(msg, txt, buttons=btns)
                    return

                if data.startswith("px:"):
                    if not self.storage.is_admin(event.sender_id):
                        await event.answer("Admin only.", alert=True)
                        return
                    action = data.split(":", 1)[1]
                    msg = await event.get_message()
                    if action == "fetch":
                        list_url = self.storage.data["settings"].get("proxy_list_url", "").strip() or (self.cfg.proxy_list_url or "")
                        if not list_url:
                            await event.answer("Set a list URL first with /loadproxies <url>.", alert=True)
                            return
                        await event.answer("Fetching & testing proxies…")
                        await self._safe_edit(msg, "🔄 <i>Fetching and testing proxies…</i>")
                        try:
                            working = await self.proxy_pool.fetch_and_test_pornhub(list_url)
                        except Exception as exc:
                            txt, btns = self._proxy_view()
                            await self._safe_edit(msg, f"⚠️ {escape(str(exc))}\n\n" + txt, buttons=btns)
                            return
                        best = self.proxy_pool.current()
                        if best:
                            self.storage.data["settings"]["proxy_url"] = best
                            self.storage.save()
                            self.ph.set_proxy(best)
                        txt, btns = self._proxy_view()
                        await self._safe_edit(msg, f"✅ Tested pool: {len(working)} working proxy(s).\n\n" + txt, buttons=btns)
                    elif action == "next":
                        nxt = self.proxy_pool.next_proxy()
                        if not nxt:
                            await event.answer("No tested proxies in pool. Tap Fetch & Test List first.", alert=True)
                            return
                        self.storage.data["settings"]["proxy_url"] = nxt
                        self.storage.save()
                        self.ph.set_proxy(nxt)
                        await event.answer("Switched to next proxy.")
                        txt, btns = self._proxy_view()
                        await self._safe_edit(msg, txt, buttons=btns)
                    elif action == "prompt_set":
                        self.state.awaiting_input[event.sender_id] = "px_set"
                        await event.answer()
                        await self._safe_edit(
                            msg,
                            "➕ <b>Set Proxy URL</b>\n<blockquote>Send <code>http://ip:port</code>, <code>socks5://user:pass@host:port</code>, or <code>off</code>.</blockquote>",
                            buttons=[[Button.inline("❌ Cancel", data=b"px:cancel_input"), Button.inline("⬅️ Back", data=b"nav:proxy")]],
                        )
                    elif action == "prompt_list":
                        self.state.awaiting_input[event.sender_id] = "px_list"
                        await event.answer()
                        await self._safe_edit(
                            msg,
                            "🔗 <b>Set Proxy List URL</b>\n<blockquote>Send a ProxyScrape or plain-text proxy list URL (<code>https://...</code>).</blockquote>",
                            buttons=[[Button.inline("❌ Cancel", data=b"px:cancel_input"), Button.inline("⬅️ Back", data=b"nav:proxy")]],
                        )
                    elif action == "cancel_input":
                        self.state.awaiting_input.pop(event.sender_id, None)
                        await event.answer("Cancelled.")
                        txt, btns = self._proxy_view()
                        await self._safe_edit(msg, txt, buttons=btns)
                    elif action == "autorotate":
                        cur = bool(self.storage.data["settings"].get("auto_rotate_proxy", True))
                        self.storage.data["settings"]["auto_rotate_proxy"] = not cur
                        self.storage.save()
                        await event.answer(f"Auto-rotate {'enabled' if not cur else 'disabled'}.")
                        txt, btns = self._proxy_view()
                        await self._safe_edit(msg, txt, buttons=btns)
                    elif action == "off":
                        self.storage.data["settings"]["proxy_url"] = ""
                        self.storage.save()
                        self.ph.set_proxy(None)
                        await event.answer("Proxy disabled.")
                        txt, btns = self._proxy_view()
                        await self._safe_edit(msg, txt, buttons=btns)
                    return

                if data.startswith("vpn:"):
                    if not self.storage.is_admin(event.sender_id):
                        await event.answer("Admin only.", alert=True)
                        return
                    action = data.split(":", 1)[1]
                    msg = await event.get_message()
                    if action == "connect":
                        await event.answer("Connecting Proton VPN…")
                        await self._safe_edit(msg, "🔌 <i>Connecting Proton VPN…</i>")
                        ok, info = await self.vpn.connect()
                        if ok and self.vpn.local_proxy_url:
                            self.ph.set_proxy(self.vpn.local_proxy_url)
                        ip = await self.vpn.check_public_ip() if ok else None
                        txt, btns = self._vpn_view(public_ip=ip)
                        await self._safe_edit(msg, f"{'✅' if ok else '⚠️'} {escape(info)}\n\n" + txt, buttons=btns)
                    elif action == "disconnect":
                        await event.answer("Disconnecting…")
                        was_local = bool(self.vpn.local_proxy_url)
                        _, info = await self.vpn.disconnect()
                        if was_local:
                            self.ph.set_proxy(self.storage.data["settings"].get("proxy_url") or None)
                        txt, btns = self._vpn_view()
                        await self._safe_edit(msg, f"🔴 {escape(info)}\n\n" + txt, buttons=btns)
                    elif action == "ip":
                        await event.answer("Checking outbound IP…")
                        ip = await self.vpn.check_public_ip()
                        txt, btns = self._vpn_view(public_ip=ip)
                        await self._safe_edit(msg, txt, buttons=btns)
                    elif action == "prompt_upload":
                        self.state.awaiting_input[event.sender_id] = "vpn_config"
                        await event.answer()
                        await self._safe_edit(
                            msg,
                            "📤 <b>Upload or Paste VPN Config</b>\n"
                            "<blockquote>Send any <code>.conf</code> (WireGuard) or <code>.ovpn</code> (OpenVPN) file in this chat, "
                            "or paste the config text directly.</blockquote>",
                            buttons=[[Button.inline("❌ Cancel", data=b"vpn:cancel_input"), Button.inline("⬅️ Back", data=b"nav:vpn")]],
                        )
                    elif action == "prompt_auth":
                        self.state.awaiting_input[event.sender_id] = "vpn_auth"
                        await event.answer()
                        await self._safe_edit(
                            msg,
                            "🔑 <b>Set OpenVPN Credentials</b>\n"
                            "<blockquote>Send <code>username password</code> in one message (auto-deleted for privacy).</blockquote>",
                            buttons=[[Button.inline("❌ Cancel", data=b"vpn:cancel_input"), Button.inline("⬅️ Back", data=b"nav:vpn")]],
                        )
                    elif action == "cancel_input":
                        self.state.awaiting_input.pop(event.sender_id, None)
                        await event.answer("Cancelled.")
                        txt, btns = self._vpn_view()
                        await self._safe_edit(msg, txt, buttons=btns)
                    elif action == "autoconnect":
                        cur = bool(self.storage.data["settings"].get("vpn_autoconnect", False))
                        self.storage.data["settings"]["vpn_autoconnect"] = not cur
                        self.storage.save()
                        await event.answer(f"Boot auto-connect {'ON' if not cur else 'OFF'}.")
                        txt, btns = self._vpn_view()
                        await self._safe_edit(msg, txt, buttons=btns)
                    elif action == "clear":
                        await self.vpn.clear_config()
                        await event.answer("VPN config cleared.")
                        txt, btns = self._vpn_view()
                        await self._safe_edit(msg, txt, buttons=btns)
                    return

                if data.startswith("qcat:"):
                    query = data.split(":", 1)[1].strip()
                    await event.answer(f"Searching {query}…")
                    msg = await event.get_message()
                    await self._safe_edit(msg, f"🔎 <i>Searching for</i> <b>{escape(query)}</b>…")
                    try:
                        hits = await self._with_proxy_retry(lambda: self.ph.search(query, limit=self.cfg.max_fetch_results))
                    except Exception as exc:
                        await self._safe_edit(msg, f"⚠️ {escape(friendly_error(exc))}", buttons=[[Button.inline("⬅️ Back", data=b"nav:discover")]])
                        return
                    if not hits:
                        await self._safe_edit(msg, f"No results found for <b>{escape(query)}</b>.", buttons=[[Button.inline("⬅️ Back", data=b"nav:discover")]])
                        return
                    rec = self.storage.get_user(event.sender_id)
                    sid = self.state.put_search(query, hits)
                    txt, btns = self._search_page_view(sid, 0, int(rec.get("page_size", self.cfg.page_size)))
                    await self._safe_edit(msg, txt, buttons=btns)
                    return

                if data.startswith("adm:"):
                    if not self.storage.is_admin(event.sender_id):
                        await event.answer("Admin only.", alert=True)
                        return
                    action = data.split(":", 1)[1]
                    msg = await event.get_message()
                    if action == "maint":
                        self.storage.data["settings"]["maintenance"] = not self.storage.data["settings"].get("maintenance", False)
                        self.storage.save()
                        await event.answer("Maintenance toggled.")
                        txt, btns = self._admin_view()
                        await self._safe_edit(msg, txt, buttons=btns)
                    elif action == "pause":
                        self.storage.data["settings"]["paused"] = not self.storage.data["settings"].get("paused", False)
                        self.storage.save()
                        await event.answer("Pause mode toggled.")
                        txt, btns = self._admin_view()
                        await self._safe_edit(msg, txt, buttons=btns)
                    elif action == "cancelall":
                        n = self.state.cancel_all()
                        await event.answer(f"Cancelled {n} job(s).", alert=True)
                        txt, btns = self._admin_view()
                        await self._safe_edit(msg, txt, buttons=btns)
                    elif action == "backup":
                        await event.answer("Sending JSON backup…")
                        raw = json.dumps(self.storage.data, ensure_ascii=False, indent=2).encode("utf-8")
                        bio = io.BytesIO(raw)
                        bio.name = f"pornhub_bot_backup_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.json"
                        await self.client.send_file(event.chat_id, bio, caption="💾 JSON state backup")
                    elif action == "clrcache":
                        count = len(self.storage.data.get("media_cache", {}))
                        self.storage.data["media_cache"] = {}
                        self.storage.save()
                        await event.answer(f"Cleared {count} cached file(s).", alert=True)
                        txt, btns = self._admin_view()
                        await self._safe_edit(msg, txt, buttons=btns)
                    elif action == "csv":
                        await event.answer("Sending CSV export…")
                        bio = io.BytesIO(self.storage.export_users_csv())
                        bio.name = f"pornhub_bot_users_{datetime.now(timezone.utc).strftime('%Y%m%d')}.csv"
                        await self.client.send_file(event.chat_id, bio, caption="📊 Users CSV export")
                    return

                if data.startswith("sp:"):
                    parts = data.split(":")
                    sid, page_s = parts[1], parts[2]
                    sort_by = parts[3] if len(parts) > 3 else "def"
                    dur_filter = parts[4] if len(parts) > 4 else "all"
                    rec = self.storage.get_user(event.sender_id)
                    txt, btns = self._search_page_view(sid, int(page_s), int(rec.get("page_size", self.cfg.page_size)), sort_by=sort_by, dur_filter=dur_filter)
                    await event.answer()
                    await self._safe_edit(await event.get_message(), txt, buttons=btns)
                    return

                if data.startswith("sf:"):
                    parts = data.split(":")
                    sid, sort_by = parts[1], parts[2]
                    dur_filter = parts[3] if len(parts) > 3 else "all"
                    rec = self.storage.get_user(event.sender_id)
                    txt, btns = self._search_page_view(sid, 0, int(rec.get("page_size", self.cfg.page_size)), sort_by=sort_by, dur_filter=dur_filter)
                    await event.answer(f"Sorted: {sort_by}")
                    await self._safe_edit(await event.get_message(), txt, buttons=btns)
                    return

                if data.startswith("sd:"):
                    parts = data.split(":")
                    sid, dur_filter = parts[1], parts[2]
                    sort_by = parts[3] if len(parts) > 3 else "def"
                    rec = self.storage.get_user(event.sender_id)
                    txt, btns = self._search_page_view(sid, 0, int(rec.get("page_size", self.cfg.page_size)), sort_by=sort_by, dur_filter=dur_filter)
                    await event.answer(f"Filter: {dur_filter}")
                    await self._safe_edit(await event.get_message(), txt, buttons=btns)
                    return

                if data.startswith("rel:"):
                    tok = data.split(":", 1)[1]
                    url = self.state.get_url(tok)
                    if not url:
                        await event.answer("Link expired. Send the URL again.", alert=True)
                        return
                    await event.answer("Finding related videos…")
                    status = await event.respond("🔗 <i>Finding related videos…</i>", parse_mode="html")
                    try:
                        title, hits = await self._with_proxy_retry(lambda: self.ph.get_related_videos(url, limit=self.cfg.max_fetch_results))
                    except Exception as exc:
                        await self._safe_edit(status, f"⚠️ {escape(friendly_error(exc))}")
                        return
                    if not hits:
                        await self._safe_edit(status, "No related videos found.")
                        return
                    rec = self.storage.get_user(event.sender_id)
                    sid = self.state.put_search(title, hits)
                    txt, btns = self._search_page_view(sid, 0, int(rec.get("page_size", self.cfg.page_size)), dur_filter=str(rec.get("default_dur_filter", "all")))
                    await self._safe_edit(status, txt, buttons=btns)
                    return

                if data.startswith("prev:") or data.startswith("grid:"):
                    kind_cb, tok = data.split(":", 1)
                    url = self.state.get_url(tok)
                    if not url:
                        await event.answer("Link expired. Send the URL again.", alert=True)
                        return
                    await event.answer("Generating preview…" if kind_cb == "prev" else "Generating 3x3 grid…")
                    status = await event.respond("🎞 <i>Preparing preview…</i>", parse_mode="html")
                    base_dir = self.cfg.download_dir or Path(tempfile.gettempdir())
                    work_dir = base_dir / f"phdl_prev_{secrets.token_hex(4)}"
                    work_dir.mkdir(parents=True, exist_ok=True)
                    try:
                        meta = await self._with_proxy_retry(lambda: self.ph.get_metadata(url))
                        vid_path = await self._with_proxy_retry(
                            lambda: self.ph.download(meta.raw_video, work_dir, quality="worst", remux=True)
                        )
                        if kind_cb == "prev":
                            out_p = await generate_preview_clip(vid_path, work_dir / "preview.mp4", self.cfg.ffmpeg_path)
                            probe = await probe_video(out_p)
                            await self.client.send_file(
                                event.chat_id,
                                file=str(out_p),
                                caption=f"🎞 <b>5s Preview:</b> {escape(meta.title[:70])}",
                                parse_mode="html",
                                attributes=[DocumentAttributeVideo(duration=probe.duration or 5, w=probe.width or 480, h=probe.height or 270, supports_streaming=True)],
                                supports_streaming=True,
                            )
                        else:
                            out_p = await generate_contact_sheet(vid_path, work_dir / "grid.jpg", self.cfg.ffmpeg_path)
                            await self.client.send_file(
                                event.chat_id,
                                file=str(out_p),
                                caption=f"🖼 <b>3×3 Contact Sheet:</b> {escape(meta.title[:70])}",
                                parse_mode="html",
                            )
                        try:
                            await status.delete()
                        except Exception:
                            pass
                    except Exception as exc:
                        await self._safe_edit(status, f"⚠️ {escape(friendly_error(exc))}")
                    finally:
                        shutil.rmtree(work_dir, ignore_errors=True)
                    return

                if data.startswith("fol:"):
                    tok = data.split(":", 1)[1]
                    url = self.state.get_url(tok)
                    cached = self.ph.cache.get(url) if url else None
                    author = cached.author if cached and cached.author != "Unknown" else None
                    if not author:
                        await event.answer("Creator unavailable for this video.", alert=True)
                        return
                    rec = self.storage.get_user(event.sender_id)
                    wl = list(rec.get("watchlist", []))
                    if any(w.get("query", "").lower() == author.lower() for w in wl):
                        await event.answer(f"Already following {author}.")
                        return
                    wl.append({"name": author[:50], "query": author[:60], "last_url": url or ""})
                    rec["watchlist"] = wl[:15]
                    self.storage.save()
                    await event.answer(f"⭐ Following {author}!")
                    return

                if data.startswith("colb:"):
                    sid = data.split(":", 1)[1]
                    sess = self.state.get_search(sid)
                    if not sess:
                        await event.answer("Collection expired.", alert=True)
                        return
                    _, hits = sess
                    rec = self.storage.get_user(event.sender_id)
                    q = rec["default_quality"] if rec["default_quality"] != "ask" else "720p"
                    await event.answer("Queueing top 5 videos…")
                    for hit in hits[:5]:
                        st = await event.respond(f"⏳ <i>Queued</i> {escape(hit.title[:55])} (<code>{escape(q)}</code>)…", parse_mode="html")
                        await self._enqueue_job(st, event.sender_id, event.chat_id, hit.url, quality=q)
                    return

                if data.startswith("cre:"):
                    tok = data.split(":", 1)[1]
                    url = self.state.get_url(tok)
                    cached = self.ph.cache.get(url) if url else None
                    author = cached.author if cached and cached.author != "Unknown" else None
                    if not author:
                        await event.answer("Creator info unavailable for this video.", alert=True)
                        return
                    await event.answer(f"Searching {author}…")
                    status = await event.respond(f"👤 <i>Searching videos by</i> <b>{escape(author)}</b>…", parse_mode="html")
                    try:
                        hits = await self._with_proxy_retry(lambda: self.ph.search(author, limit=self.cfg.max_fetch_results))
                    except Exception as exc:
                        await self._safe_edit(status, f"⚠️ {escape(friendly_error(exc))}")
                        return
                    if not hits:
                        await self._safe_edit(status, f"No videos found for <b>{escape(author)}</b>.")
                        return
                    rec = self.storage.get_user(event.sender_id)
                    sid = self.state.put_search(author, hits)
                    txt, btns = self._search_page_view(sid, 0, int(rec.get("page_size", self.cfg.page_size)))
                    await self._safe_edit(status, txt, buttons=btns)
                    return

                if data.startswith("clr:"):
                    target = data.split(":", 1)[1]
                    rec = self.storage.get_user(event.sender_id)
                    if target == "favs":
                        rec["favorites"] = []
                        await event.answer("Favorites cleared.")
                    elif target == "hist":
                        rec["history"] = []
                        await event.answer("History cleared.")
                    self.storage.save()
                    await self._safe_edit(await event.get_message(), "🗑 Cleared.", buttons=[[Button.inline("⬅️ Home", data=b"nav:home"), Button.inline("✖ Close", data=b"close")]])
                    return

                if data.startswith("admu:"):
                    if not self.storage.is_admin(event.sender_id):
                        await event.answer("Admin only.", alert=True)
                        return
                    parts = data.split(":")
                    act = parts[1]
                    msg = await event.get_message()
                    if act == "page":
                        txt, btns = self._admin_users_view(int(parts[2]))
                        await event.answer()
                        await self._safe_edit(msg, txt, buttons=btns)
                        return
                    uid, pg = int(parts[2]), int(parts[3])
                    if act == "vip":
                        s = set(self.storage.data["vip"])
                        s.discard(uid) if uid in s else s.add(uid)
                        self.storage.data["vip"] = sorted(s)
                        self.storage.save()
                        await event.answer("VIP updated.")
                    elif act == "ban":
                        s = set(self.storage.data["banned"])
                        s.discard(uid) if uid in s else s.add(uid)
                        self.storage.data["banned"] = sorted(s)
                        self.storage.save()
                        await event.answer("Ban status updated.")
                    elif act == "rst":
                        if str(uid) in self.storage.data["users"]:
                            self.storage.data["users"][str(uid)]["downloads_today"] = 0
                            self.storage.save()
                        await event.answer("Daily quota reset.")
                    txt, btns = self._admin_users_view(pg)
                    await self._safe_edit(msg, txt, buttons=btns)
                    return

                if data.startswith("pick:"):
                    tok = data.split(":", 1)[1]
                    url = self.state.get_url(tok)
                    if not url:
                        await event.answer("Link expired. Search again.", alert=True)
                        return
                    await event.answer("Loading video…")
                    await self._present_video_card(event, url)
                    return

                if data.startswith("dl:"):
                    _, tok, quality = data.split(":", 2)
                    url = self.state.get_url(tok)
                    if not url:
                        await event.answer("Link expired. Send the URL again.", alert=True)
                        return
                    await event.answer(f"Queued {quality} download…")
                    status = await event.respond(f"⏳ <i>Preparing</i> <code>{escape(quality)}</code> <i>download…</i>", parse_mode="html")
                    await self._enqueue_job(status, event.sender_id, event.chat_id, url, quality=quality)
                    return

                if data.startswith("aud:"):
                    tok = data.split(":", 1)[1]
                    url = self.state.get_url(tok)
                    if not url:
                        await event.answer("Link expired. Send the URL again.", alert=True)
                        return
                    await event.answer("Queued MP3 extraction…")
                    status = await event.respond("⏳ <i>Preparing MP3 audio extraction…</i>", parse_mode="html")
                    await self._enqueue_job(status, event.sender_id, event.chat_id, url, quality="worst", mode="audio")
                    return

                if data.startswith("fav:"):
                    tok = data.split(":", 1)[1]
                    url = self.state.get_url(tok)
                    if not url:
                        await event.answer("Link expired.", alert=True)
                        return
                    rec = self.storage.get_user(event.sender_id)
                    favs = list(rec.get("favorites", []))
                    existing = [f for f in favs if f.get("url") == url]
                    now_fav = not bool(existing)
                    if existing:
                        favs = [f for f in favs if f.get("url") != url]
                        rec["favorites"] = favs
                        self.storage.save()
                        await event.answer("Removed from favorites.")
                    else:
                        cached = self.ph.cache.get(url)
                        favs.insert(0, {"url": url, "title": cached.title if cached else url})
                        rec["favorites"] = favs[:30]
                        self.storage.save()
                        await event.answer("Saved to favorites ❤️")
                    cached = self.ph.cache.get(url)
                    try:
                        await event.edit(buttons=self._quality_buttons(tok, cached.qualities if cached else [], is_fav=now_fav))
                    except Exception:
                        pass
                    return

                if data.startswith("cancel:"):
                    job_id = data.split(":", 1)[1]
                    job = self.state.jobs.get(job_id)
                    if not job:
                        await event.answer("Job already finished.", alert=True)
                        return
                    if job.user_id != event.sender_id and not self.storage.is_admin(event.sender_id):
                        await event.answer("Only the requester or an admin can cancel this.", alert=True)
                        return
                    self.state.cancel_job(job_id)
                    await event.answer("Cancellation requested.")
                    return

                if data.startswith("set:"):
                    rec = self.storage.get_user(event.sender_id)
                    parts = data.split(":")
                    if parts[1] == "q" and len(parts) == 3:
                        rec["default_quality"] = parts[2]
                    elif parts[1] == "auto":
                        rec["auto_download"] = not rec.get("auto_download", False)
                    elif parts[1] == "doc":
                        rec["send_as_document"] = not rec.get("send_as_document", False)
                    elif parts[1] == "spoiler":
                        rec["use_spoiler"] = not rec.get("use_spoiler", False)
                    elif parts[1] == "thumb":
                        rec["attach_thumbnail"] = not rec.get("attach_thumbnail", True)
                    elif parts[1] == "remux":
                        rec["remux_mp4"] = not rec.get("remux_mp4", True)
                    elif parts[1] == "dur":
                        dmodes = ["all", "short", "med", "long"]
                        cur = str(rec.get("default_dur_filter", "all"))
                        rec["default_dur_filter"] = dmodes[(dmodes.index(cur) + 1) % len(dmodes)] if cur in dmodes else "all"
                    elif parts[1] == "cap":
                        modes = ["full", "minimal", "none"]
                        cur = str(rec.get("caption_mode", "full"))
                        rec["caption_mode"] = modes[(modes.index(cur) + 1) % len(modes)] if cur in modes else "full"
                    elif parts[1] == "page":
                        cycle = [5, 8, 10]
                        cur = int(rec.get("page_size", 5))
                        rec["page_size"] = cycle[(cycle.index(cur) + 1) % len(cycle)] if cur in cycle else 5
                    self.storage.save()
                    await event.answer("Settings updated.")
                    txt, btns = self._settings_text_and_buttons(rec)
                    await self._safe_edit(await event.get_message(), txt, buttons=btns)

            except Exception as cb_exc:
                logger.exception("Unhandled callback error for %s", event.data)
                try:
                    await event.answer(f"⚠️ {str(cb_exc)[:170]}", alert=True)
                except Exception:
                    pass

    async def _resolve_startup_tg_proxy(self) -> str | None:
        if self.cfg.tg_proxy:
            return self.cfg.tg_proxy
        if not self.cfg.tg_auto_proxy:
            return None
        if await can_reach_telegram(timeout_sec=3.5):
            return None

        logger.warning("Direct connection to Telegram timed out; resolving proxy fallback...")
        if self.cfg.proxy_url:
            return self.cfg.proxy_url

        list_url = self.storage.data["settings"].get("proxy_list_url", "").strip() or (self.cfg.proxy_list_url or "")
        if not list_url:
            return None

        try:
            logger.info("Fetching & testing proxies against api.telegram.org from PROXY_LIST_URL...")
            working = await self.proxy_pool.fetch_and_test(
                list_url,
                max_probe=25,
                timeout_sec=4.5,
                test_url="https://api.telegram.org",
            )
            if working:
                best = working[0]
                self.ph.set_proxy(best)
                self.storage.data["settings"]["proxy_url"] = best
                self.storage.save()
                logger.info("Auto-selected working proxy: %s (%d available)", mask_proxy_url(best), len(working))
                return best
            logger.warning("No proxies in PROXY_LIST_URL reached api.telegram.org.")
        except Exception as exc:
            logger.warning("Auto-proxy lookup failed: %s", exc)
        return None
    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        loop.set_default_executor(ThreadPoolExecutor(max_workers=self.cfg.io_thread_workers))
        if self.storage.data["settings"].get("vpn_autoconnect", False) and self.vpn.config_path:
            ok, msg_txt = await self.vpn.connect()
            logger.info("Boot VPN auto-connect: %s", msg_txt)
            if ok and self.vpn.local_proxy_url:
                self.ph.set_proxy(self.vpn.local_proxy_url)
        tg_proxy_url = await self._resolve_startup_tg_proxy()
        candidates: list[str | None] = [tg_proxy_url]
        if self.proxy_pool.working:
            for p in self.proxy_pool.working[1:4]:
                if p not in candidates:
                    candidates.append(p)

        # Clean stale phdl_* temp folders older than 2 hours
        base_tmp = self.cfg.download_dir or Path(tempfile.gettempdir())
        cutoff = time.time() - 7200
        for stale in base_tmp.glob("phdl_*"):
            try:
                if stale.is_dir() and stale.stat().st_mtime < cutoff:
                    shutil.rmtree(stale, ignore_errors=True)
            except Exception:
                pass
        health_srv = await start_health_server(self.cfg.health_port)
        last_exc: Exception | None = None
        for idx, candidate in enumerate(candidates):
            self.client = None
            self._init_async_resources(tg_proxy_url=candidate)
            self.register_handlers()
            try:
                await self.client.start(bot_token=self.cfg.bot_token)
                if candidate:
                    self.ph.set_proxy(candidate)
                last_exc = None
                break
            except Exception as exc:
                last_exc = exc
                logger.warning(
                    "Telethon startup attempt %d/%d failed (%s).",
                    idx + 1,
                    len(candidates),
                    exc,
                )
                try:
                    await self.client.disconnect()
                except Exception:
                    pass
        if last_exc is not None:
            await self.vpn.disconnect()
            if health_srv:
                health_srv.close()
                await health_srv.wait_closed()
            raise last_exc
        me = await self.client.get_me()
        await self._register_bot_commands()
        logger.info("Bot started as @%s (storage=%s, upload_workers=%d)", me.username, self.storage.mode, self.cfg.upload_workers)
        watchdog_task = asyncio.create_task(self._background_watchdog(), name="bg-watchdog")
        watchlist_task = asyncio.create_task(self._background_watchlist(), name="bg-watchlist")
        try:
            await self.client.run_until_disconnected()
        finally:
            watchdog_task.cancel()
            watchlist_task.cancel()
            self.state.cancel_all()
            await self.vpn.disconnect()
            close_fn = getattr(self.ph._client, "close", None) or getattr(self.ph._client, "aclose", None)
            if callable(close_fn):
                res = close_fn()
                if inspect.isawaitable(res):
                    await res
            if health_srv:
                health_srv.close()
                await health_srv.wait_closed()


def main() -> None:
    cfg = Config.from_env()
    app = PornhubBotApp(cfg)
    asyncio.run(app.run())


if __name__ == "__main__":
    main()
