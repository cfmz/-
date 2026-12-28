import asyncio
import logging
import os
import random
import re
import signal
import sqlite3
import time
from urllib.parse import urlparse, parse_qs, urlencode

import aiohttp
import asyncpg
from aiohttp import web
from aiogram import Bot, Dispatcher, Router, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import Message, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton
from telethon import TelegramClient, utils
from telethon.sessions import StringSession
from telethon.errors import (
    FloodWaitError,
    SlowModeWaitError,
    ChatWriteForbiddenError,
    ChatGuestSendForbiddenError,
    MsgIdInvalidError,
    SessionPasswordNeededError,
    PhoneCodeInvalidError,
    PhoneCodeExpiredError,
    PasswordHashInvalidError,
)
from telethon.tl.functions.messages import (
    GetMessageReactionsListRequest,
    GetDiscussionMessageRequest,
)
from telethon.tl.functions.contacts import ResolveUsernameRequest
from telethon.tl.types import ReactionEmoji

# ==================== ВСЕ ПЕРЕМЕННЫЕ ВШИТЫ СЮДА ====================
API_ID = 22376342
API_HASH = "f623dc4ae2b015463cfde7874ab0f270"
BOT_TOKEN = "8971902651:AAHv9GtprFV1CFSuaVpcAXO8btP1NMoCvoU"
NEON_API_KEY = "napi_wb45l985wazne9yrjd626vioy5ju86tj3dito8c67tupcqmxtff3t63nta3mgwww"

TARGET_CHANNEL = "nixoryabuse"
MODERATOR_BOT = "nixorymoder_bot"
OWNER_ID = 7113397602
INTERVAL_MINUTES = 480
MAX_DAILY_COMMENTS = 3
INITIAL_REPUTATION = 13
INITIAL_SESSION_STRING = ""

PORT = int(os.getenv("PORT", "8080"))
RENDER_EXTERNAL_URL = os.getenv("RENDER_EXTERNAL_URL", "").strip().rstrip("/")
DATABASE_URL_ENV = os.getenv("DATABASE_URL", "").strip()

COMMENTS_POOL = [
    "Отличный пост, спасибо за информацию",
    "Очень полезная новость, продолжайте радовать",
    "Интересно, спасибо за подробности",
    "Классный материал, ждём новых публикаций",
    "Благодарю за пост, всё чётко и по делу",
    "Хорошая подборка, спасибо большое",
    "Актуально и познавательно, спасибо за труд",
    "Отличные новости, так держать дальше",
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("repbot")


def parse_dot_code(raw: str) -> str | None:
    if not raw:
        return None
    s = raw.strip().replace(" ", "")
    if not re.match(r"^\d(?:\.\d){3,7}$", s):
        return None
    digits = s.replace(".", "")
    if not (4 <= len(digits) <= 8):
        return None
    return digits


async def resolve_database_url() -> str:
    if DATABASE_URL_ENV:
        return DATABASE_URL_ENV
    if not NEON_API_KEY:
        return ""
    try:
        headers = {
            "Authorization": f"Bearer {NEON_API_KEY}",
            "Content-Type": "application/json",
        }
        async with aiohttp.ClientSession() as s:
            async with s.get("https://console.neon.tech/api/v2/projects", headers=headers) as r:
                if r.status != 200:
                    logger.warning("Neon projects list failed: %s", r.status)
                    return ""
                data = await r.json()
            projects = data.get("projects") or []
            proj = next((p for p in projects if p.get("name") == "repbot"), None)
            if proj is None and projects:
                proj = projects[0]
            if proj is None:
                body = {"project": {"name": "repbot"}}
                async with s.post("https://console.neon.tech/api/v2/projects", headers=headers, json=body) as r:
                    if r.status not in (200, 201):
                        logger.warning("Neon project create failed: %s %s", r.status, await r.text())
                        return ""
                    created = await r.json()
                    proj = created.get("project")
                    await asyncio.sleep(6)
            if not proj:
                return ""
            pid = proj["id"]
            for _ in range(15):
                url = (
                    f"https://console.neon.tech/api/v2/projects/{pid}/connection_uri"
                    "?pooled=true&database_name=neondb&role_name=neondb_owner"
                )
                async with s.get(url, headers=headers) as r:
                    if r.status == 200:
                        j = await r.json()
                        uri = j.get("uri")
                        if uri:
                            logger.info("Neon DATABASE_URL получен автоматически")
                            return uri
                await asyncio.sleep(3)
    except Exception as e:
        logger.warning("Ошибка автополучения Neon URL: %s", e)
    return ""


def _normalize_pg_url(url: str) -> str:
    p = urlparse(url)
    q = parse_qs(p.query)
    q.pop("sslmode", None)
    q.pop("channel_binding", None)
    return p._replace(query=urlencode(q, doseq=True)).geturl()


def _sql_to_pg(sql: str) -> str:
    idx = 0

    def repl(_m):
        nonlocal idx
        idx += 1
        return f"${idx}"

    return re.sub(r"\?", repl, sql)


class DB:
    def __init__(self) -> None:
        self.use_pg = False
        self.pool: asyncpg.Pool | None = None
        self.sqlite: sqlite3.Connection | None = None
        self._sqlite_lock = asyncio.Lock()

    async def connect(self) -> None:
        url = await resolve_database_url()
        if url:
            try:
                self.pool = await asyncpg.create_pool(
                    dsn=_normalize_pg_url(url),
                    min_size=1,
                    max_size=8,
                    ssl="require",
                    command_timeout=60,
                )
                async with self.pool.acquire() as conn:
                    await conn.fetchval("SELECT 1")
                self.use_pg = True
                logger.info("БД: подключено к Neon PostgreSQL")
                return
            except Exception as e:
                logger.warning("Не удалось подключиться к Neon (%s), падаю на SQLite", e)
                if self.pool:
                    await self.pool.close()
                    self.pool = None

        self.sqlite = sqlite3.connect("bot.db", check_same_thread=False)
        self.sqlite.row_factory = sqlite3.Row
        self.use_pg = False
        logger.info("БД: используется локальный SQLite bot.db")

    async def close(self) -> None:
        if self.pool:
            await self.pool.close()
            self.pool = None
        if self.sqlite:
            self.sqlite.close()
            self.sqlite = None

    async def execute(self, sql: str, *args) -> None:
        if self.use_pg:
            async with self.pool.acquire() as conn:
                await conn.execute(_sql_to_pg(sql), *args)
        else:
            async with self._sqlite_lock:
                await asyncio.to_thread(self._sqlite_exec, sql, args)

    def _sqlite_exec(self, sql: str, args) -> None:
        with self.sqlite:
            self.sqlite.execute(sql, args)

    async def fetchval(self, sql: str, *args):
        if self.use_pg:
            async with self.pool.acquire() as conn:
                return await conn.fetchval(_sql_to_pg(sql), *args)
        async with self._sqlite_lock:
            return await asyncio.to_thread(self._sqlite_fetchval, sql, args)

    def _sqlite_fetchval(self, sql: str, args):
        cur = self.sqlite.execute(sql, args)
        row = cur.fetchone()
        return row[0] if row else None

    async def fetch(self, sql: str, *args) -> list[dict]:
        if self.use_pg:
            async with self.pool.acquire() as conn:
                rows = await conn.fetch(_sql_to_pg(sql), *args)
                return [dict(r) for r in rows]
        async with self._sqlite_lock:
            return await asyncio.to_thread(self._sqlite_fetch, sql, args)

    def _sqlite_fetch(self, sql: str, args) -> list[dict]:
        cur = self.sqlite.execute(sql, args)
        return [dict(r) for r in cur.fetchall()]

    async def fetchrow(self, sql: str, *args) -> dict | None:
        if self.use_pg:
            async with self.pool.acquire() as conn:
                r = await conn.fetchrow(_sql_to_pg(sql), *args)
                return dict(r) if r else None
        async with self._sqlite_lock:
            return await asyncio.to_thread(self._sqlite_fetchrow, sql, args)

    def _sqlite_fetchrow(self, sql: str, args) -> dict | None:
        cur = self.sqlite.execute(sql, args)
        r = cur.fetchone()
        return dict(r) if r else None


db = DB()


async def init_db() -> None:
    await db.connect()
    auto = "SERIAL PRIMARY KEY" if db.use_pg else "INTEGER PRIMARY KEY AUTOINCREMENT"
    await db.execute(f"""
        CREATE TABLE IF NOT EXISTS settings (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        )
    """)
    await db.execute(f"""
        CREATE TABLE IF NOT EXISTS pending_comments (
            id {auto},
            post_id BIGINT NOT NULL,
            msg_id BIGINT,
            chat_id BIGINT,
            text TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            error TEXT,
            created_at DOUBLE PRECISION NOT NULL,
            next_check_at DOUBLE PRECISION NOT NULL,
            check_count INTEGER NOT NULL DEFAULT 0,
            updated_at DOUBLE PRECISION NOT NULL,
            bot_user_id BIGINT NOT NULL DEFAULT 0
        )
    """)
    await db.execute("""
        CREATE INDEX IF NOT EXISTS idx_pending_due
        ON pending_comments (status, next_check_at)
    """)
    await db.execute(f"""
        CREATE TABLE IF NOT EXISTS attempts_log (
            id {auto},
            post_id BIGINT,
            msg_id BIGINT,
            status TEXT NOT NULL,
            error TEXT,
            created_at DOUBLE PRECISION NOT NULL
        )
    """)

    if await db.fetchval("SELECT value FROM settings WHERE key=?", "reputation") is None:
        await db.execute(
            "INSERT INTO settings (key, value) VALUES (?, ?)",
            "reputation",
            str(INITIAL_REPUTATION),
        )
    if await db.fetchval("SELECT value FROM settings WHERE key=?", "interval_minutes") is None:
        await db.execute(
            "INSERT INTO settings (key, value) VALUES (?, ?)",
            "interval_minutes",
            str(INTERVAL_MINUTES),
        )
    now = time.time()
    await db.execute("""
        UPDATE pending_comments
        SET status='fail', error=COALESCE(error, 'Прервано перезапуском'), updated_at=?
        WHERE status='pending' AND created_at < ?
    """, now, now - 1200)


async def get_setting(key: str, default: str | None = None) -> str | None:
    v = await db.fetchval("SELECT value FROM settings WHERE key=?", key)
    return v if v is not None else default


async def set_setting(key: str, value: str) -> None:
    await db.execute("""
        INSERT INTO settings (key, value) VALUES (?, ?)
        ON CONFLICT (key) DO UPDATE SET value = excluded.value
    """, key, str(value))


async def get_interval_minutes() -> tuple[int, str]:
    v = await get_setting("interval_minutes")
    if v is not None:
        try:
            n = int(v)
            if n >= 1:
                return n, "db"
        except ValueError:
            pass
    return INTERVAL_MINUTES, "env"


async def set_interval_minutes(minutes: int) -> None:
    await set_setting("interval_minutes", str(minutes))


async def get_reputation() -> int:
    v = await get_setting("reputation", str(INITIAL_REPUTATION))
    try:
        return int(v or 0)
    except ValueError:
        return 0


async def get_next_cycle_at() -> float:
    v = await get_setting("next_cycle_at", "0")
    try:
        return float(v or 0)
    except ValueError:
        return 0.0


async def set_next_cycle_at(ts: float) -> None:
    await set_setting("next_cycle_at", f"{ts:.3f}")


async def count_comments_last_24h() -> int:
    cutoff = time.time() - 86400
    c = await db.fetchval(
        "SELECT COUNT(*) FROM pending_comments WHERE created_at >= ?", cutoff
    )
    return int(c or 0)


async def has_active_pending() -> bool:
    c = await db.fetchval(
        "SELECT COUNT(*) FROM pending_comments WHERE status='pending'"
    )
    return int(c or 0) > 0


async def create_pending(
    post_id: int, msg_id: int | None, chat_id: int | None, text: str, bot_user_id: int
) -> int:
    now = time.time()
    row = await db.fetchval("""
        INSERT INTO pending_comments
            (post_id, msg_id, chat_id, text, status, error,
             created_at, next_check_at, check_count, updated_at, bot_user_id)
        VALUES (?, ?, ?, ?, 'pending', NULL, ?, ?, 0, ?, ?)
        RETURNING id
    """, post_id, msg_id, chat_id, text, now, now + 60.0, now, bot_user_id)
    return int(row)


async def get_due_pending(now: float | None = None) -> list[dict]:
    now = now or time.time()
    return await db.fetch("""
        SELECT * FROM pending_comments
        WHERE status='pending' AND next_check_at <= ?
        ORDER BY next_check_at ASC
        LIMIT 20
    """, now)


async def schedule_next_check(pending_id: int, next_check_at: float, check_count: int) -> None:
    await db.execute("""
        UPDATE pending_comments
        SET next_check_at=?, check_count=?, updated_at=?
        WHERE id=? AND status='pending'
    """, next_check_at, check_count, time.time(), pending_id)


async def confirm_pending_and_add_rep(pending_id: int, delta: int = 1) -> bool:
    now = time.time()
    if db.use_pg:
        async with db.pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """
                    UPDATE pending_comments
                    SET status='ok', error=NULL, updated_at=$1
                    WHERE id=$2 AND status='pending'
                    RETURNING post_id, msg_id
                    """,
                    now, pending_id
                )
                if not row:
                    return False
                cur_val = await conn.fetchval("SELECT value FROM settings WHERE key='reputation'")
                current = int(cur_val) if cur_val else 0
                await conn.execute(
                    """
                    INSERT INTO settings (key, value) VALUES ('reputation', $1)
                    ON CONFLICT (key) DO UPDATE SET value = excluded.value
                    """,
                    str(current + delta)
                )
                await conn.execute(
                    """
                    INSERT INTO attempts_log (post_id, msg_id, status, error, created_at)
                    VALUES ($1, $2, 'ok', NULL, $3)
                    """,
                    row["post_id"], row["msg_id"], now
                )
                return True
    else:
        async with db._sqlite_lock:
            def _tx():
                with db.sqlite:
                    cur = db.sqlite.execute(
                        "UPDATE pending_comments SET status='ok', error=NULL, updated_at=? "
                        "WHERE id=? AND status='pending' RETURNING post_id, msg_id",
                        (now, pending_id)
                    )
                    row = cur.fetchone()
                    if not row:
                        return False
                    cur_val = db.sqlite.execute(
                        "SELECT value FROM settings WHERE key='reputation'"
                    ).fetchone()
                    current = int(cur_val[0]) if cur_val and cur_val[0] else 0
                    db.sqlite.execute(
                        "INSERT INTO settings (key, value) VALUES ('reputation', ?) "
                        "ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                        (str(current + delta),)
                    )
                    db.sqlite.execute(
                        "INSERT INTO attempts_log (post_id, msg_id, status, error, created_at) "
                        "VALUES (?, ?, 'ok', NULL, ?)",
                        (row["post_id"], row["msg_id"], now)
                    )
                    return True
            return await asyncio.to_thread(_tx)


async def fail_pending(pending_id: int, error: str) -> dict | None:
    now = time.time()
    if db.use_pg:
        async with db.pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """
                    UPDATE pending_comments
                    SET status='fail', error=$1, updated_at=$2
                    WHERE id=$3 AND status='pending'
                    RETURNING *
                    """,
                    error, now, pending_id
                )
                if not row:
                    return None
                item = dict(row)
                await conn.execute(
                    """
                    INSERT INTO attempts_log (post_id, msg_id, status, error, created_at)
                    VALUES ($1, $2, 'fail', $3, $4)
                    """,
                    item["post_id"], item.get("msg_id"), error, now
                )
                return item
    else:
        async with db._sqlite_lock:
            def _tx():
                with db.sqlite:
                    cur = db.sqlite.execute(
                        "UPDATE pending_comments SET status='fail', error=?, updated_at=? "
                        "WHERE id=? AND status='pending' RETURNING *",
                        (error, now, pending_id)
                    )
                    row = cur.fetchone()
                    if not row:
                        return None
                    item = dict(row)
                    db.sqlite.execute(
                        "INSERT INTO attempts_log (post_id, msg_id, status, error, created_at) "
                        "VALUES (?, ?, 'fail', ?, ?)",
                        (item["post_id"], item.get("msg_id"), error, now)
                    )
                    return item
            return await asyncio.to_thread(_tx)


async def get_last_pending() -> dict | None:
    return await db.fetchrow("SELECT * FROM pending_comments ORDER BY id DESC LIMIT 1")


async def get_stats() -> dict:
    rows = await db.fetch(
        "SELECT status, COUNT(*) AS c FROM pending_comments GROUP BY status"
    )
    counts = {r["status"]: r["c"] for r in rows}
    return {
        "reputation": await get_reputation(),
        "ok": counts.get("ok", 0),
        "fail": counts.get("fail", 0),
        "pending": counts.get("pending", 0),
        "last_24h": await count_comments_last_24h(),
    }


class TelegramUserClient:
    def __init__(self) -> None:
        self._current_session = ""
        self.client: TelegramClient | None = None
        self.moderator_username = MODERATOR_BOT.lstrip("@")
        self.moderator_user_id: int | None = None

    async def _load_session(self) -> str:
        db_s = await get_setting("session_string", "")
        return db_s or INITIAL_SESSION_STRING or ""

    async def ensure_started(self, force_reload: bool = False) -> bool:
        s = await self._load_session()
        if self.client is not None and not force_reload and s == self._current_session:
            try:
                if self.client.is_connected() and await self.client.is_user_authorized():
                    return True
            except Exception:
                pass

        await self.disconnect()
        session_arg = StringSession(s) if s else StringSession()
        self.client = TelegramClient(session_arg, API_ID, API_HASH)
        self._current_session = s
        try:
            await self.client.connect()
            if not await self.client.is_user_authorized():
                return False
            await self._resolve_moderator()
            return True
        except Exception as e:
            logger.warning("Telethon start error: %s", e)
            await self.disconnect()
            return False

    async def disconnect(self) -> None:
        if self.client is not None:
            try:
                await self.client.disconnect()
            except Exception:
                pass
            self.client = None

    async def _resolve_moderator(self) -> int | None:
        if self.client is None:
            return None
        if self.moderator_user_id is not None:
            return self.moderator_user_id
        try:
            e = await self.client.get_entity(self.moderator_username)
            self.moderator_user_id = e.id
            return self.moderator_user_id
        except Exception:
            pass
        try:
            res = await self.client(ResolveUsernameRequest(self.moderator_username))
            if getattr(res, "users", None):
                self.moderator_user_id = res.users[0].id
                return self.moderator_user_id
        except Exception:
            pass
        return None

    async def latest_post(self, channel: str = TARGET_CHANNEL) -> int | None:
        if not await self.ensure_started() or self.client is None:
            raise RuntimeError("Telethon не авторизован. Выполни /login в боте.")
        entity = await self.client.get_input_entity(channel)
        messages = await self.client.get_messages(entity, limit=10)
        for msg in messages:
            if getattr(msg, "action", None) is not None:
                continue
            if msg.id:
                return int(msg.id)
        return None

    async def send_comment(self, channel: str, post_id: int, text: str) -> tuple[int, int]:
        if not await self.ensure_started() or self.client is None:
            raise RuntimeError("Telethon не авторизован. Выполни /login в боте.")
        entity = await self.client.get_input_entity(channel)
        await asyncio.sleep(random.uniform(2, 8))
        try:
            await self.client.send_read_acknowledge(entity, max_id=post_id)
        except Exception:
            pass
        await asyncio.sleep(random.uniform(2, 5))
        try:
            msg = await self.client.send_message(entity, text, comment_to=post_id)
        except ValueError as e:
            raise RuntimeError(f"У поста {post_id} нет ветки комментариев") from e
        except FloodWaitError as e:
            raise RuntimeError(f"FloodWait: подождать {e.seconds} сек") from e
        except SlowModeWaitError as e:
            raise RuntimeError(f"SlowMode: подождать {e.seconds} сек") from e
        except ChatWriteForbiddenError:
            raise RuntimeError("Нет прав на запись в обсуждение")
        except ChatGuestSendForbiddenError:
            raise RuntimeError("Нужно вступить в группу обсуждения канала")
        except MsgIdInvalidError:
            raise RuntimeError("Комментарии под постом недоступны")
        chat_id = utils.get_peer_id(msg.peer_id) if getattr(msg, "peer_id", None) else int(getattr(msg, "chat_id", 0) or 0)
        return int(msg.id), int(chat_id)

    async def _discussion_peer(self, chat_id: int | None, post_id: int | None):
        if self.client is None:
            return None
        if chat_id:
            try:
                return await self.client.get_input_entity(int(chat_id))
            except Exception:
                pass
        if post_id:
            try:
                ch = await self.client.get_input_entity(TARGET_CHANNEL)
                r = await self.client(GetDiscussionMessageRequest(peer=ch, msg_id=int(post_id)))
                for c in getattr(r, "chats", []) or []:
                    try:
                        return await self.client.get_input_entity(c.id)
                    except Exception:
                        continue
            except Exception:
                pass
        return None

    async def check_moderator_like(
        self, comment_msg_id: int, chat_id: int | None = None, post_id: int | None = None
    ) -> bool:
        if not await self.ensure_started() or self.client is None:
            return False
        mod_id = await self._resolve_moderator()
        if not mod_id:
            return False
        peer = await self._discussion_peer(chat_id, post_id)
        if peer is None:
            return False
        try:
            msg = await self.client.get_messages(peer, ids=int(comment_msg_id))
        except Exception:
            return False
        if msg is None or not getattr(msg, "reactions", None):
            return False
        has_thumb = any(
            getattr(getattr(item, "reaction", None), "emoticon", None) == "👍"
            for item in msg.reactions.results
        )
        if not has_thumb:
            return False
        offset = None
        for _ in range(10):
            kwargs = {
                "peer": peer,
                "id": int(comment_msg_id),
                "reaction": ReactionEmoji(emoticon="👍"),
                "limit": 100,
            }
            if offset is not None:
                kwargs["offset"] = offset
            try:
                res = await self.client(GetMessageReactionsListRequest(**kwargs))
            except Exception:
                return False
            reactions = getattr(res, "reactions", None) or []
            for rec in reactions:
                pid = getattr(rec, "peer_id", None)
                if getattr(pid, "user_id", None) == mod_id:
                    return True
            nxt = getattr(res, "next_offset", None)
            if not nxt or len(reactions) < 100:
                break
            offset = nxt
        return False


tg = TelegramUserClient()


def calc_interval_seconds(base_minutes: int) -> float:
    base = base_minutes * 60
    jitter = random.choice((-1, 1)) * random.uniform(300, 600)
    return float(max(60, base + jitter))


class Worker:
    def __init__(self, bot: Bot) -> None:
        self.bot = bot
        self._stop = asyncio.Event()
        self._last_chat_id = OWNER_ID

    def set_notify_chat(self, chat_id: int) -> None:
        if chat_id:
            self._last_chat_id = int(chat_id)

    async def _notify(self, chat_id: int | None, text: str, markup: InlineKeyboardMarkup | None = None) -> None:
        target = int(chat_id) if chat_id else self._last_chat_id
        if not target:
            return
        try:
            await self.bot.send_message(target, text, reply_markup=markup)
        except Exception as e:
            logger.warning("Notify error %s: %s", target, e)

    async def run(self) -> None:
        if await get_next_cycle_at() <= 0:
            await set_next_cycle_at(time.time() + 15)
        while not self._stop.is_set():
            try:
                await self._check_pending()
                await self._maybe_post()
            except Exception as e:
                logger.exception("Worker loop error: %s", e)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=15)
            except asyncio.TimeoutError:
                pass

    def stop(self) -> None:
        self._stop.set()

    async def _check_pending(self) -> None:
        now = time.time()
        for item in await get_due_pending(now):
            pid = item["id"]
            created_at = float(item["created_at"])
            elapsed = now - created_at
            check_count = int(item["check_count"])

            liked = False
            if item.get("msg_id"):
                try:
                    liked = await tg.check_moderator_like(
                        int(item["msg_id"]),
                        int(item["chat_id"]) if item.get("chat_id") else None,
                        int(item["post_id"]) if item.get("post_id") else None,
                    )
                except Exception as e:
                    logger.warning("Reaction check error: %s", e)

            if liked:
                if await confirm_pending_and_add_rep(pid, 1):
                    rep = await get_reputation()
                    await self._notify(
                        int(item.get("bot_user_id") or 0) or self._last_chat_id,
                        f"✅ Зачёт получен! Комментарий под постом #{item['post_id']} подтверждён @{MODERATOR_BOT}.\n"
                        f"Текущая репутация: <b>{rep}</b>",
                    )
                continue

            if elapsed >= 885 or check_count >= 4:
                failed = await fail_pending(pid, f"Нет реакции 👍 от @{MODERATOR_BOT} за 15 минут")
                if failed:
                    link = f"https://t.me/{TARGET_CHANNEL}/{failed['post_id']}"
                    if failed.get("msg_id"):
                        link += f"?comment={failed['msg_id']}"
                    kb = InlineKeyboardMarkup(inline_keyboard=[[
                        InlineKeyboardButton(
                            text="Опубликовать вручную",
                            callback_data=f"retry_comment:{failed['post_id']}",
                        )
                    ]])
                    await self._notify(
                        int(failed.get("bot_user_id") or 0) or self._last_chat_id,
                        f"❌ Незачёт: под постом #{failed['post_id']} нет 👍 от @{MODERATOR_BOT} за 15 мин.\n"
                        f"Текст: <i>{failed['text']}</i>\nСсылка: {link}",
                        markup=kb,
                    )
                continue

            checks_done = check_count + 1
            next_at = min(created_at + 60 + checks_done * 300, created_at + 900)
            if next_at <= now:
                next_at = now + 30
            await schedule_next_check(pid, next_at, checks_done)

    async def _maybe_post(self) -> None:
        now = time.time()
        if now < await get_next_cycle_at():
            return
        if await has_active_pending():
            await set_next_cycle_at(now + 60)
            return
        if await count_comments_last_24h() >= MAX_DAILY_COMMENTS:
            await set_next_cycle_at(now + 300)
            return
        await self.publish_now(self._last_chat_id)

    async def publish_now(self, chat_id: int | None = None) -> tuple[bool, str]:
        if chat_id:
            self.set_notify_chat(int(chat_id))
        if await has_active_pending():
            return False, "Уже есть активный комментарий в ожидании проверки."
        used = await count_comments_last_24h()
        if used >= MAX_DAILY_COMMENTS:
            return False, f"Суточный лимит исчерпан ({used}/{MAX_DAILY_COMMENTS})."
        try:
            post_id = await tg.latest_post(TARGET_CHANNEL)
        except Exception as e:
            return False, f"Ошибка получения поста: {e}"
        if not post_id:
            return False, "Последний пост не найден."
        text = random.choice(COMMENTS_POOL)
        try:
            msg_id, disc_chat_id = await tg.send_comment(TARGET_CHANNEL, post_id, text)
        except Exception as e:
            im, _ = await get_interval_minutes()
            await set_next_cycle_at(time.time() + calc_interval_seconds(im))
            return False, f"Ошибка публикации: {e}"
        await create_pending(post_id, msg_id, disc_chat_id, text, self._last_chat_id or OWNER_ID)
        im, _ = await get_interval_minutes()
        await set_next_cycle_at(time.time() + calc_interval_seconds(im))
        return True, (
            f"✅ Комментарий отправлен под пост #{post_id} (msg_id={msg_id}).\n"
            f"Проверю 👍 от @{MODERATOR_BOT} в течение 15 минут."
        )


worker: Worker | None = None

router = Router()
login_router = Router()

_login_clients: dict[int, TelegramClient] = {}
_login_phones: dict[int, str] = {}


class LoginStates(StatesGroup):
    waiting_phone = State()
    waiting_code = State()
    waiting_password = State()


def _fmt_eta(ts: float) -> str:
    diff = max(0, int(ts - time.time()))
    h, rem = divmod(diff, 3600)
    m, s = divmod(rem, 60)
    return f"{h}ч {m}м {s}с"


@router.message(Command("start", "status"))
async def cmd_status(message: Message) -> None:
    if worker:
        worker.set_notify_chat(message.chat.id)
    stats = await get_stats()
    im, src = await get_interval_minutes()
    nxt = await get_next_cycle_at()
    last = await get_last_pending()
    text = (
        f"📊 <b>Статус</b>\n"
        f"Репутация: <b>{stats['reputation']}</b>\n"
        f"За 24ч: {stats['last_24h']}/{MAX_DAILY_COMMENTS}\n"
        f"Интервал: {im} мин ({src})\n"
        f"Следующий комментарий: через {_fmt_eta(nxt)}\n"
        f"Активных pending: {stats['pending']}\n"
    )
    if last:
        text += f"\nПоследняя попытка: #{last['post_id']} — <b>{last['status']}</b>"
        if last.get("error"):
            text += f" ({last['error']})"
    await message.answer(text)


@router.message(Command("interval"))
async def cmd_interval(message: Message) -> None:
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        im, src = await get_interval_minutes()
        await message.answer(
            f"Интервал: <b>{im}</b> мин ({src}).\nИзменить: <code>/interval 240</code>"
        )
        return
    try:
        val = int(parts[1].strip())
        if not 1 <= val <= 1440:
            raise ValueError
    except ValueError:
        await message.answer("Число минут от 1 до 1440.")
        return
    await set_interval_minutes(val)
    await message.answer(f"Интервал обновлён: <b>{val}</b> мин.")


@router.message(Command("run", "comment", "retry"))
async def cmd_run(message: Message) -> None:
    if not worker:
        await message.answer("Воркер не запущен.")
        return
    worker.set_notify_chat(message.chat.id)
    _, text = await worker.publish_now(message.chat.id)
    await message.answer(text)


@router.callback_query(F.data.startswith("retry_comment:"))
async def cb_retry(callback: CallbackQuery) -> None:
    if not worker:
        await callback.answer("Воркер не запущен.", show_alert=True)
        return
    if await has_active_pending():
        await callback.answer("Уже есть активный комментарий.", show_alert=True)
        return
    used = await count_comments_last_24h()
    if used >= MAX_DAILY_COMMENTS:
        await callback.answer(f"Лимит исчерпан ({used}/{MAX_DAILY_COMMENTS}).", show_alert=True)
        return
    await callback.answer("Публикую повторно…")
    try:
        if callback.message:
            await callback.message.edit_reply_markup(reply_markup=None)
    except Exception:
        pass
    chat_id = callback.message.chat.id if callback.message else callback.from_user.id
    _, text = await worker.publish_now(chat_id)
    if callback.message:
        await callback.message.answer(text)


@login_router.message(Command("login"))
async def cmd_login(message: Message, state: FSMContext) -> None:
    await state.set_state(LoginStates.waiting_phone)
    await message.answer("Введи номер телефона, например:\n<code>+79991234567</code>")


@login_router.message(LoginStates.waiting_phone, F.text)
async def process_phone(message: Message, state: FSMContext) -> None:
    phone = (message.text or "").strip().replace(" ", "")
    if not phone.startswith("+") or not phone[1:].isdigit():
        await message.answer("Неверный формат. Начни с <code>+</code>, например <code>+79991234567</code>")
        return
    uid = message.from_user.id
    client = TelegramClient(StringSession(), API_ID, API_HASH)
    try:
        await client.connect()
        sent = await client.send_code_request(phone)
    except Exception as e:
        await client.disconnect()
        await message.answer(f"Ошибка отправки кода: <code>{e}</code>")
        await state.clear()
        return
    _login_clients[uid] = client
    _login_phones[uid] = phone
    await state.update_data(phone_code_hash=sent.phone_code_hash)
    await state.set_state(LoginStates.waiting_code)
    await message.answer("Код отправлен. Введи его через точки, например:\n<code>2.3.1.4.5</code>")


@login_router.message(LoginStates.waiting_code, F.text)
async def process_code(message: Message, state: FSMContext) -> None:
    uid = message.from_user.id
    clean = parse_dot_code(message.text or "")
    if not clean:
        await message.answer("Нужен формат с точками: <code>2.3.1.4.5</code>")
        return
    client = _login_clients.get(uid)
    phone = _login_phones.get(uid)
    if not client or not phone:
        await message.answer("Сессия входа потеряна, начни заново: /login")
        await state.clear()
        return
    data = await state.get_data()
    phone_code_hash = data.get("phone_code_hash")
    try:
        await client.sign_in(phone=phone, code=clean, phone_code_hash=phone_code_hash)
    except SessionPasswordNeededError:
        await state.set_state(LoginStates.waiting_password)
        await message.answer("Включён 2FA. Введи пароль.")
        return
    except PhoneCodeInvalidError:
        await message.answer("Неверный код. Попробуй ещё раз в формате <code>2.3.1.4.5</code>")
        return
    except PhoneCodeExpiredError:
        await message.answer("Код истёк. Начни заново: /login")
        await state.clear()
        await client.disconnect()
        _login_clients.pop(uid, None)
        _login_phones.pop(uid, None)
        return
    await _finish_login(message, state, client, uid)


@login_router.message(LoginStates.waiting_password, F.text)
async def process_password(message: Message, state: FSMContext) -> None:
    uid = message.from_user.id
    client = _login_clients.get(uid)
    if not client:
        await message.answer("Сессия потеряна, начни заново: /login")
        await state.clear()
        return
    try:
        await client.sign_in(password=message.text or "")
    except PasswordHashInvalidError:
        await message.answer("Неверный пароль.")
        return
    except Exception as e:
        await message.answer(f"Ошибка: <code>{e}</code>")
        return
    try:
        await message.delete()
    except Exception:
        pass
    await _finish_login(message, state, client, uid)


async def _finish_login(message: Message, state: FSMContext, client: TelegramClient, uid: int) -> None:
    try:
        me = await client.get_me()
        session_str = client.session.save()
        await set_setting("session_string", session_str)
        if worker:
            worker.set_notify_chat(message.chat.id)
        await tg.ensure_started(force_reload=True)
        await message.answer(
            f"✅ Вход выполнен как <b>{me.first_name}</b> (@{me.username or '—'}).\n"
            "Сессия сохранена и применена."
        )
    finally:
        await client.disconnect()
        _login_clients.pop(uid, None)
        _login_phones.pop(uid, None)
        await state.clear()


async def health_app() -> web.Application:
    app = web.Application()

    async def health(_r: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    async def root(_r: web.Request) -> web.Response:
        return web.json_response({"status": "ok", "service": "repbot"})

    app.router.add_get("/health", health)
    app.router.add_get("/", root)
    return app


async def run_web(stop_event: asyncio.Event) -> None:
    app = await health_app()
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", PORT)
    await site.start()
    logger.info("Health server on 0.0.0.0:%s", PORT)
    await stop_event.wait()
    await runner.cleanup()


async def pinger(stop_event: asyncio.Event) -> None:
    if not RENDER_EXTERNAL_URL:
        return
    url = f"{RENDER_EXTERNAL_URL}/health"
    async with aiohttp.ClientSession() as s:
        while not stop_event.is_set():
            try:
                async with s.get(url, timeout=aiohttp.ClientTimeout(total=15)) as r:
                    logger.debug("Ping %s -> %s", url, r.status)
            except Exception as e:
                logger.warning("Ping error: %s", e)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=600)
            except asyncio.TimeoutError:
                pass


async def main() -> None:
    global worker
    await init_db()

    bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher(storage=MemoryStorage())
    dp.include_router(router)
    dp.include_router(login_router)

    try:
        authorized = await tg.ensure_started()
        if authorized:
            logger.info("Telethon авторизован")
        else:
            logger.warning("Telethon не авторизован — выполни /login в боте")
    except Exception as e:
        logger.error("Telethon init error: %s", e)

    worker = Worker(bot)
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    tasks = [
        asyncio.create_task(run_web(stop_event)),
        asyncio.create_task(pinger(stop_event)),
        asyncio.create_task(worker.run()),
    ]
    polling_task = asyncio.create_task(
        dp.start_polling(bot, handle_signals=False, allowed_updates=dp.resolve_used_update_types())
    )

    try:
        await stop_event.wait()
    finally:
        worker.stop()
        stop_event.set()
        polling_task.cancel()
        for t in tasks:
            t.cancel()
        await asyncio.gather(polling_task, *tasks, return_exceptions=True)
        await tg.disconnect()
        await bot.session.close()
        await db.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        pass
