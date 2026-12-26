#!/usr/bin/env python3
# file: vpp_bot.py, runtime: 3.11
# deps: pip install python-telegram-bot httpx aiosqlite
#
# FEATURES:
#  - /start → user panel
#  - /admin → admin panel (only ADMIN_IDS)
#  - admin login (email+password) → cookie auto-saved, expiry tracked
#  - cookie shown in admin panel + usable by user panel
#  - student lookup by name/uid/sid/gr (uses saved cookie)
#  - premium emoji ids (custom_emoji entities)
#  - animations (typing, edit-in-place), filters, rate limit
#  - all errors caught, no traceback leaks to user

import asyncio
import html
import json
import re
import time
from collections import OrderedDict
from datetime import datetime, timedelta, timezone
import secrets
from pathlib import Path

import aiosqlite
import httpx
from telegram import (InlineKeyboardButton, InlineKeyboardMarkup,
                      Update, MessageEntity)
from telegram.constants import ParseMode, ChatAction
from telegram.ext import (Application, ApplicationBuilder, CallbackQueryHandler,
                          CommandHandler, ContextTypes, MessageHandler,
                          ConversationHandler, filters)

# ─── CONFIG ────────────────────────────────────────────────────────────────
BOT_TOKEN   = "9106759510:AAHx23tGdz5BhANcwhO2txfgeNx-GmxLJBQ"
ADMIN_IDS   = [7782187283]          # your telegram user id(s)
DB_PATH     = "vpp_bot.db"
CACHE_PATH  = Path("students_cache.json")
CHANNEL_URL = "https://t.me/your_channel"  # replace with your channel link
TICKETS_PER_PAGE = 5

_MAINTENANCE: bool = False          # cached in memory for 0ms checks
_FREE_MODE: bool = False            # when True, all users use without credits
_DAILY_LIMIT: int = 3               # admin-controllable free daily searches
BROWSE_PER_PAGE = 8
IST = timezone(timedelta(hours=5, minutes=30))
USERS_PER_PAGE = 5

def _today_ist() -> str:
    return datetime.now(IST).strftime("%Y-%m-%d")

VPP              = "https://vppcoe-va.getflytechnologies.com"
LOGIN_URL        = f"{VPP}/api/login"
APPS_URL         = f"{VPP}/api/admin/applications"
OCCASIONS_URL    = f"{VPP}/api/admin/admin-dashboard/faculty-occasions"
FACULTY_URL      = f"{VPP}/api/admin/fetchFaculty"
FACULTY_LIST_URL = f"{VPP}/api/admin/attendance/facultyList"
SALARY_SLIPS_URL = f"{VPP}/api/admin/getSalarySlips"
SALARY_SIGN_URL  = f"{VPP}/api/admin/getSignedSalarySlipUrl"
SALARY_PER_PAGE  = 8
FACULTY_CACHE_PATH = Path("faculty_cache.json")
FACULTY_CACHE_TTL = 7 * 86400  # 1 week
SIGN_URL         = f"{VPP}/api/security/sign-view-url"
YEAR_RANGE    = range(1, 8)
HTTP_TIMEOUT = 90.0

# ─── PREMIUM ANIMATED EMOJIS & STYLED UI ───────────────────────────────────
_PREMIUM_EMOJI_MAP: dict[str, str] = {
    "🔥": "5990239596955308193",
    "⬆️": "5213346941584286977",
    "⬆": "5213346941584286977",
    "🆕": "5352801244035444565",
    "🎉": "5300831396724516426",
    "🚀": "5301217900831481123",
    "✔️": "6080263490163973583",
    "✔": "6080263490163973583",
    "✅": "6246537187614005254",
    "📷": "6030506650522096180",
    "🏠": "5938537205847822613",
    "✍️": "5314628468061810034",
    "✍": "5314628468061810034",
    "🏆": "6320970383897926576",
    "🥇": "6320970383897926576",
    "🎟": "5904544038643569182",
    "🎟️": "5904544038643569182",
    "📎": "5801041301109478774",
    "➕": "5352801244035444565",
    "🟢": "6246537187614005254",
    "👋": "6041921818896372382",
    "👇": "6158961528843279205",
    "🔗": "5990023031819341856",
    "👤": "5884366771913233289",
    "🏡": "5938537205847822613",
    "❌": "5465334648525574077",
    "📖": "5258328383183396223",
    "📥": "6134303073624923261",
    "💬": "5445140257760639304",
    "🕒": "5778605968208170641",
    "⏰": "5778605968208170641",
    "⏳": "5778605968208170641",
    "✏️": "5300965502783365458",
    "✏": "5300965502783365458",
    "⚠️": "5832617548482351233",
    "⚠": "5832617548482351233",
    "📅": "5891100675042974129",
    "💸": "5409078930659357770",
    "💰": "5474245013447679322",
    "🧾": "6334448145891592172",
    "📦": "5778672437122045013",
    "📍": "5447187153274567373",
    "🔑": "5301242953375717524",
    "🔐": "5301242953375717524",
    "♻️": "5803057229909202251",
    "♻": "5803057229909202251",
    "👁": "6037397706505195857",
    "🗑️": "5992276017044001388",
    "🗑": "5992276017044001388",
    "⭐️": "5438496463044752972",
    "⭐": "5438496463044752972",
    "🔍": "5444989577422993015",
    "⚡": "6087079590377820415",
    "👑": "6089003761496232797",
    "📊": "6093382540784046658",
    "📢": "6095891759462617671",
    "🌐": "6010388748829726066",
    "📱": "6087128656084210204",
    "📞": "6087128656084210204",
    "⚙️": "6010355840790303830",
    "⚙": "6010355840790303830",
    "🛡️": "6086672466132865380",
    "🛡": "6086672466132865380",
    "🛑": "6010328889870522108",
    "⛔": "6010328889870522108",
    "🏷️": "5904544038643569182",
    "🏷": "5904544038643569182",
    "🆔": "5904544038643569182",
    "🪪": "5904544038643569182",
    "✨": "6010338729640596556",
    "📁": "5801041301109478774",
    "📜": "5926764846518376076",
    "🔁": "6008230201345971113",
    "🏁": "5460948786836687726",
    "🎯": "5228855127892327218",
    "🤖": "5431490770089560625",
    "👥": "5884366771913233289",
    "📧": "5445140257760639304",
    "🎓": "5258328383183396223",
    "🏫": "5938537205847822613",
    "🏦": "5409078930659357770",
    "↩️": "6008230201345971113",
    "↩": "6008230201345971113",
    # ── Verified Custom Third-Party Animated Romantic & UI Emoji Packs ──
    # (from Hshdhdmfmckvl_by_fStikBot, pack_a1a3a_by_TgEmodziBot, adaptive_adaptive, marketment, FlowlyServiceBot, AnimatedActions)
    "❤️": "6082342108306349483",   # pack_a1a3a_by_TgEmodziBot
    "❤": "6082120110036755046",    # pack_a1a3a_by_TgEmodziBot
    "🩷": "5800834464074438266",   # marketment
    "💜": "5332736337944556822",   # FlowlyServiceBot
    "💕": "6323270721137025678",   # Hshdhdmfmckvl_by_fStikBot
    "💖": "5352788599651722415",   # adaptive_adaptive
    "💗": "5911440291537097291",   # marketment
    "💓": "5888555619157285122",   # marketment
    "💞": "6082539517888175595",   # pack_a1a3a_by_TgEmodziBot
    "💘": "6082539517888175595",   # pack_a1a3a_by_TgEmodziBot
    "😍": "6091206379639414274",   # pack_a1a3a_by_TgEmodziBot
    "🥰": "6091206379639414274",   # pack_a1a3a_by_TgEmodziBot
    "😘": "6321029186295177506",   # Hshdhdmfmckvl_by_fStikBot
    "🙈": "5350746862393517282",   # adaptive_adaptive
    "🤫": "5350746862393517282",   # adaptive_adaptive
    "🌸": "6321352279504984545",   # Hshdhdmfmckvl_by_fStikBot
    "🌹": "6321352279504984545",   # Hshdhdmfmckvl_by_fStikBot
    "🎀": "6321094276524548514",   # Hshdhdmfmckvl_by_fStikBot
    "🥳": "5350501039940331214",   # adaptive_adaptive
    "💫": "5350830008665400761",   # adaptive_adaptive
    "💎": "6323399149249109357",   # Hshdhdmfmckvl_by_fStikBot
    "👀": "5316697989463418930",   # AnimatedActions
    "🔒": "5212922083419364493",   # AnimatedActions
    "🔓": "5213045757002654128",   # AnimatedActions
    "📩": "5213240576719201733",   # AnimatedActions
    "💌": "6093591495237967001",   # pack_a1a3a_by_TgEmodziBot
    "✉️": "6159198250260766065",   # KingNots_by_fStikBot
    "✉": "5891268505185030578",    # marketment
    "💳": "6321283959460208089",   # Hshdhdmfmckvl_by_fStikBot
    "⬅️": "5452020176893551353",   # FlowlyServiceBot
    "⬅": "5452020176893551353",    # FlowlyServiceBot
    "➡️": "5300754203277309216",   # FlowlyServiceBot
    "➡": "5300754203277309216",    # FlowlyServiceBot
}
_PREMIUM_EMOJI_RE = re.compile(
    "|".join(re.escape(k) for k in sorted(_PREMIUM_EMOJI_MAP.keys(), key=len, reverse=True))
)

DIV = "━━━━━━━━━━━━━━━━━━━━━━"


def apply_premium_emojis(html_text: str) -> str:
    """Wrap matching emojis in <tg-emoji> tags for Telegram Premium-owned bots."""
    if not html_text or "<tg-emoji" in html_text:
        return html_text
    return _PREMIUM_EMOJI_RE.sub(
        lambda m: f'<tg-emoji emoji-id="{_PREMIUM_EMOJI_MAP[m.group(0)]}">{m.group(0)}</tg-emoji>',
        html_text,
    )


def styled_button(
    text: str,
    callback_data: str = None,
    url: str = None,
    style: str = None,
) -> InlineKeyboardButton:
    """InlineKeyboardButton with optional color style and ONLY the animated custom emoji icon."""
    api_kwargs: dict[str, str] = {}
    if style:
        api_kwargs["style"] = style
    label = text.strip()
    m = _PREMIUM_EMOJI_RE.match(label)
    if m:
        eid = _PREMIUM_EMOJI_MAP.get(m.group(0))
        if eid:
            api_kwargs["icon_custom_emoji_id"] = eid
            label = label[m.end():].lstrip()
    return InlineKeyboardButton(
        text=label,
        callback_data=callback_data,
        url=url,
        api_kwargs=api_kwargs or None,
    )

# conversation states
ASK_EMAIL, ASK_PASS = range(2)

# ─── DB ────────────────────────────────────────────────────────────────────

async def db_init():
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("PRAGMA journal_mode=WAL;")
        await db.execute("PRAGMA busy_timeout=15000;")
        await db.execute("""
            CREATE TABLE IF NOT EXISTS cookies (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                email TEXT UNIQUE,
                token TEXT,
                uid INTEGER,
                user_type INTEGER,
                base TEXT,
                issued_at INTEGER,
                expires_at INTEGER,
                created_at INTEGER
            )""")
        await db.execute("""
            CREATE TABLE IF NOT EXISTS users (
                tg_id INTEGER PRIMARY KEY,
                username TEXT,
                first_seen INTEGER,
                last_seen INTEGER,
                daily_used INTEGER DEFAULT 0,
                last_reset_date TEXT DEFAULT '',
                plan_name TEXT DEFAULT '',
                plan_expires_at INTEGER DEFAULT 0
            )""")
        # Safe migrations for existing DBs
        for col, cdef in [
            ("daily_used", "INTEGER DEFAULT 0"),
            ("last_reset_date", "TEXT DEFAULT ''"),
            ("plan_name", "TEXT DEFAULT ''"),
            ("plan_expires_at", "INTEGER DEFAULT 0"),
            ("banned", "INTEGER DEFAULT 0"),
            ("conf_blocked", "INTEGER DEFAULT 0"),
            ("bonus_credits", "INTEGER DEFAULT 0"),
        ]:
            try:
                await db.execute(f"ALTER TABLE users ADD COLUMN {col} {cdef}")
            except Exception:
                pass
        await db.execute("""
            CREATE TABLE IF NOT EXISTS plans (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT UNIQUE,
                days INTEGER,
                price TEXT
            )""")
        await db.execute("""
            CREATE TABLE IF NOT EXISTS redeem_codes (
                code TEXT PRIMARY KEY,
                plan_name TEXT,
                days INTEGER,
                created_at INTEGER,
                used_by INTEGER DEFAULT 0,
                used_at INTEGER DEFAULT 0
            )""")
        # Seed default plans if empty
        cur = await db.execute("SELECT COUNT(*) FROM plans")
        if (await cur.fetchone())[0] == 0:
            await db.executemany(
                "INSERT INTO plans (name, days, price) VALUES (?,?,?)",
                [("3D Access", 3, "₹49"), ("7D Access", 7, "₹99"), ("14D Access", 14, "₹179")],
            )
        await db.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT
            )""")
        await db.execute("""
            CREATE TABLE IF NOT EXISTS audit_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                tg_id INTEGER,
                username TEXT DEFAULT '',
                action TEXT,
                detail TEXT DEFAULT '',
                date_ist TEXT,
                ts INTEGER
            )""")
        await db.execute("CREATE INDEX IF NOT EXISTS idx_audit_date ON audit_logs(date_ist)")
        await db.execute("CREATE INDEX IF NOT EXISTS idx_audit_user ON audit_logs(tg_id)")
        await db.execute("""
            CREATE TABLE IF NOT EXISTS confessions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sender_id INTEGER,
                sender_username TEXT DEFAULT '',
                sender_name TEXT DEFAULT '',
                target_name TEXT DEFAULT '',
                message TEXT,
                status TEXT DEFAULT 'pending',
                created_at INTEGER,
                reviewed_at INTEGER DEFAULT 0
            )""")
        await db.execute("CREATE INDEX IF NOT EXISTS idx_conf_status ON confessions(status, id)")
        await db.execute("""
            CREATE TABLE IF NOT EXISTS tickets (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                username TEXT,
                status TEXT DEFAULT 'open',
                turn TEXT DEFAULT 'admin',
                messages TEXT DEFAULT '[]',
                created_at INTEGER,
                updated_at INTEGER,
                closed_at INTEGER
            )""")
        await db.commit()

def _fmt_ist(epoch: int) -> str:
    if not epoch:
        return "—"
    return datetime.fromtimestamp(epoch, tz=IST).strftime("%d %b %Y, %I:%M %p IST")

async def db_log_action(tg_id: int, username: str, action: str, detail: str = ""):
    try:
        now = int(time.time())
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                "INSERT INTO audit_logs (tg_id, username, action, detail, date_ist, ts) VALUES (?,?,?,?,?,?)",
                (tg_id, username or "", action, (detail or "")[:200], _today_ist(), now),
            )
            await db.commit()
    except Exception:
        pass

async def db_audit_top_today(limit: int = 10) -> tuple[list[dict], int]:
    today = _today_ist()
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT tg_id, MAX(username) AS username, COUNT(*) AS cnt, MAX(ts) AS last_ts "
            "FROM audit_logs WHERE date_ist=? GROUP BY tg_id ORDER BY cnt DESC, last_ts DESC LIMIT ?",
            (today, limit),
        )
        rows = [dict(r) for r in await cur.fetchall()]
        cur2 = await db.execute("SELECT COUNT(*) FROM audit_logs WHERE date_ist=?", (today,))
        total = (await cur2.fetchone())[0]
        return rows, total

async def db_audit_recent(offset: int = 0, limit: int = 8) -> tuple[list[dict], int]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM audit_logs ORDER BY ts DESC, id DESC LIMIT ? OFFSET ?",
            (limit, offset),
        )
        rows = [dict(r) for r in await cur.fetchall()]
        cur2 = await db.execute("SELECT COUNT(*) FROM audit_logs")
        total = (await cur2.fetchone())[0]
        return rows, total

async def db_audit_user(tg_id: int, offset: int = 0, limit: int = 8) -> tuple[list[dict], int, int]:
    today = _today_ist()
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM audit_logs WHERE tg_id=? ORDER BY ts DESC, id DESC LIMIT ? OFFSET ?",
            (tg_id, limit, offset),
        )
        rows = [dict(r) for r in await cur.fetchall()]
        cur2 = await db.execute("SELECT COUNT(*) FROM audit_logs WHERE tg_id=?", (tg_id,))
        total = (await cur2.fetchone())[0]
        cur3 = await db.execute("SELECT COUNT(*) FROM audit_logs WHERE tg_id=? AND date_ist=?", (tg_id, today))
        today_cnt = (await cur3.fetchone())[0]
        return rows, total, today_cnt

async def db_get_setting(key: str, default: str = "") -> str:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT value FROM settings WHERE key=?", (key,))
        row = await cur.fetchone()
        return row[0] if row else default

async def db_set_setting(key: str, value: str):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO settings (key, value) VALUES (?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )
        await db.commit()

async def db_create_ticket(user_id: int, username: str, text: str) -> int:
    now = int(time.time())
    msgs = json.dumps([{"from": "user", "text": text, "ts": now}], ensure_ascii=False)
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "INSERT INTO tickets (user_id, username, status, turn, messages, created_at, updated_at) "
            "VALUES (?,?,?,?,?,?,?)",
            (user_id, username or "", "open", "admin", msgs, now, now),
        )
        await db.commit()
        return cur.lastrowid

async def db_get_active_ticket(user_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM tickets WHERE user_id=? AND status='open' ORDER BY id DESC LIMIT 1",
            (user_id,),
        )
        row = await cur.fetchone()
        return dict(row) if row else None

async def db_get_ticket(ticket_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM tickets WHERE id=?", (ticket_id,))
        row = await cur.fetchone()
        return dict(row) if row else None

async def db_append_ticket_msg(ticket_id: int, sender: str, text: str, next_turn: str):
    now = int(time.time())
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT messages FROM tickets WHERE id=?", (ticket_id,))
        row = await cur.fetchone()
        if not row:
            return
        msgs = json.loads(row["messages"] or "[]")
        msgs.append({"from": sender, "text": text, "ts": now})
        await db.execute(
            "UPDATE tickets SET messages=?, turn=?, updated_at=? WHERE id=?",
            (json.dumps(msgs, ensure_ascii=False), next_turn, now, ticket_id),
        )
        await db.commit()

async def db_close_ticket(ticket_id: int):
    now = int(time.time())
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE tickets SET status='closed', closed_at=?, updated_at=? WHERE id=?",
            (now, now, ticket_id),
        )
        await db.commit()

async def db_list_tickets(status: str, offset: int = 0, limit: int = TICKETS_PER_PAGE):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM tickets WHERE status=? ORDER BY updated_at DESC LIMIT ? OFFSET ?",
            (status, limit, offset),
        )
        rows = [dict(r) for r in await cur.fetchall()]
        cur2 = await db.execute("SELECT COUNT(*) FROM tickets WHERE status=?", (status,))
        total = (await cur2.fetchone())[0]
        return rows, total

async def db_user_closed_tickets(user_id: int, offset: int = 0, limit: int = TICKETS_PER_PAGE):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM tickets WHERE user_id=? AND status='closed' ORDER BY closed_at DESC LIMIT ? OFFSET ?",
            (user_id, limit, offset),
        )
        rows = [dict(r) for r in await cur.fetchall()]
        cur2 = await db.execute(
            "SELECT COUNT(*) FROM tickets WHERE user_id=? AND status='closed'", (user_id,)
        )
        total = (await cur2.fetchone())[0]
        return rows, total

async def db_count_open_tickets() -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT COUNT(*) FROM tickets WHERE status='open'")
        return (await cur.fetchone())[0]

async def db_save_cookie(email, token, uid, user_type, base,
                         issued_at, expires_at):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            INSERT INTO cookies (email, token, uid, user_type, base,
                                 issued_at, expires_at, created_at)
            VALUES (?,?,?,?,?,?,?,?)
            ON CONFLICT(email) DO UPDATE SET
              token=excluded.token, uid=excluded.uid,
              user_type=excluded.user_type, base=excluded.base,
              issued_at=excluded.issued_at, expires_at=excluded.expires_at,
              created_at=excluded.created_at""",
            (email, token, uid, user_type, base,
             issued_at, expires_at, int(time.time())))
        await db.commit()

async def db_get_cookie():
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM cookies ORDER BY expires_at DESC LIMIT 1")
        row = await cur.fetchone()
        return dict(row) if row else None

async def db_get_cookie_by_email(email):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM cookies WHERE email=?", (email,))
        row = await cur.fetchone()
        return dict(row) if row else None

async def db_all_cookies():
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT email, uid, user_type, base, expires_at FROM cookies "
            "ORDER BY expires_at DESC")
        return [dict(r) for r in await cur.fetchall()]

async def db_get_user(tg_id: int) -> dict:
    today = _today_ist()
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM users WHERE tg_id=?", (tg_id,))
        row = await cur.fetchone()
        if not row:
            now = int(time.time())
            await db.execute(
                "INSERT OR IGNORE INTO users (tg_id, username, first_seen, last_seen, daily_used, last_reset_date) "
                "VALUES (?,?,?,?,0,?)",
                (tg_id, "", now, now, today),
            )
            await db.commit()
            return {"tg_id": tg_id, "username": "", "daily_used": 0, "last_reset_date": today, "plan_name": "", "plan_expires_at": 0}
        u = dict(row)
        if u.get("last_reset_date") != today:
            u["daily_used"] = 0
            u["last_reset_date"] = today
            await db.execute("UPDATE users SET daily_used=0, last_reset_date=? WHERE tg_id=?", (today, tg_id))
            await db.commit()
        return u

async def db_is_conf_blocked(tg_id: int) -> bool:
    if is_admin(tg_id):
        return False
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT conf_blocked FROM users WHERE tg_id=?", (tg_id,))
        row = await cur.fetchone()
        return bool(row and row[0])

async def db_set_conf_blocked(tg_id: int, blocked: bool):
    if is_admin(tg_id):
        return
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE users SET conf_blocked=? WHERE tg_id=?", (1 if blocked else 0, tg_id))
        await db.commit()

async def db_create_confession(sender_id: int, sender_username: str, sender_name: str, target_name: str, message: str) -> int:
    now = int(time.time())
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute(
            "INSERT INTO confessions (sender_id, sender_username, sender_name, target_name, message, status, created_at) "
            "VALUES (?,?,?,?,?,'pending',?)",
            (sender_id, sender_username or "", sender_name.strip()[:80], target_name.strip()[:80], message.strip()[:1200], now),
        )
        await db.commit()
        return cur.lastrowid

async def db_list_confessions(status: str, offset: int = 0, limit: int = 1) -> tuple[list[dict], int]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM confessions WHERE status=? ORDER BY id DESC LIMIT ? OFFSET ?",
            (status, limit, offset),
        )
        rows = [dict(r) for r in await cur.fetchall()]
        cur2 = await db.execute("SELECT COUNT(*) FROM confessions WHERE status=?", (status,))
        total = (await cur2.fetchone())[0]
        return rows, total

async def db_get_confession(cid: int):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM confessions WHERE id=?", (cid,))
        row = await cur.fetchone()
        return dict(row) if row else None

async def db_set_confession_status(cid: int, status: str):
    now = int(time.time())
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE confessions SET status=?, reviewed_at=? WHERE id=?", (status, now, cid))
        await db.commit()

async def db_delete_confession(cid: int):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("DELETE FROM confessions WHERE id=?", (cid,))
        await db.commit()

async def db_gift_credits(tg_id: int, amount: int) -> int:
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "UPDATE users SET bonus_credits = COALESCE(bonus_credits, 0) + ? WHERE tg_id=?",
            (amount, tg_id),
        )
        await db.commit()
        cur = await db.execute("SELECT bonus_credits FROM users WHERE tg_id=?", (tg_id,))
        row = await cur.fetchone()
        return int(row[0] or 0) if row else 0

async def db_find_users(query: str, limit: int = 10) -> list[dict]:
    ql = (query or "").strip().lstrip("@").lower()
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        if ql.isdigit():
            cur = await db.execute("SELECT * FROM users WHERE tg_id=? LIMIT ?", (int(ql), limit))
        else:
            cur = await db.execute(
                "SELECT * FROM users WHERE LOWER(username) LIKE ? ORDER BY last_seen DESC LIMIT ?",
                (f"%{ql}%", limit),
            )
        return [dict(r) for r in await cur.fetchall()]

async def db_is_banned(tg_id: int) -> bool:
    if is_admin(tg_id):
        return False
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT banned FROM users WHERE tg_id=?", (tg_id,))
        row = await cur.fetchone()
        return bool(row and row[0])

async def db_set_banned(tg_id: int, banned: bool):
    if is_admin(tg_id):
        return
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE users SET banned=? WHERE tg_id=?", (1 if banned else 0, tg_id))
        await db.commit()

def _banned_text() -> str:
    return (
        f"⛔ <b>ACCESS RESTRICTED</b>\n"
        f"{DIV}\n"
        f"<blockquote>🚫 Your account has been banned by the admin.\n"
        f"If you believe this is a mistake, contact support.</blockquote>"
    )

def _credit_badge(rem: int) -> str:
    if rem >= 900:
        if _FREE_MODE:
            return "♾ Free Mode"
        return "⭐ Unlimited"
    return f"💳 Credits: {rem}/{_DAILY_LIMIT}"

async def _clear_credit_msg(ctx: ContextTypes.DEFAULT_TYPE, chat_id: int):
    mid = ctx.user_data.pop("credit_msg_id", None)
    if mid:
        try:
            await ctx.bot.delete_message(chat_id=chat_id, message_id=mid)
        except Exception:
            pass

async def _notify_credit(ctx: ContextTypes.DEFAULT_TYPE, chat_id: int, rem: int):
    """Animated, engaging single living credit notification (replaces previous one; never floods)."""
    if rem >= 900:
        return
    await _clear_credit_msg(ctx, chat_id)
    try:
        # Frame 1: energetic animated pulse
        frame1 = apply_premium_emojis(f"⚡ <b>−1 Credit</b>  ·  💫 <i>Updating balance...</i>")
        sent = await ctx.bot.send_message(
            chat_id=chat_id,
            text=frame1,
            parse_mode=ParseMode.HTML,
            disable_notification=True,
        )
        ctx.user_data["credit_msg_id"] = sent.message_id
        await asyncio.sleep(0.35)

        # Frame 2: sleek animated final card
        if _DAILY_LIMIT <= 10:
            bar = ("💖" * max(0, rem)) + ("·" * max(0, _DAILY_LIMIT - rem))
            bar_line = f"\n{bar}"
        else:
            bar_line = ""
        if rem == 0:
            head = f"🛑 <b>Credits Empty!</b>  <code>0/{_DAILY_LIMIT}</code>"
            sub = "💎 <i>Upgrade or come back tomorrow!</i>"
        elif rem == 1:
            head = f"🔥 <b>Last Credit Left!</b>  <code>1/{_DAILY_LIMIT}</code>"
            sub = "✨ <i>Use it wisely!</i>"
        else:
            head = f"💳 <b>Credit Used</b>  <code>−1</code>  ·  <b>{rem}/{_DAILY_LIMIT}</b> left"
            sub = "⚡ <i>Enjoy surfing!</i>"
        frame2 = apply_premium_emojis(f"<blockquote>{head}{bar_line}\n{sub}</blockquote>")
        await ctx.bot.edit_message_text(
            chat_id=chat_id,
            message_id=sent.message_id,
            text=frame2,
            parse_mode=ParseMode.HTML,
        )
    except Exception:
        pass

async def db_consume_credit(tg_id: int) -> tuple[bool, int]:
    """Return (allowed, remaining_after). Admins, active subscribers & Free Mode don't lose credits."""
    if is_admin(tg_id) or _FREE_MODE:
        return True, 999
    u = await db_get_user(tg_id)
    now = int(time.time())
    if (u.get("plan_expires_at") or 0) > now:
        return True, 999
    used = int(u.get("daily_used") or 0)
    bonus = int(u.get("bonus_credits") or 0)
    if used < _DAILY_LIMIT:
        used += 1
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute(
                "UPDATE users SET daily_used=?, last_reset_date=? WHERE tg_id=?",
                (used, _today_ist(), tg_id),
            )
            await db.commit()
        return True, max(0, _DAILY_LIMIT - used) + bonus
    if bonus > 0:
        bonus -= 1
        async with aiosqlite.connect(DB_PATH) as db:
            await db.execute("UPDATE users SET bonus_credits=? WHERE tg_id=?", (bonus, tg_id))
            await db.commit()
        return True, bonus
    return False, 0

async def db_list_plans() -> list[dict]:
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM plans ORDER BY days ASC")
        return [dict(r) for r in await cur.fetchall()]

async def db_get_plan(plan_id: int):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM plans WHERE id=?", (plan_id,))
        row = await cur.fetchone()
        return dict(row) if row else None

async def db_update_plan_price(plan_id: int, price: str):
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE plans SET price=? WHERE id=?", (price, plan_id))
        await db.commit()

async def db_generate_code(plan_name: str, days: int) -> str:
    code = f"VPP-{secrets.token_hex(2).upper()}-{secrets.token_hex(2).upper()}"
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute(
            "INSERT INTO redeem_codes (code, plan_name, days, created_at) VALUES (?,?,?,?)",
            (code, plan_name, days, int(time.time())),
        )
        await db.commit()
    return code

async def db_redeem_code(tg_id: int, code: str) -> tuple[bool, str, int]:
    code = code.strip().upper()
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute("SELECT * FROM redeem_codes WHERE code=?", (code,))
        row = await cur.fetchone()
        if not row:
            return False, "Invalid redeem code.", 0
        if row["used_by"]:
            return False, "This code has already been used.", 0
        now = int(time.time())
        cur_u = await db.execute("SELECT plan_expires_at FROM users WHERE tg_id=?", (tg_id,))
        u_row = await cur_u.fetchone()
        base = max(now, int((u_row["plan_expires_at"] if u_row else 0) or 0))
        new_exp = base + int(row["days"]) * 86400
        await db.execute("UPDATE redeem_codes SET used_by=?, used_at=? WHERE code=?", (tg_id, now, code))
        await db.execute(
            "UPDATE users SET plan_name=?, plan_expires_at=? WHERE tg_id=?",
            (row["plan_name"], new_exp, tg_id),
        )
        await db.commit()
        return True, row["plan_name"], new_exp

async def db_grant_plan(tg_id: int, plan_name: str, days: int):
    now = int(time.time())
    exp = now + days * 86400 if days > 0 else 0
    pname = plan_name if days > 0 else ""
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("UPDATE users SET plan_name=?, plan_expires_at=? WHERE tg_id=?", (pname, exp, tg_id))
        await db.commit()

async def db_all_user_ids() -> list[int]:
    async with aiosqlite.connect(DB_PATH) as db:
        cur = await db.execute("SELECT tg_id FROM users")
        return [r[0] for r in await cur.fetchall()]

async def db_list_users(offset: int = 0, limit: int = USERS_PER_PAGE):
    async with aiosqlite.connect(DB_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(
            "SELECT * FROM users ORDER BY last_seen DESC LIMIT ? OFFSET ?", (limit, offset)
        )
        rows = [dict(r) for r in await cur.fetchall()]
        cur2 = await db.execute("SELECT COUNT(*) FROM users")
        total = (await cur2.fetchone())[0]
        return rows, total

async def db_register_user(tg_id, username):
    now = int(time.time())
    async with aiosqlite.connect(DB_PATH) as db:
        await db.execute("""
            INSERT INTO users (tg_id, username, first_seen, last_seen)
            VALUES (?,?,?,?)
            ON CONFLICT(tg_id) DO UPDATE SET
              username=excluded.username, last_seen=excluded.last_seen""",
            (tg_id, username or "", now, now))
        await db.commit()

# ─── HELPERS ───────────────────────────────────────────────────────────────

def is_admin(tg_id: int) -> bool:
    return tg_id in ADMIN_IDS

def emoji_tag(key: str) -> str:
    """legacy helper kept for compatibility"""
    return ""

def human_time(epoch: int) -> str:
    if not epoch:
        return "—"
    dt = datetime.fromtimestamp(epoch, tz=timezone.utc)
    return dt.strftime("%d %b %Y, %I:%M %p UTC")

def cookie_status(expires_at: int) -> str:
    now = int(time.time())
    if now >= expires_at:
        return "EXPIRED"
    rem = expires_at - now
    d, rem = divmod(rem, 86400)
    h, rem = divmod(rem, 3600)
    m, _ = divmod(rem, 60)
    return f"valid ({d}d {h}h {m}m left)"

async def safe_edit(msg, text, **kw):
    from telegram.error import BadRequest
    kw.setdefault("parse_mode", ParseMode.HTML)
    text = apply_premium_emojis(text)
    try:
        return await msg.edit_text(text, **kw)
    except BadRequest as e:
        if "not modified" in str(e).lower():
            return msg
        try:
            return await msg.reply_text(text, **kw)
        except Exception:
            return None
    except Exception:
        return None

async def send_rich(target, text, **kw):
    kw.setdefault("parse_mode", ParseMode.HTML)
    return await target.reply_text(apply_premium_emojis(text), **kw)

async def _edit_panel(ctx: ContextTypes.DEFAULT_TYPE, update: Update, text: str, reply_markup=None):
    """Update the single active bot message in-place instead of spamming new messages."""
    from telegram.error import BadRequest
    text = apply_premium_emojis(text)
    chat_id = ctx.user_data.get("panel_chat_id")
    msg_id = ctx.user_data.get("panel_msg_id")
    if chat_id and msg_id:
        try:
            await ctx.bot.edit_message_text(
                chat_id=chat_id,
                message_id=msg_id,
                text=text,
                parse_mode=ParseMode.HTML,
                reply_markup=reply_markup,
                disable_web_page_preview=True,
            )
            return
        except BadRequest as e:
            if "not modified" in str(e).lower():
                return
        except Exception:
            pass
    sent = await update.effective_message.reply_text(
        text,
        parse_mode=ParseMode.HTML,
        reply_markup=reply_markup,
        disable_web_page_preview=True,
    )
    ctx.user_data["panel_chat_id"] = sent.chat_id
    ctx.user_data["panel_msg_id"] = sent.message_id

def _save_panel(ctx: ContextTypes.DEFAULT_TYPE, msg):
    if msg:
        ctx.user_data["panel_chat_id"] = msg.chat_id
        ctx.user_data["panel_msg_id"] = msg.message_id

async def typing(update, ctx, seconds=1.0):
    try:
        await ctx.bot.send_chat_action(
            chat_id=update.effective_chat.id,
            action=ChatAction.TYPING)
        await asyncio.sleep(seconds)
    except Exception:
        pass

# ─── LOGIN FLOW (admin sets cookie) ────────────────────────────────────────

def _admin_keyboard():
    maint_label = "🛑 Maintenance: ON" if _MAINTENANCE else "✅ Maintenance: OFF"
    maint_style = "danger" if _MAINTENANCE else "success"
    free_label = "🟢 Free Mode: ON" if _FREE_MODE else "⚡ Free Mode: OFF"
    free_style = "success" if _FREE_MODE else "primary"
    return InlineKeyboardMarkup([
        [styled_button("🔑 Login as Admin", callback_data="admin_login", style="primary")],
        [
            styled_button("👥 All Cookies", callback_data="admin_cookies", style="primary"),
            styled_button("📊 Status", callback_data="admin_status", style="success"),
        ],
        [
            styled_button("👥 User Management", callback_data="adm:umgmt", style="primary"),
            styled_button("⭐ Plans & Codes", callback_data="adm:plans", style="primary"),
        ],
        [
            styled_button("💬 Tickets", callback_data="atk:open:0", style="primary"),
            styled_button("💌 Confessions", callback_data="adm:conf:pending:0", style="success"),
        ],
        [styled_button("📜 Audit Logs & Top Users", callback_data="adm:audit", style="success")],
        [
            styled_button(f"⚙️ Limit: {_DAILY_LIMIT}/day", callback_data="adm:setlimit", style="primary"),
            styled_button(free_label, callback_data="adm:toggle_free", style=free_style),
        ],
        [styled_button(maint_label, callback_data="admin_toggle_maint", style=maint_style)],
        [styled_button("↩️ User Menu", callback_data="user_home", style="danger")],
    ])

def _user_keyboard(is_admin_user: bool = False):
    rows = [
        [
            styled_button("🎓 Student Data", callback_data="stud:home", style="primary"),
            styled_button("👥 Faculty Data", callback_data="fac:home", style="success"),
        ],
        [
            styled_button("💌 Confessions", callback_data="conf:home", style="danger"),
        ],
        [
            styled_button("⭐ Plans", callback_data="usr:plans", style="success"),
            styled_button("🎟 Redeem Code", callback_data="usr:redeem", style="primary"),
        ],
        [
            styled_button("💬 Help & Support", callback_data="sup:home", style="primary"),
            styled_button("📊 Status", callback_data="user_status", style="success"),
        ],
    ]
    if is_admin_user:
        rows.append([styled_button("🛡 Admin Panel", callback_data="admin_home", style="danger")])
    return InlineKeyboardMarkup(rows)

def _maint_text() -> str:
    return (
        f"🛑 <b>SYSTEM UNDER MAINTENANCE</b> ⚡\n"
        f"{DIV}\n"
        f"<blockquote>"
        f"⚙️ VPP Bot is currently being upgraded by the admin.\n"
        f"⏳ Please check back shortly!"
        f"</blockquote>"
    )

def _is_maint_blocked(user_id: int) -> bool:
    return _MAINTENANCE and not is_admin(user_id)

def _fmt_user_link(user_id: int, username: str) -> str:
    label = f"@{html.escape(username)}" if username else f"User {user_id}"
    return f'<a href="tg://user?id={user_id}">{label}</a> (<code>{user_id}</code>)'

def _fmt_thread(messages_json: str, viewer: str = "user") -> str:
    try:
        msgs = json.loads(messages_json or "[]")
    except Exception:
        msgs = []
    if not msgs:
        return "<i>No messages yet.</i>"
    lines = []
    for m in msgs[-10:]:
        who = "👤 You" if (m.get("from") == "user" and viewer == "user") else (
            "👑 Admin" if m.get("from") == "admin" else "👤 User"
        )
        lines.append(f"<b>{who}:</b> {html.escape(str(m.get('text') or ''))}")
    return "\n".join(lines)

async def cmd_admin(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id):
        await send_rich(update.message, "⛔ <b>Access Denied</b>\n<i>This panel is restricted to admins only.</i>")
        return

    cookie = await db_get_cookie()
    if cookie:
        text = (
            f"🛡 <b>VPP BOT • ADMIN PANEL</b>\n"
            f"{DIV}\n"
            f"<blockquote>"
            f"🔐 <b>Active Session</b>\n"
            f"👤 <code>{html.escape(cookie['email'])}</code>\n"
            f"🆔 UID: <code>{cookie['uid']}</code> · Type: <code>{cookie['user_type']}</code>\n"
            f"📅 {cookie_status(cookie['expires_at'])}"
            f"</blockquote>\n"
            f"{DIV}\n"
            f"✨ <i>Select an action below:</i>"
        )
    else:
        text = (
            f"🛡 <b>VPP BOT • ADMIN PANEL</b>\n"
            f"{DIV}\n"
            f"<blockquote>"
            f"⚠️ <b>No Active Session</b>\n"
            f"❌ No cookie saved yet — please login first."
            f"</blockquote>\n"
            f"{DIV}\n"
            f"✨ <i>Select an action below:</i>"
        )
    await send_rich(update.message, text, reply_markup=_admin_keyboard())

async def cb_admin_home(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    cookie = await db_get_cookie()
    if cookie:
        text = (
            f"🛡 <b>VPP BOT • ADMIN PANEL</b>\n"
            f"{DIV}\n"
            f"<blockquote>"
            f"🔐 <b>Active Session</b>\n"
            f"👤 <code>{html.escape(cookie['email'])}</code>\n"
            f"🆔 UID: <code>{cookie['uid']}</code> · Type: <code>{cookie['user_type']}</code>\n"
            f"📅 {cookie_status(cookie['expires_at'])}"
            f"</blockquote>\n"
            f"{DIV}\n"
            f"✨ <i>Select an action below:</i>"
        )
    else:
        text = (
            f"🛡 <b>VPP BOT • ADMIN PANEL</b>\n"
            f"{DIV}\n"
            f"<blockquote>"
            f"⚠️ <b>No Active Session</b>\n"
            f"❌ No cookie saved yet — please login first."
            f"</blockquote>\n"
            f"{DIV}\n"
            f"✨ <i>Select an action below:</i>"
        )
    await safe_edit(q.message, text, reply_markup=_admin_keyboard())

async def cb_admin_login(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        await safe_edit(q.message, "⛔ <b>Access Denied</b>")
        return ConversationHandler.END
    await safe_edit(
        q.message,
        f"🔑 <b>ADMIN LOGIN</b>\n"
        f"{DIV}\n"
        f"📧 Send the admin <b>email address</b>:\n\n"
        f"<i>Use /cancel to abort anytime.</i>",
    )
    return ASK_EMAIL

async def got_email(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    ctx.user_data["email"] = update.message.text.strip()
    await send_rich(
        update.message,
        f"📧 <b>Email:</b> <code>{html.escape(ctx.user_data['email'])}</code>\n"
        f"{DIV}\n"
        f"🔐 Now send the <b>password</b>:\n"
        f"<i>Your message will be deleted immediately for security.</i>",
    )
    return ASK_PASS

async def got_password(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    email = ctx.user_data.get("email", "")
    password = update.message.text.strip()
    try:
        await update.message.delete()
    except Exception:
        pass

    msg = await send_rich(update.message, "⏳ <b>Authenticating with VPP Server...</b>")
    try:
        async with httpx.AsyncClient(timeout=20, follow_redirects=True) as c:
            r = await c.post(LOGIN_URL,
                             json={"email": email, "password": password})
        if r.status_code != 200:
            await safe_edit(msg, f"❌ <b>Login Failed</b>\n⚠️ HTTP Status: <code>{r.status_code}</code>")
            return ConversationHandler.END
        data = r.json()
        token = data.get("token")
        if not token:
            await safe_edit(msg, "❌ <b>Login Failed</b>\n⚠️ No token returned by server.")
            return ConversationHandler.END
        # decode jwt payload (no verify)
        import base64
        try:
            seg = token.split(".")[1]
            payload = json.loads(
                base64.urlsafe_b64decode(seg + "=" * (-len(seg) % 4)))
        except Exception:
            payload = {}
        uid = data.get("uid") or payload.get("uid")
        user_type = data.get("user_type") or payload.get("user_type")
        base = data.get("base") or ""
        issued_at = payload.get("iat", int(time.time()))
        expires_at = payload.get("exp", issued_at + 604800)

        await db_save_cookie(email, token, uid, user_type, base,
                             issued_at, expires_at)
        asyncio.create_task(_load_faculty_cache(force=True))
        await safe_edit(
            msg,
            f"✅ <b>COOKIE SAVED SUCCESSFULLY</b>\n"
            f"{DIV}\n"
            f"<blockquote>"
            f"👤 <b>Account:</b> <code>{html.escape(email)}</code>\n"
            f"🆔 UID: <code>{uid}</code> · Type: <code>{user_type}</code> · Base: <code>{base}</code>\n"
            f"📅 Expires: <code>{human_time(expires_at)}</code>\n"
            f"⏳ Status: <b>{cookie_status(expires_at)}</b>"
            f"</blockquote>",
            reply_markup=_admin_keyboard(),
        )
    except Exception as e:
        await safe_edit(msg, f"❌ <b>Error:</b> <code>{html.escape(str(e)[:200])}</code>")
    return ConversationHandler.END

async def cancel_login(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    await send_rich(update.message, "🛑 <b>Login cancelled.</b>")
    return ConversationHandler.END

# ─── ADMIN PANEL CALLBACKS ─────────────────────────────────────────────────

async def cb_admin_cookies(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    rows = await db_all_cookies()
    back_kb = InlineKeyboardMarkup([[styled_button("↩️ Back to Admin", callback_data="admin_home", style="primary")]])
    if not rows:
        await safe_edit(q.message, "⚠️ <b>No cookies saved yet.</b>", reply_markup=back_kb)
        return
    blocks = []
    for r in rows:
        blocks.append(
            f"<blockquote>"
            f"👤 <code>{html.escape(r['email'])}</code>\n"
            f"🆔 UID: <code>{r['uid']}</code> · Type: <code>{r['user_type']}</code>\n"
            f"⏳ {cookie_status(r['expires_at'])}"
            f"</blockquote>"
        )
    text = f"👥 <b>SAVED COOKIES ({len(rows)})</b>\n{DIV}\n" + "\n".join(blocks)
    await safe_edit(q.message, text, reply_markup=back_kb)

async def cb_admin_status(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    back_kb = InlineKeyboardMarkup([[styled_button("↩️ Back to Admin", callback_data="admin_home", style="primary")]])
    cookie = await db_get_cookie()
    if not cookie:
        await safe_edit(q.message, "❌ <b>No active cookie configured.</b>", reply_markup=back_kb)
        return
    text = (
        f"📊 <b>SYSTEM STATUS</b>\n"
        f"{DIV}\n"
        f"<blockquote>"
        f"👤 <b>Account:</b> <code>{html.escape(cookie['email'])}</code>\n"
        f"🆔 UID: <code>{cookie['uid']}</code> · Type: <code>{cookie['user_type']}</code>\n"
        f"📅 Issued: <code>{human_time(cookie['issued_at'])}</code>\n"
        f"📅 Expires: <code>{human_time(cookie['expires_at'])}</code>\n"
        f"⏳ Health: <b>{cookie_status(cookie['expires_at'])}</b>"
        f"</blockquote>"
    )
    await safe_edit(q.message, text, reply_markup=back_kb)

# ─── HIGH-SPEED POOLED HTTP CLIENT & CACHES ────────────────────────────────
_HTTP_CLIENT: httpx.AsyncClient = None
_TG_FILE_ID_CACHE: "OrderedDict[str, tuple[str, bool]]" = OrderedDict()
_TG_FILE_ID_MAX = 200

def _get_http() -> httpx.AsyncClient:
    global _HTTP_CLIENT
    if _HTTP_CLIENT is None or _HTTP_CLIENT.is_closed:
        _HTTP_CLIENT = httpx.AsyncClient(
            timeout=20.0,
            follow_redirects=True,
            limits=httpx.Limits(max_keepalive_connections=30, max_connections=60),
        )
    return _HTTP_CLIENT

def _cache_file_id(url: str, file_id: str, is_img: bool):
    _TG_FILE_ID_CACHE[url] = (file_id, is_img)
    _TG_FILE_ID_CACHE.move_to_end(url)
    while len(_TG_FILE_ID_CACHE) > _TG_FILE_ID_MAX:
        _TG_FILE_ID_CACHE.popitem(last=False)

# ─── USER PANEL ────────────────────────────────────────────────────────────

async def _vpp_home_text(user_id: int) -> str:
    now = int(time.time())
    if is_admin(user_id):
        quota_line = "👑 <b>Access: UNLIMITED (Admin)</b>"
    else:
        u = await db_get_user(user_id)
        exp = int(u.get("plan_expires_at") or 0)
        if exp > now:
            quota_line = f"⭐ <b>Plan: {html.escape(u.get('plan_name') or 'Active')}</b> · <b>{cookie_status(exp)}</b>"
        else:
            left = max(0, _DAILY_LIMIT - int(u.get("daily_used") or 0))
            quota_line = f"⚡ <b>DAILY SEARCHES LEFT: {left}/{_DAILY_LIMIT}</b>"
    return (
        f"🤖 <b>VPP BOT • STUDENT INTELLIGENCE</b> ⚡\n"
        f"{DIV}\n"
        f"<blockquote>{quota_line}</blockquote>\n"
        f"<blockquote>"
        f"🚀 <b>Instant Student Lookup Engine</b> 🔥\n"
        f"🎯 Search by <b>Name</b> or <b>VID</b>\n"
        f"📊 Full Profile · Education · Finance · Docs"
        f"</blockquote>\n"
        f"{DIV}\n"
        f"✨ <i>Example:</i> <code>VUxfxxxxxxx</code> or <code>Rahul</code>\n"
        f"👇 <i>Tap Search below to begin:</i>"
    )

def _clear_awaits(ctx: ContextTypes.DEFAULT_TYPE):
    for k in (
        "awaiting_search", "awaiting_ticket_new", "awaiting_ticket_reply",
        "awaiting_admin_reply", "awaiting_redeem", "awaiting_broadcast",
        "awaiting_plan_price", "awaiting_daily_limit", "awaiting_fac_bday",
        "awaiting_fac_search", "awaiting_fac_sal_search",
        "awaiting_conf_sender", "awaiting_conf_target", "awaiting_conf_msg",
        "awaiting_dm_target", "awaiting_dm_text", "awaiting_gift_credits",
    ):
        ctx.user_data[k] = None if k != "awaiting_search" else False

async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    u = update.effective_user
    if await db_is_banned(u.id):
        await send_rich(update.message, _banned_text())
        return
    if _is_maint_blocked(u.id):
        await send_rich(update.message, _maint_text())
        return
    _clear_awaits(ctx)
    await db_register_user(u.id, u.username)
    text = await _vpp_home_text(u.id)
    sent = await send_rich(update.message, text, reply_markup=_user_keyboard(is_admin(u.id)))
    _save_panel(ctx, sent)

async def cb_user_home(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if await db_is_banned(q.from_user.id):
        await safe_edit(q.message, _banned_text())
        return
    if _is_maint_blocked(q.from_user.id):
        await safe_edit(q.message, _maint_text())
        return
    _clear_awaits(ctx)
    await _clear_credit_msg(ctx, q.message.chat_id)
    _save_panel(ctx, q.message)
    text = await _vpp_home_text(q.from_user.id)
    if q.message.photo or q.message.document:
        try:
            await q.message.delete()
        except Exception:
            pass
        sent = await send_rich(q.message, text, reply_markup=_user_keyboard(is_admin(q.from_user.id)))
        _save_panel(ctx, sent)
        return
    await safe_edit(q.message, text, reply_markup=_user_keyboard(is_admin(q.from_user.id)))

async def _limit_reached_view(ctx: ContextTypes.DEFAULT_TYPE, target_msg, is_edit_panel: bool = False, update: Update = None):
    plans = await db_list_plans()
    plan_lines = "\n".join(f"• <b>{html.escape(p['name'])}</b> — <code>{html.escape(p['price'])}</code>" for p in plans)
    text = (
        f"🛑 <b>DAILY LIMIT REACHED ({_DAILY_LIMIT}/{_DAILY_LIMIT})</b>\n{DIV}\n"
        f"<blockquote>"
        f"⏳ Your <b>{_DAILY_LIMIT} free daily credits</b> are over.\n"
        f"📅 Come back tomorrow for fresh credits, or upgrade below!"
        f"</blockquote>\n"
        f"<blockquote>⭐ <b>AVAILABLE PLANS</b>\n{plan_lines}</blockquote>"
    )
    kb = InlineKeyboardMarkup([
        [styled_button("🎟 Redeem Code", callback_data="usr:redeem", style="primary")],
        [styled_button("💬 Contact Admin", callback_data="sup:home", style="success")],
        [styled_button("↩️ Menu", callback_data="user_home", style="danger")],
    ])
    if is_edit_panel and update:
        await _edit_panel(ctx, update, text, reply_markup=kb)
    else:
        await safe_edit(target_msg, text, reply_markup=kb)

async def cb_stud_home(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if await db_is_banned(q.from_user.id):
        await safe_edit(q.message, _banned_text())
        return
    if _is_maint_blocked(q.from_user.id):
        await safe_edit(q.message, _maint_text())
        return
    _clear_awaits(ctx)
    await _clear_credit_msg(ctx, q.message.chat_id)
    _save_panel(ctx, q.message)
    students = await load_cache()
    total_txt = f"<b>{len(students)}</b> students indexed" if students else "Ready to search"
    text = (
        f"🎓 <b>STUDENT DATA DASHBOARD</b> ⚡\n"
        f"{DIV}\n"
        f"<blockquote>📊 {total_txt}\n"
        f"🔍 Search directly by <b>Name / VID</b> or browse by <b>Branch → Year → Gender</b>.</blockquote>\n"
        f"{DIV}\n"
        f"👇 <i>Choose an option below:</i>"
    )
    kb = InlineKeyboardMarkup([
        [
            styled_button("🔍 Search Name/VID", callback_data="search_student", style="primary"),
            styled_button("📁 Browse Data", callback_data="stud:browse", style="success"),
        ],
        [styled_button("↩️ Back to Menu", callback_data="user_home", style="danger")],
    ])
    if q.message.photo or q.message.document:
        try:
            await q.message.delete()
        except Exception:
            pass
        sent = await send_rich(q.message, text, reply_markup=kb)
        _save_panel(ctx, sent)
        return
    await safe_edit(q.message, text, reply_markup=kb)

async def cb_stud_browse(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if await db_is_banned(q.from_user.id):
        await safe_edit(q.message, _banned_text())
        return
    if _is_maint_blocked(q.from_user.id):
        await safe_edit(q.message, _maint_text())
        return
    _clear_awaits(ctx)
    students = await load_cache()
    if not students:
        await safe_edit(
            q.message,
            f"⚠️ <b>No student cache loaded yet.</b>\n<i>Try searching first to build the cache.</i>",
            reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Back", callback_data="stud:home", style="danger")]]),
        )
        return
    branches = sorted({(_clean(s.get("bname")) or "Other") for s in students})
    ctx.user_data["br_branches"] = branches
    rows = [
        [styled_button(f"🏫 {b[:32]}", callback_data=f"stud:br:{i}", style=("primary" if i % 2 == 0 else "success"))]
        for i, b in enumerate(branches)
    ]
    rows.append([styled_button("👥 All Branches", callback_data="stud:br:all", style="primary")])
    rows.append([styled_button("↩️ Back", callback_data="stud:home", style="danger")])
    await safe_edit(
        q.message,
        f"📁 <b>BROWSE STUDENTS • STEP 1/3</b>\n{DIV}\n<blockquote>🏫 Select a <b>Branch</b>:</blockquote>",
        reply_markup=InlineKeyboardMarkup(rows),
    )

async def cb_stud_br_branch(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    sel = q.data.split(":", 2)[2]
    students = await load_cache()
    branches = ctx.user_data.get("br_branches") or sorted({(_clean(s.get("bname")) or "Other") for s in students})
    if sel == "all":
        ctx.user_data["br_branch"] = "ALL"
        filtered = students
        b_label = "All Branches"
    else:
        b_name = branches[int(sel)]
        ctx.user_data["br_branch"] = b_name
        filtered = [s for s in students if (_clean(s.get("bname")) or "Other") == b_name]
        b_label = b_name
    years = sorted({(_clean(s.get("academic_year")) or "Unknown") for s in filtered}, reverse=True)
    ctx.user_data["br_years"] = years
    rows = [
        [styled_button(f"📅 {y}", callback_data=f"stud:yr:{i}", style=("primary" if i % 2 == 0 else "success"))]
        for i, y in enumerate(years)
    ]
    rows.append([styled_button("📅 All Years", callback_data="stud:yr:all", style="primary")])
    rows.append([styled_button("↩️ Back", callback_data="stud:browse", style="danger")])
    await safe_edit(
        q.message,
        f"📁 <b>BROWSE STUDENTS • STEP 2/3</b>\n{DIV}\n"
        f"<blockquote>🏫 Branch: <b>{html.escape(b_label)}</b>\n📅 Select an <b>Academic Year</b>:</blockquote>",
        reply_markup=InlineKeyboardMarkup(rows),
    )

async def cb_stud_br_year(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    sel = q.data.split(":", 2)[2]
    years = ctx.user_data.get("br_years") or []
    if sel == "all":
        ctx.user_data["br_year"] = "ALL"
        y_label = "All Years"
    else:
        y_name = years[int(sel)]
        ctx.user_data["br_year"] = y_name
        y_label = y_name
    b_label = ctx.user_data.get("br_branch", "ALL")
    rows = [
        [
            styled_button("👤 Male", callback_data="stud:gn:0", style="primary"),
            styled_button("👤 Female", callback_data="stud:gn:1", style="success"),
        ],
        [styled_button("👥 All Genders", callback_data="stud:gn:all", style="primary")],
        [styled_button("↩️ Back", callback_data="stud:browse", style="danger")],
    ]
    await safe_edit(
        q.message,
        f"📁 <b>BROWSE STUDENTS • STEP 3/3</b>\n{DIV}\n"
        f"<blockquote>🏫 Branch: <b>{html.escape(b_label)}</b>\n"
        f"📅 Year: <b>{html.escape(y_label)}</b>\n"
        f"✨ Select <b>Gender</b>:</blockquote>",
        reply_markup=InlineKeyboardMarkup(rows),
    )

async def cb_stud_br_gender(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    gn = q.data.split(":", 2)[2]
    ctx.user_data["br_gender"] = gn
    students = await load_cache()
    b_sel = ctx.user_data.get("br_branch", "ALL")
    y_sel = ctx.user_data.get("br_year", "ALL")
    filtered = [
        s for s in students
        if (b_sel == "ALL" or (_clean(s.get("bname")) or "Other") == b_sel)
        and (y_sel == "ALL" or (_clean(s.get("academic_year")) or "Unknown") == y_sel)
        and (gn == "all" or str(s.get("gender_id")) == gn)
    ]
    ctx.user_data["br_results"] = filtered
    await _render_browse_page(q, ctx, 0)

async def _render_browse_page(q, ctx: ContextTypes.DEFAULT_TYPE, page: int):
    hits = ctx.user_data.get("br_results") or []
    if not hits:
        await safe_edit(
            q.message,
            f"❌ <b>No students found</b> for the selected filters.",
            reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Browse Again", callback_data="stud:browse", style="danger")]]),
        )
        return
    total = len(hits)
    total_pages = max(1, (total + BROWSE_PER_PAGE - 1) // BROWSE_PER_PAGE)
    page = max(0, min(page, total_pages - 1))
    start = page * BROWSE_PER_PAGE
    chunk = hits[start:start + BROWSE_PER_PAGE]
    rows = []
    for offset, s in enumerate(chunk):
        idx = start + offset
        nm = _clean(s.get("name") or "Unknown")[:26]
        vid = _clean(s.get("stud_clg_id") or "")
        lbl = f"🎓 {nm}" + (f" • {vid}" if vid else "")
        rows.append([styled_button(lbl, callback_data=f"stud:bview:{idx}", style=("primary" if offset % 2 == 0 else "success"))])
    nav = []
    if page > 0:
        nav.append(styled_button("⬅️ Prev", callback_data=f"stud:bp:{page - 1}", style="primary"))
    if page < total_pages - 1:
        nav.append(styled_button("Next ➡️", callback_data=f"stud:bp:{page + 1}", style="primary"))
    if nav:
        rows.append(nav)
    rows.append([
        styled_button("🔁 Change Filters", callback_data="stud:browse", style="success"),
        styled_button("↩️ Back", callback_data="stud:home", style="danger"),
    ])
    b_lbl = ctx.user_data.get("br_branch", "ALL")
    y_lbl = ctx.user_data.get("br_year", "ALL")
    g_map = {"0": "Male", "1": "Female", "all": "All"}
    g_lbl = g_map.get(ctx.user_data.get("br_gender", "all"), "All")
    text = (
        f"🎓 <b>STUDENT LIST ({total})</b>\n{DIV}\n"
        f"🏫 {html.escape(b_lbl)} · 📅 {html.escape(y_lbl)} · {g_lbl}\n"
        f"📄 Page <b>{page + 1}/{total_pages}</b> · <i>Tap any student to open profile:</i>"
    )
    await safe_edit(q.message, text, reply_markup=InlineKeyboardMarkup(rows))

async def cb_stud_br_page(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    page = int(q.data.split(":")[2])
    await _render_browse_page(q, ctx, page)

async def cb_stud_br_view(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if await db_is_banned(q.from_user.id):
        await q.answer("Banned!", show_alert=True)
        return
    hits = ctx.user_data.get("br_results") or []
    try:
        idx = int(q.data.split(":")[2])
        s = hits[idx]
    except Exception:
        await q.answer("Selection expired.", show_alert=True)
        return
    allowed, rem = await db_consume_credit(q.from_user.id)
    if not allowed:
        await q.answer(f"Daily limit reached ({_DAILY_LIMIT}/{_DAILY_LIMIT})!", show_alert=True)
        await _limit_reached_view(ctx, q.message)
        return
    await q.answer(_credit_badge(rem))
    await _notify_credit(ctx, q.message.chat_id, rem)
    await db_log_action(
        q.from_user.id, q.from_user.username, "Student Browse",
        f"{_clean(s.get('name')) or 'Unknown'} ({_clean(s.get('stud_clg_id')) or '—'})",
    )
    ctx.user_data["entity_type"] = "student"
    ctx.user_data["current_student"] = s
    ctx.user_data["last_docs"] = _extract_docs(s)
    page = idx // BROWSE_PER_PAGE
    back_cb = f"stud:bp:{page}"
    ctx.user_data["current_back"] = back_cb
    text, kb = format_student_tab(s, "overview", back_cb)
    _save_panel(ctx, q.message)
    await safe_edit(q.message, text, reply_markup=kb, disable_web_page_preview=True)

async def cb_search_student(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if await db_is_banned(q.from_user.id):
        await safe_edit(q.message, _banned_text())
        return
    if _is_maint_blocked(q.from_user.id):
        await safe_edit(q.message, _maint_text())
        return
    _clear_awaits(ctx)
    ctx.user_data["awaiting_search"] = True
    _save_panel(ctx, q.message)
    back_kb = InlineKeyboardMarkup([[styled_button("↩️ Back", callback_data="stud:home", style="danger")]])
    text = (
        f"🔍 <b>SEARCH STUDENT</b> ⚡\n"
        f"{DIV}\n"
        f"<blockquote>"
        f"🎯 Enter a <b>Name</b> or <b>VID</b>:\n"
        f"✨ Name: <code>Rahul</code>\n"
        f"🎓 VID: <code>VUxFxxxxxxx</code>"
        f"</blockquote>\n"
        f"🛡️ <i>Letters, numbers & spaces only.</i>"
    )
    if q.message.photo or q.message.document:
        try:
            await q.message.delete()
        except Exception:
            pass
        sent = await send_rich(q.message, text, reply_markup=back_kb)
        _save_panel(ctx, sent)
        return
    await safe_edit(q.message, text, reply_markup=back_kb)

async def cb_user_status(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    uid = q.from_user.id
    if await db_is_banned(uid):
        await safe_edit(q.message, _banned_text())
        return
    back_kb = InlineKeyboardMarkup([[styled_button("↩️ Back to Menu", callback_data="user_home", style="primary")]])
    u = await db_get_user(uid)
    now = int(time.time())
    exp = int(u.get("plan_expires_at") or 0)
    if is_admin(uid):
        cred_line = "👑 <b>Plan:</b> Admin (Unlimited)"
    elif _FREE_MODE:
        cred_line = "♾ <b>Mode:</b> Free for All (No credits needed!)"
    elif exp > now:
        cred_line = f"⭐ <b>Plan:</b> {html.escape(u.get('plan_name') or 'Active')} ({cookie_status(exp)})"
    else:
        used = int(u.get("daily_used") or 0)
        rem = max(0, _DAILY_LIMIT - used)
        bonus = int(u.get("bonus_credits") or 0)
        b_txt = f" (+<b>{bonus}</b> gifted)" if bonus > 0 else ""
        cred_line = f"💳 <b>Credits Today:</b> <code>{rem}/{_DAILY_LIMIT}</code>{b_txt} remaining"
    cookie = await db_get_cookie()
    if not cookie or cookie["expires_at"] <= now:
        await safe_edit(
            q.message,
            f"❌ <b>SYSTEM OFFLINE</b>\n{DIV}\n<blockquote>{cred_line}</blockquote>\n<i>Service is temporarily unavailable. Please try again later.</i>",
            reply_markup=back_kb,
        )
        return
    await safe_edit(
        q.message,
        f"✅ <b>SYSTEM ONLINE</b>\n"
        f"{DIV}\n"
        f"<blockquote>"
        f"⚡ All search services are running smoothly.\n"
        f"{cred_line}"
        f"</blockquote>",
        reply_markup=back_kb,
    )

# ─── STUDENT SEARCH (IN-MEMORY FAST CACHE) ─────────────────────────────────

_STUDENTS_CACHE: list = []
_CACHE_MTIME: float = 0.0

def _index_students(rows: list) -> list:
    for s in rows:
        s["_q_name"] = (s.get("name") or "").lower()
        s["_q_vid"] = (s.get("stud_clg_id") or "").lower()
    return rows

async def load_cache() -> list:
    global _STUDENTS_CACHE, _CACHE_MTIME
    if not CACHE_PATH.exists():
        return []
    try:
        mtime = CACHE_PATH.stat().st_mtime
        if _STUDENTS_CACHE and mtime == _CACHE_MTIME:
            return _STUDENTS_CACHE
        data = json.loads(CACHE_PATH.read_text(encoding="utf-8"))
        _STUDENTS_CACHE = _index_students(data)
        _CACHE_MTIME = mtime
        return _STUDENTS_CACHE
    except Exception:
        return []

async def build_cache(update, ctx) -> list:
    cookie = await db_get_cookie()
    if not cookie:
        await update.message.reply_text("❌ no cookie — admin must login")
        return []
    if cookie["expires_at"] <= int(time.time()):
        await update.message.reply_text("❌ cookie expired — admin re-login")
        return []

    msg = await update.message.reply_text("⏳ fetching students (first time)...")
    H = {"Authorization": f"Bearer {cookie['token']}"}
    all_students = []
    try:
        async with httpx.AsyncClient(timeout=HTTP_TIMEOUT,
                                     follow_redirects=True) as c:
            for ay in YEAR_RANGE:
                r = await c.get(APPS_URL, headers=H,
                                params={"academicYear": ay})
                if r.status_code == 200:
                    all_students.extend(
                        r.json().get("applications", []))
                else:
                    await safe_edit(msg, f"❌ ay={ay} HTTP {r.status_code}")
                    return []
        seen, uniq = set(), []
        for s in all_students:
            sid = s.get("sid")
            if sid and sid not in seen:
                seen.add(sid)
                uniq.append(s)
        CACHE_PATH.write_text(json.dumps(uniq, ensure_ascii=False),
                              encoding="utf-8")
        await safe_edit(msg, f"✅ cached {len(uniq)} students")
        return uniq
    except Exception as e:
        await safe_edit(msg, f"❌ error: {html.escape(str(e)[:200])}")
        return []

def match_student(s: dict, q: str) -> bool:
    ql = q.strip().lower()
    return ql in s.get("_q_name", "") or ql in s.get("_q_vid", "")

def _clean(val) -> str:
    if val is None:
        return ""
    s = str(val).strip()
    return "" if s.upper() in ("", "NA", "NULL", "NONE") else s

def _fmt_date(val) -> str:
    s = _clean(val)
    if not s:
        return "—"
    return s.split("T", 1)[0]

def _doc_label(key: str) -> str:
    mapping = {
        "photo": "Photo",
        "signature": "Signature",
        "parentSignature": "Parent Sign",
        "aadhar_card": "Aadhaar Card",
        "apaar_id": "APAAR ID",
        "ssc_marksheet": "SSC Marksheet",
        "hsc_marksheet": "HSC Marksheet",
        "dep_marksheet": "Diploma Marksheet",
        "cap_allotment_letter": "CAP Allotment",
        "fc_center_varification": "FC Verification",
        "lc": "Leaving Cert",
        "mht_cet_score_card": "MHT-CET Card",
        "jee_score_card": "JEE Score Card",
        "caste_certificate": "Caste Certificate",
        "caste_validation": "Caste Validity",
        "domicile": "Domicile",
        "ration_card": "Ration Card",
        "scholarship_form": "Scholarship Form",
        "back_passbook": "Bank Passbook",
        "income_certificate": "Income Certificate",
        "fee_reciept": "Fee Receipt",
        "college_admission_letter": "Admission Letter",
        "nonCreamy": "Non-Creamy",
        "ews_pro": "EWS Certificate",
        "antiragging_form": "Anti-Ragging Form",
        "gap_cert": "Gap Certificate",
        "bank_loan_approval": "Bank Loan Approval",
        "cancelled_app_document": "Cancelled App Doc",
        "sem1_marksheet": "Sem 1 Marksheet",
        "sem2_marksheet": "Sem 2 Marksheet",
        "sem3_marksheet": "Sem 3 Marksheet",
        "sem4_marksheet": "Sem 4 Marksheet",
        "sem5_marksheet": "Sem 5 Marksheet",
        "sem6_marksheet": "Sem 6 Marksheet",
        "sem7_marksheet": "Sem 7 Marksheet",
        "sem8_marksheet": "Sem 8 Marksheet",
    }
    return mapping.get(key, key.replace("_url", "").replace("_link", "").replace("_", " ").title())

_DOC_KEYS_ORDER = [
    "photo", "signature", "parentSignature", "aadhar_card", "apaar_id",
    "ssc_marksheet", "hsc_marksheet", "dep_marksheet",
    "cap_allotment_letter", "fc_center_varification", "college_admission_letter", "lc",
    "mht_cet_score_card", "jee_score_card",
    "caste_certificate", "caste_validation", "nonCreamy", "ews_pro",
    "domicile", "income_certificate", "ration_card", "scholarship_form",
    "back_passbook", "fee_reciept", "bank_loan_approval",
    "antiragging_form", "gap_cert", "cancelled_app_document",
    "sem1_marksheet", "sem2_marksheet", "sem3_marksheet", "sem4_marksheet",
    "sem5_marksheet", "sem6_marksheet", "sem7_marksheet", "sem8_marksheet",
]
_DOC_KEYS = set(_DOC_KEYS_ORDER)
_VPP_UPLOADS_BASE = f"{VPP}/api/security/view/uploads/"

def _extract_docs(s: dict) -> list[tuple[str, str]]:
    docs = []
    seen_keys = set()
    for k in _DOC_KEYS_ORDER:
        v = s.get(k)
        if not isinstance(v, str):
            continue
        cv = v.strip()
        if not cv or cv.upper() in ("NA", "NULL", "NONE"):
            continue
        if cv.startswith(("http://", "https://")):
            docs.append((_doc_label(k), cv))
            seen_keys.add(k)
        elif re.search(r"\.(jpe?g|png|webp|pdf)$", cv, re.I):
            docs.append((_doc_label(k), f"{_VPP_UPLOADS_BASE}{cv}"))
            seen_keys.add(k)
    for k, v in s.items():
        if k in seen_keys or not isinstance(v, str):
            continue
        cv = v.strip()
        if not cv or cv.upper() in ("NA", "NULL", "NONE"):
            continue
        if cv.startswith(("http://", "https://")):
            docs.append((_doc_label(k), cv))
    return docs

def _doc_emoji(label: str) -> str:
    low = label.lower()
    if "photo" in low:
        return "📷"
    if "sign" in low:
        return "✍️"
    if "aadhaar" in low:
        return "🪪"
    if "marksheet" in low or "ssc" in low or "hsc" in low or "sem" in low:
        return "🎓"
    if "passbook" in low or "bank" in low:
        return "🏦"
    if "fee" in low or "receipt" in low:
        return "🧾"
    if "allotment" in low or "admission" in low or "leaving" in low:
        return "📜"
    if "cet" in low or "jee" in low or "score" in low:
        return "🎯"
    if "domicile" in low or "caste" in low or "income" in low or "non-creamy" in low or "validity" in low:
        return "🛡️"
    if "ration" in low or "apaar" in low:
        return "🆔"
    return "📁"

def _docs_kb(
    docs: list[tuple[str, str]],
    active_idx: int = -1,
    back_cb: str = "tab:overview",
    search_cb: str = "search_student",
) -> InlineKeyboardMarkup:
    rows = []
    doc_btns = [
        styled_button(
            f"{'✅ ' if i == active_idx else _doc_emoji(lbl) + ' '}{lbl}",
            callback_data=f"doc:{i}",
            style="primary",
        )
        for i, (lbl, _) in enumerate(docs)
    ]
    for i in range(0, len(doc_btns), 2):
        rows.append(doc_btns[i:i + 2])
    rows.append([
        styled_button("🔍 Search Another", callback_data=search_cb, style="success"),
        styled_button("↩️ Back", callback_data=back_cb, style="danger"),
    ])
    return InlineKeyboardMarkup(rows)

def _student_tabs_kb(active_tab: str, doc_count: int, back_cb: str) -> InlineKeyboardMarkup:
    def tab_btn(label: str, tab: str, color: str):
        prefix = "✅ " if active_tab == tab else ""
        return styled_button(f"{prefix}{label}", callback_data=f"tab:{tab}", style=color)

    rows = [
        [tab_btn("⚡ Overview", "overview", "primary"), tab_btn("🪪 Personal", "personal", "success")],
        [tab_btn("🏡 Address", "address", "primary"), tab_btn("🎓 Education", "edu", "success")],
        [tab_btn("💰 Finance", "finance", "primary"), tab_btn(f"📁 Docs ({doc_count})", "docs", "primary")],
        [
            styled_button("🔍 Search Another", callback_data="search_student", style="success"),
            styled_button("↩️ Back", callback_data=back_cb, style="danger"),
        ],
    ]
    return InlineKeyboardMarkup(rows)

def format_student_tab(s: dict, tab: str = "overview", back_cb: str = "user_home") -> tuple[str, InlineKeyboardMarkup]:
    name = html.escape(_clean(s.get("name")) or "—")
    vuid = html.escape(_clean(s.get("stud_clg_id")) or "—")
    docs = _extract_docs(s)

    def _add(lines: list, emoji: str, label: str, val, code: bool = False):
        cv = _clean(val)
        if not cv:
            return
        safe_v = html.escape(cv)
        lines.append(f"{emoji} <b>{label}:</b> <code>{safe_v}</code>" if code else f"{emoji} <b>{label}:</b> {safe_v}")

    def _yn(val) -> str:
        cv = _clean(val)
        if cv in ("1", "true", "True", "yes", "YES"):
            return "Yes"
        if cv in ("0", "false", "False", "no", "NO"):
            return "No"
        return cv

    header = f"👤 <b>{name}</b>\n🎓 <code>{vuid}</code>\n{DIV}\n"

    if tab == "personal":
        lines = []
        full_parts = [p for p in [_clean(s.get("first_name")), _clean(s.get("middle_name")), _clean(s.get("last_name"))] if p]
        if full_parts:
            _add(lines, "👤", "Full Name", " ".join(full_parts))
        _add(lines, "👤", "Mother Name", s.get("mother_name"))
        if _clean(s.get("dob")):
            _add(lines, "📅", "DOB", _fmt_date(s.get("dob")), code=True)
        _add(lines, "📍", "Birth Place", s.get("place_of_birth"))
        _add(lines, "✨", "Religion", s.get("religion"))
        _add(lines, "🏷", "Community", s.get("communitee"))
        _add(lines, "🏷", "Minority", s.get("minority"))
        _add(lines, "🏷", "Caste", s.get("caste"))
        _add(lines, "🏷", "Sub-Caste", s.get("sub_caste"))
        _add(lines, "🌐", "Nationality", s.get("nationality"))
        ms = _clean(s.get("married_status"))
        if ms:
            _add(lines, "✨", "Marital Status", "Married" if ms == "1" else ("Unmarried" if ms == "0" else ms))
        _add(lines, "📱", "Phone", s.get("contact"), code=True)
        _add(lines, "📱", "Landline", s.get("landline_number"), code=True)
        _add(lines, "📧", "Email", s.get("email"), code=True)
        _add(lines, "🪪", "Aadhaar", s.get("aadhar_number"), code=True)
        _add(lines, "🆔", "PAN", s.get("pan"), code=True)
        _add(lines, "🆔", "APAAR ID", s.get("apar_id"), code=True)
        _add(lines, "🆔", "ERN", s.get("ern"), code=True)
        _add(lines, "🆔", "Domicile No", s.get("domicile_number"), code=True)
        _add(lines, "🔥", "Blood Group", s.get("blood_group"))
        _add(lines, "👤", "Guardian Relation", s.get("guardian_relation"))
        _add(lines, "🏷", "Child Number", s.get("child_number"))
        _add(lines, "🏠", "Parent Domicile", _yn(s.get("is_parent_have_domicile")))
        body = f"🪪 <b>PERSONAL DETAILS</b>\n<blockquote>" + ("\n".join(lines) if lines else "No personal details available.") + "</blockquote>"
        return header + body, _student_tabs_kb(tab, len(docs), back_cb)

    if tab == "address":
        lines = []
        _add(lines, "📍", "Building", s.get("building_number"))
        _add(lines, "📍", "Street", s.get("street_name"))
        _add(lines, "📍", "Landmark", s.get("landmark"))
        _add(lines, "📍", "Address", s.get("address"))
        _add(lines, "🏡", "City", s.get("city"))
        _add(lines, "🌐", "State", s.get("state"))
        _add(lines, "🏷", "Pincode", s.get("pincode"), code=True)
        body = f"🏡 <b>ADDRESS DETAILS</b>\n<blockquote>" + ("\n".join(lines) if lines else "No address details available.") + "</blockquote>"
        return header + body, _student_tabs_kb(tab, len(docs), back_cb)

    if tab == "edu":
        blocks = []
        ssc = []
        _add(ssc, "📖", "Board", s.get("ssc_name_of_board"))
        _add(ssc, "📅", "Passing Year", s.get("ssc_passing_year"), code=True)
        _add(ssc, "🆔", "Seat No", s.get("ssc_seat_number"), code=True)
        if _clean(s.get("ssc_marks")) or _clean(s.get("ssc_total_marks")):
            tot = _clean(s.get("ssc_total_marks"))
            mk = _clean(s.get("ssc_marks")) or "—"
            ssc.append(f"🎯 <b>Marks:</b> <code>{html.escape(mk + (f'/{tot}' if tot else ''))}</code>")
        if _clean(s.get("ssc_percentage")):
            ssc.append(f"📊 <b>Percentage:</b> <code>{html.escape(_clean(s.get('ssc_percentage')))}%</code>")
        if ssc:
            blocks.append("<blockquote>📖 <b>SSC (10th)</b>\n" + "\n".join(ssc) + "</blockquote>")

        hsc = []
        _add(hsc, "🎓", "Board", s.get("hsc_name_of_board"))
        _add(hsc, "📅", "Passing Year", s.get("hsc_passing_year"), code=True)
        _add(hsc, "🆔", "Seat No", s.get("hsc_seat_year"), code=True)
        if _clean(s.get("hsc_marks")) or _clean(s.get("hsc_total_marks")):
            tot = _clean(s.get("hsc_total_marks"))
            mk = _clean(s.get("hsc_marks")) or "—"
            hsc.append(f"🎯 <b>Marks:</b> <code>{html.escape(mk + (f'/{tot}' if tot else ''))}</code>")
        if _clean(s.get("hsc_percentage")):
            hsc.append(f"📊 <b>Percentage:</b> <code>{html.escape(_clean(s.get('hsc_percentage')))}%</code>")
        pcm_items = []
        if _clean(s.get("physics_score_in_hsc")):
            pcm_items.append(f"P:{_clean(s.get('physics_score_in_hsc'))}")
        if _clean(s.get("chemistry_score_in_hsc")):
            pcm_items.append(f"C:{_clean(s.get('chemistry_score_in_hsc'))}")
        if _clean(s.get("maths_score_hsc")):
            pcm_items.append(f"M:{_clean(s.get('maths_score_hsc'))}")
        if pcm_items:
            hsc.append(f"⚡ <b>PCM:</b> <code>{' | '.join(pcm_items)}</code>")
        bio = _clean(s.get("bio_marks"))
        if bio and bio not in ("0", "00"):
            _add(hsc, "✨", "Biology", bio, code=True)
        _add(hsc, "📖", "Vocational Subject", s.get("vocational_subject"))
        _add(hsc, "🎯", "Vocational Score", s.get("vocational_total_score_hsc"), code=True)
        if hsc:
            blocks.append("<blockquote>🎓 <b>HSC (12th)</b>\n" + "\n".join(hsc) + "</blockquote>")

        dip = []
        _add(dip, "🏫", "College", s.get("dep_clg_name"))
        _add(dip, "📖", "Board", s.get("dip_board"))
        _add(dip, "📅", "Passing Year", s.get("dep_passing_year"), code=True)
        _add(dip, "🆔", "Seat No", s.get("dep_seat"), code=True)
        _add(dip, "🎯", "Marks", s.get("dep_marks"), code=True)
        _add(dip, "📊", "Percentage", s.get("dep_per"), code=True)
        _add(dip, "⭐", "CGPI", s.get("dep_cgpi"), code=True)
        if dip:
            blocks.append("<blockquote>🏫 <b>DIPLOMA</b>\n" + "\n".join(dip) + "</blockquote>")

        body = "🎓 <b>ACADEMIC HISTORY</b>\n" + ("\n".join(blocks) if blocks else "<blockquote>No education details available.</blockquote>")
        return header + body, _student_tabs_kb(tab, len(docs), back_cb)

    if tab == "finance":
        lines = []
        _add(lines, "🏦", "Bank", s.get("bank_name"))
        _add(lines, "🔑", "Account No", s.get("bank_account_number"), code=True)
        _add(lines, "⭐", "Scholarship", s.get("received_scholership"))
        body = f"🏦 <b>BANK DETAILS</b>\n<blockquote>" + ("\n".join(lines) if lines else "No bank details available.") + "</blockquote>"
        return header + body, _student_tabs_kb(tab, len(docs), back_cb)

    if tab == "docs":
        body = (
            f"📁 <b>DOCUMENTS ({len(docs)})</b> ✨\n"
            f"<blockquote>👇 <i>Tap any document below to view it right here:</i></blockquote>"
        )
        return header + body, _docs_kb(docs)

    # Default: overview
    lines = []
    _add(lines, "🏫", "Branch", s.get("bname"))
    _add(lines, "📖", "Program", s.get("programm_name"))
    _add(lines, "🆔", "GR Number", s.get("gr_number"), code=True)
    _add(lines, "📅", "Academic Year", s.get("academic_year"), code=True)
    if _clean(s.get("date_of_admission")):
        _add(lines, "📅", "Admitted Date", _fmt_date(s.get("date_of_admission")), code=True)
    _add(lines, "🏫", "Last College", s.get("last_college_attended"))
    _add(lines, "📱", "Phone", s.get("contact"), code=True)
    _add(lines, "✅", "Admitted", _yn(s.get("is_admitted")))
    _add(lines, "🚀", "Final Submit", _yn(s.get("final_submit")))
    if _clean(s.get("cancelled_app")) == "1":
        _add(lines, "🛑", "Cancelled", "Yes")
        _add(lines, "📅", "Cancelled Date", _fmt_date(s.get("cancelled_app_date")), code=True)
    _add(lines, "⭐", "Scholarship", s.get("received_scholership"))
    _add(lines, "🛡️", "Handicap", s.get("physically_handicap"))
    _add(lines, "🛡️", "Defence", s.get("defence_status"))
    _add(lines, "🎓", "Higher Degree", s.get("HDegree"))
    _add(lines, "🏆", "Prize Details", s.get("details_of_prize"))
    _add(lines, "✨", "Special Talent", s.get("speacial_talent"))
    body = f"⚡ <b>PROFILE OVERVIEW</b>\n<blockquote>" + ("\n".join(lines) if lines else "No details available.") + "</blockquote>"
    return header + body, _student_tabs_kb("overview", len(docs), back_cb)

def _build_picker_markup(hits: list) -> InlineKeyboardMarkup:
    rows = []
    for idx, s in enumerate(hits[:15]):
        name = (s.get("name") or "Unknown").strip()[:28]
        vuid = (s.get("stud_clg_id") or "").strip()
        label = f"👤 {name}" + (f" • {vuid}" if vuid else "")
        rows.append([styled_button(label, callback_data=f"pick:{idx}", style=("primary" if idx % 2 == 0 else "success"))])
    rows.append([
        styled_button("🔍 Search Another", callback_data="search_student", style="success"),
        styled_button("↩️ Menu", callback_data="user_home", style="danger"),
    ])
    return InlineKeyboardMarkup(rows)

def _sanitize_query(raw: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9\s]", "", raw or "")
    return re.sub(r"\s+", " ", cleaned).strip()

async def handle_search(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    try:
        u = update.effective_user
        if await db_is_banned(u.id):
            try:
                await update.message.delete()
            except Exception:
                pass
            await _edit_panel(ctx, update, _banned_text())
            return
        if _is_maint_blocked(u.id):
            try:
                await update.message.delete()
            except Exception:
                pass
            await _edit_panel(ctx, update, _maint_text())
            return

        raw_text = (update.message.text or "").strip()

        # ── User Confession Step 1: Private sender name ──
        if ctx.user_data.get("awaiting_conf_sender"):
            try:
                await update.message.delete()
            except Exception:
                pass
            if len(raw_text) < 2:
                await _edit_panel(
                    ctx, update,
                    "💗 <i>Please enter a valid name (at least 2 letters).</i>",
                    reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data="conf:home", style="danger")]]),
                )
                return
            ctx.user_data["conf_sender"] = raw_text[:80]
            ctx.user_data["awaiting_conf_sender"] = False
            ctx.user_data["awaiting_conf_target"] = True
            await _edit_panel(
                ctx, update,
                f"💘 <b>CONFESSION • STEP 2/3</b> ✨\n{DIV}\n"
                f"<blockquote>🌹 Who is your heart beating for?\n"
                f"Send your <b>crush's name</b> (e.g. <i>First name / Branch / Year</i>) 🙈</blockquote>",
                reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data="conf:home", style="danger")]]),
            )
            return

        # ── User Confession Step 2: Crush / target name ──
        if ctx.user_data.get("awaiting_conf_target"):
            try:
                await update.message.delete()
            except Exception:
                pass
            if len(raw_text) < 2:
                await _edit_panel(
                    ctx, update,
                    "💗 <i>Please enter at least 2 letters for the name.</i>",
                    reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data="conf:home", style="danger")]]),
                )
                return
            ctx.user_data["conf_target"] = raw_text[:80]
            ctx.user_data["awaiting_conf_target"] = False
            ctx.user_data["awaiting_conf_msg"] = True
            await _edit_panel(
                ctx, update,
                f"💌 <b>CONFESSION • STEP 3/3</b> 💖\n{DIV}\n"
                f"<blockquote>🥰 <i>\"Sometimes the heart sees what is invisible to the eye.\"</i>\n\n"
                f"Write your heartfelt message for <b>{html.escape(raw_text[:60])}</b> 💕\n"
                f"<i>Your identity stays 100% hidden & anonymous!</i> 🤫</blockquote>",
                reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data="conf:home", style="danger")]]),
            )
            return

        # ── User Confession Step 3: Romantic message ──
        if ctx.user_data.get("awaiting_conf_msg"):
            try:
                await update.message.delete()
            except Exception:
                pass
            if len(raw_text) < 5:
                await _edit_panel(
                    ctx, update,
                    "💗 <i>Write a few more words from your heart (at least 5 characters) 💕</i>",
                    reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data="conf:home", style="danger")]]),
                )
                return
            sender_name = ctx.user_data.pop("conf_sender", "")
            target_name = ctx.user_data.pop("conf_target", "")
            ctx.user_data["awaiting_conf_msg"] = False
            await db_create_confession(u.id, u.username, sender_name, target_name, raw_text)
            await _edit_panel(
                ctx, update,
                f"💖 <b>CONFESSION SENT!</b> 🌹\n{DIV}\n"
                f"<blockquote>✨ <i>\"The sweetest secrets are whispered with love.\"</i>\n\n"
                f"💌 Your confession has been safely sent for <b>admin verification</b>.\n"
                f"🤫 Once approved, it will appear <b>anonymously</b> on the Confessions wall — "
                f"<b>your name will NEVER be shown!</b> 💕</blockquote>",
                reply_markup=InlineKeyboardMarkup([
                    [styled_button("💖 Confession Wall", callback_data="conf:read:0", style="success")],
                    [styled_button("↩️ Confessions Home", callback_data="conf:home", style="primary")],
                ]),
            )
            return

        # ── Admin Gift Credits amount ──
        if ctx.user_data.get("awaiting_gift_credits") and is_admin(u.id):
            try:
                await update.message.delete()
            except Exception:
                pass
            target = ctx.user_data.pop("awaiting_gift_credits", None)
            if not target or not raw_text.isdigit() or int(raw_text) <= 0:
                await _edit_panel(
                    ctx, update,
                    "⚠️ <i>Please enter a valid positive number of credits.</i>",
                    reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Back to Users", callback_data="adm:users:0", style="danger")]]),
                )
                return
            tid, page = target
            amt = int(raw_text)
            new_bonus = await db_gift_credits(tid, amt)
            try:
                await ctx.bot.send_message(
                    chat_id=tid,
                    text=apply_premium_emojis(
                        f"🎉 <b>GIFT RECEIVED!</b> ✨\n{DIV}\n"
                        f"<blockquote>💖 Admin gifted you <b>+{amt} bonus credits</b>!\n"
                        f"💳 Your gifted balance: <b>{new_bonus} credits</b>\n"
                        f"<i>Enjoy surfing VPP Bot!</i> 🚀</blockquote>"
                    ),
                    parse_mode=ParseMode.HTML,
                )
            except Exception:
                pass
            await _edit_panel(
                ctx, update,
                f"✅ <b>Gifted +{amt} credits</b> to <code>{tid}</code>!\n💳 New bonus balance: <b>{new_bonus}</b>",
                reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Back to Users", callback_data=f"adm:users:{page}", style="primary")]]),
            )
            return

        # ── Admin DM Step 1: Find user by ID or @username ──
        if ctx.user_data.get("awaiting_dm_target") and is_admin(u.id):
            try:
                await update.message.delete()
            except Exception:
                pass
            ctx.user_data["awaiting_dm_target"] = False
            hits = await db_find_users(raw_text, 10)
            if not hits:
                await _edit_panel(
                    ctx, update,
                    f"❌ No bot user found for <code>{html.escape(raw_text)}</code>.",
                    reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Back", callback_data="adm:dm", style="danger")]]),
                )
                return
            if len(hits) == 1:
                t = hits[0]
                ctx.user_data["dm_target_id"] = t["tg_id"]
                ctx.user_data["awaiting_dm_text"] = True
                await _edit_panel(
                    ctx, update,
                    f"✉️ <b>SEND MESSAGE</b>\n{DIV}\n"
                    f"<blockquote>To: {_fmt_user_link(t['tg_id'], t.get('username') or '')}\n"
                    f"Send the message you want to deliver:</blockquote>",
                    reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data="adm:dm", style="danger")]]),
                )
                return
            rows = [
                [styled_button(f"👤 @{h['username']}" if h.get("username") else f"👤 {h['tg_id']}", callback_data=f"adm:dmuser:{h['tg_id']}", style="primary")]
                for h in hits
            ]
            rows.append([styled_button("↩️ Back", callback_data="adm:dm", style="danger")])
            await _edit_panel(
                ctx, update,
                f"👥 <b>SELECT USER ({len(hits)})</b>\n{DIV}",
                reply_markup=InlineKeyboardMarkup(rows),
            )
            return

        # ── Admin DM Step 2: Deliver custom message ──
        if ctx.user_data.get("awaiting_dm_text") and is_admin(u.id):
            try:
                await update.message.delete()
            except Exception:
                pass
            tid = ctx.user_data.pop("dm_target_id", None)
            ctx.user_data["awaiting_dm_text"] = False
            if not tid or not raw_text:
                await _edit_panel(ctx, update, "⚠️ Cancelled.", reply_markup=_admin_keyboard())
                return
            try:
                await ctx.bot.send_message(
                    chat_id=tid,
                    text=apply_premium_emojis(f"📩 <b>MESSAGE FROM ADMIN</b>\n{DIV}\n<blockquote>{html.escape(raw_text)}</blockquote>"),
                    parse_mode=ParseMode.HTML,
                )
                await _edit_panel(
                    ctx, update,
                    f"✅ <b>Message delivered</b> to <code>{tid}</code>!",
                    reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Admin Panel", callback_data="admin_home", style="primary")]]),
                )
            except Exception as e:
                await _edit_panel(
                    ctx, update,
                    f"❌ <b>Failed to deliver</b> to <code>{tid}</code>: <code>{html.escape(str(e)[:120])}</code>",
                    reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Admin Panel", callback_data="admin_home", style="danger")]]),
                )
            return

        # ── User searching faculty salary slip by Name or Emp Code ──
        if ctx.user_data.get("awaiting_fac_sal_search"):
            ctx.user_data["awaiting_fac_sal_search"] = False
            sq = raw_text.lower()
            try:
                await update.message.delete()
            except Exception:
                pass
            if len(sq) < 2:
                await _edit_panel(
                    ctx, update,
                    "⚠️ <i>Please enter at least 2 letters of the faculty name or emp code.</i>",
                    reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Back", callback_data="fac:sal:0", style="danger")]]),
                )
                return
            allowed, rem = await db_consume_credit(u.id)
            if not allowed:
                await _limit_reached_view(ctx, None, is_edit_panel=True, update=update)
                return
            await _notify_credit(ctx, update.effective_chat.id, rem)
            await db_log_action(u.id, u.username, "Salary Slip Search", raw_text)
            month_code, slips = await _fetch_latest_salary_slips()
            if not slips:
                await _edit_panel(
                    ctx, update,
                    "❌ <b>No recent salary slips available right now.</b>",
                    reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Back", callback_data="fac:home", style="danger")]]),
                )
                return
            hits = [
                (i, r) for i, r in enumerate(slips)
                if sq in (r.get("name") or "").lower() or sq in (r.get("emp_code") or "").lower()
            ]
            if not hits:
                await _edit_panel(
                    ctx, update,
                    f"❌ <b>No salary slip found</b> for <code>{html.escape(raw_text)}</code> in <b>{html.escape(month_code)}</b>.",
                    reply_markup=InlineKeyboardMarkup([
                        [styled_button("🔍 Search Again", callback_data="fac:sal_search", style="primary")],
                        [styled_button("💰 Browse All", callback_data="fac:sal:0", style="success")],
                    ]),
                )
                return
            note = f"<i>{_credit_badge(rem)}</i>\n" if rem < 900 else ""
            if len(hits) == 1:
                text, kb = _format_salary_card(hits[0][1], back_cb="fac:sal:0")
                await _edit_panel(ctx, update, note + text, reply_markup=kb)
                return
            rows = []
            for idx, r in hits[:15]:
                nm = _clean(r.get("name") or "Unknown")[:26]
                net = r.get("final_net_pay") or r.get("net_pay") or 0
                rows.append([styled_button(f"👤 {nm} • ₹{net}", callback_data=f"fac:salview:{idx}", style="primary")])
            rows.append([
                styled_button("🔍 Search Again", callback_data="fac:sal_search", style="success"),
                styled_button("↩️ Back", callback_data="fac:sal:0", style="danger"),
            ])
            await _edit_panel(
                ctx, update,
                f"{note}💰 <b>{len(hits)} Matches</b> in <b>{html.escape(month_code)}</b>\n{DIV}\n👇 <i>Select a faculty member:</i>",
                reply_markup=InlineKeyboardMarkup(rows),
            )
            return

        # ── User searching faculty profile by Name (or ID) ──
        if ctx.user_data.get("awaiting_fac_search"):
            fq = raw_text
            try:
                await update.message.delete()
            except Exception:
                pass
            ctx.user_data["awaiting_fac_search"] = False
            if len(fq) < 2:
                await _edit_panel(
                    ctx, update,
                    "⚠️ <i>Please enter at least 2 letters of the faculty name.</i>",
                    reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Back", callback_data="fac:home", style="danger")]]),
                )
                return
            rows = await _load_faculty_cache()
            ql = fq.lower()
            hits = [r for r in rows if ql in r.get("_q_name", "") or ql in r.get("_q_id", "")]
            if not hits:
                await _edit_panel(
                    ctx, update,
                    f"❌ <b>No faculty found</b> for <code>{html.escape(fq)}</code>.",
                    reply_markup=InlineKeyboardMarkup([
                        [styled_button("🔍 Search Another", callback_data="fac:search", style="success")],
                        [styled_button("↩️ Back", callback_data="fac:home", style="danger")],
                    ]),
                )
                return
            allowed, rem = await db_consume_credit(u.id)
            if not allowed:
                await _limit_reached_view(ctx, None, is_edit_panel=True, update=update)
                return
            await _notify_credit(ctx, update.effective_chat.id, rem)
            await db_log_action(u.id, u.username, "Faculty Search", fq)
            note = f"<i>{_credit_badge(rem)}</i>\n" if rem < 900 else ""
            if len(hits) == 1:
                fac = hits[0]
                ctx.user_data["entity_type"] = "faculty"
                ctx.user_data["current_student"] = fac
                ctx.user_data["last_docs"] = _extract_faculty_docs(fac)
                text, kb = _format_faculty_card(fac)
                await _edit_panel(ctx, update, note + text, reply_markup=kb)
                return
            ctx.user_data["last_fac_hits"] = hits[:15]
            btns = []
            for idx, r in enumerate(hits[:15]):
                nm = (_clean(r.get("name")) or "Unknown")[:28]
                dept = (_clean(r.get("depart_name")) or _clean(r.get("dname")) or "").strip()[:16]
                lbl = f"👤 {nm}" + (f" • {dept}" if dept else "")
                btns.append([styled_button(lbl, callback_data=f"facpick:{idx}", style="primary")])
            btns.append([
                styled_button("🎓 Search Another", callback_data="fac:search", style="success"),
                styled_button("↩️ Menu", callback_data="user_home", style="danger"),
            ])
            await _edit_panel(
                ctx, update,
                f"🎯 <b>{len(hits)} Faculty Found</b> for <code>{html.escape(fq)}</code>\n{DIV}\n"
                f"👇 <i>Choose a faculty member to view full details:</i>",
                reply_markup=InlineKeyboardMarkup(btns),
            )
            return

        # ── User searching faculty birthday & work anniversary ──
        if ctx.user_data.get("awaiting_fac_bday"):
            fq = (update.message.text or "").strip().lower()
            try:
                await update.message.delete()
            except Exception:
                pass
            ctx.user_data["awaiting_fac_bday"] = False
            fac_rows = await _load_faculty_cache()
            hits = [r for r in fac_rows if fq in r.get("_q_name", "")]
            kb = InlineKeyboardMarkup([
                [styled_button("🎉 Upcoming 10", callback_data="fac:bday", style="success")],
                [styled_button("🔍 Search Another", callback_data="fac:bday_search", style="primary")],
                [styled_button("↩️ Back to Menu", callback_data="user_home", style="danger")],
            ])
            if hits:
                blocks = []
                for r in hits[:10]:
                    nm = html.escape(_clean(r.get("name")) or "—")
                    dept = html.escape(_clean(r.get("depart_name")) or _clean(r.get("dname")) or "—")
                    dob = _clean(r.get("dob"))
                    jd = _clean(r.get("joining_date"))
                    lines = [f"👤 <b>{nm}</b>", f"🏫 {dept}"]
                    if dob:
                        nd, age, dl = _next_occasion(dob)
                        cd = _fmt_occasion_countdown(dl)
                        lines.append(f"🎉 <b>Next Birthday:</b> <code>{nd}</code> ({cd})" if cd else f"🎉 <b>Next Birthday:</b> <code>{nd}</code>")
                        lines.append(f"   <i>DOB: {_fmt_pretty_date(dob)}</i>")
                    if jd:
                        nd, yrs, dl = _next_occasion(jd)
                        cd = _fmt_occasion_countdown(dl)
                        yr_txt = f" · <b>{yrs} yr{'s' if yrs != 1 else ''}</b>" if yrs else ""
                        cd_txt = f" ({cd})" if cd else ""
                        lines.append(f"⭐ <b>Next Anniversary:</b> <code>{nd}</code>{yr_txt}{cd_txt}")
                        lines.append(f"   <i>Joined: {_fmt_pretty_date(jd)}</i>")
                    blocks.append("<blockquote>" + "\n".join(lines) + "</blockquote>")
                await _edit_panel(
                    ctx, update,
                    f"🎉 <b>FACULTY BIRTHDAYS & ANNIVERSARIES ({len(hits)})</b>\n{DIV}\n" + "\n".join(blocks),
                    reply_markup=kb,
                )
                return
            # Fallback to 30-day occasions endpoint
            rows = await _fetch_faculty_occasions()
            ohits = [r for r in rows if fq in (r.get("name") or "").lower()]
            if not ohits:
                await _edit_panel(
                    ctx, update,
                    f"❌ <b>No faculty found</b> for <code>{html.escape(fq)}</code>.",
                    reply_markup=kb,
                )
                return
            blocks = []
            for r in ohits[:10]:
                occ = html.escape(_clean(r.get("occasion")) or "Occasion")
                is_bday = "birth" in occ.lower()
                icon = "🎉" if is_bday else "⭐"
                yrs = _calc_years(r.get("source_date"), r.get("date")) if not is_bday else 0
                occ_txt = f"{occ} ({yrs} yr{'s' if yrs != 1 else ''})" if yrs else occ
                dept = html.escape(_clean(r.get("department")) or "—")
                blocks.append(
                    f"<blockquote>{icon} <b>{html.escape(_clean(r.get('name')))}</b>\n"
                    f"📅 <code>{_fmt_pretty_date(r.get('date'))}</code> · {occ_txt}\n"
                    f"🏫 {dept}</blockquote>"
                )
            await _edit_panel(
                ctx, update,
                f"🎯 <b>FACULTY OCCASIONS ({len(ohits)})</b>\n{DIV}\n" + "\n".join(blocks),
                reply_markup=kb,
            )
            return

        # ── Admin broadcast ──
        if ctx.user_data.get("awaiting_broadcast") and is_admin(u.id):
            btxt = (update.message.text or "").strip()
            try:
                await update.message.delete()
            except Exception:
                pass
            ctx.user_data["awaiting_broadcast"] = False
            if not btxt:
                return
            await _edit_panel(ctx, update, f"⏳ <b>Broadcasting to all users...</b>")
            uids = await db_all_user_ids()
            sent_ok, sent_fail = 0, 0
            payload = apply_premium_emojis(f"📢 <b>ANNOUNCEMENT</b>\n{DIV}\n<blockquote>{html.escape(btxt)}</blockquote>")
            for uid in uids:
                try:
                    await ctx.bot.send_message(chat_id=uid, text=payload, parse_mode=ParseMode.HTML)
                    sent_ok += 1
                except Exception:
                    sent_fail += 1
            await _edit_panel(
                ctx, update,
                f"✅ <b>BROADCAST COMPLETE</b>\n{DIV}\n"
                f"<blockquote>🚀 Delivered: <b>{sent_ok}</b>\n❌ Failed: <b>{sent_fail}</b></blockquote>",
                reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Admin Panel", callback_data="admin_home", style="danger")]]),
            )
            return

        # ── Admin edit plan price ──
        pid = ctx.user_data.get("awaiting_plan_price")
        if pid and is_admin(u.id):
            new_price = (update.message.text or "").strip()
            try:
                await update.message.delete()
            except Exception:
                pass
            ctx.user_data["awaiting_plan_price"] = None
            if new_price:
                if not new_price.startswith("₹"):
                    new_price = f"₹{new_price.lstrip('Rs.rs. ')}"
                await db_update_plan_price(pid, new_price)
            plan = await db_get_plan(pid)
            text, kb = _render_admin_plan(plan) if plan else ("⚠️ Plan not found.", _admin_keyboard())
            await _edit_panel(ctx, update, f"✅ <i>Price updated!</i>\n\n{text}", reply_markup=kb)
            return

        # ── Admin set free daily limit ──
        if ctx.user_data.get("awaiting_daily_limit") and is_admin(u.id):
            raw = (update.message.text or "").strip()
            try:
                await update.message.delete()
            except Exception:
                pass
            ctx.user_data["awaiting_daily_limit"] = False
            if raw.isdigit() and 0 <= int(raw) <= 500:
                global _DAILY_LIMIT
                _DAILY_LIMIT = int(raw)
                await db_set_setting("daily_free_limit", str(_DAILY_LIMIT))
                await _edit_panel(
                    ctx, update,
                    f"✅ <b>Free Daily Limit Updated:</b> <code>{_DAILY_LIMIT}</code> searches/day",
                    reply_markup=_admin_keyboard(),
                )
            else:
                await _edit_panel(
                    ctx, update,
                    "⚠️ <i>Enter a valid number (0–500).</i>",
                    reply_markup=_admin_keyboard(),
                )
            return

        # ── User redeeming a subscription code ──
        if ctx.user_data.get("awaiting_redeem"):
            code = (update.message.text or "").strip()
            try:
                await update.message.delete()
            except Exception:
                pass
            ctx.user_data["awaiting_redeem"] = False
            ok, info, new_exp = await db_redeem_code(u.id, code)
            if not ok:
                await _edit_panel(
                    ctx, update,
                    f"❌ <b>REDEEM FAILED</b>\n{DIV}\n<blockquote>{html.escape(info)}</blockquote>",
                    reply_markup=InlineKeyboardMarkup([
                        [styled_button("🎟 Try Again", callback_data="usr:redeem", style="primary")],
                        [styled_button("↩️ Back to Menu", callback_data="user_home", style="danger")],
                    ]),
                )
                return
            await _edit_panel(
                ctx, update,
                f"🎉 <b>PLAN ACTIVATED!</b> ⚡\n{DIV}\n"
                f"<blockquote>"
                f"⭐ <b>Plan:</b> {html.escape(info)}\n"
                f"📅 <b>Valid Until:</b> <code>{human_time(new_exp)}</code>\n"
                f"⏳ <b>Remaining:</b> {cookie_status(new_exp)}"
                f"</blockquote>",
                reply_markup=InlineKeyboardMarkup([
                    [styled_button("🔍 Search Student", callback_data="search_student", style="success")],
                    [styled_button("↩️ Menu", callback_data="user_home", style="primary")],
                ]),
            )
            return

        # ── Admin replying to a ticket ──
        admin_tid = ctx.user_data.get("awaiting_admin_reply")
        if admin_tid and is_admin(u.id):
            reply_txt = (update.message.text or "").strip()
            try:
                await update.message.delete()
            except Exception:
                pass
            if not reply_txt:
                return
            ctx.user_data["awaiting_admin_reply"] = None
            t = await db_get_ticket(admin_tid)
            if not t or t["status"] != "open":
                await _edit_panel(ctx, update, "⚠️ <b>Ticket is no longer open.</b>",
                                  reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Tickets", callback_data="atk:open:0", style="primary")]]))
                return
            await db_append_ticket_msg(admin_tid, "admin", reply_txt, "user")
            t = await db_get_ticket(admin_tid)
            try:
                await ctx.bot.send_message(
                    chat_id=t["user_id"],
                    text=apply_premium_emojis(
                        f"💬 <b>SUPPORT REPLY • Ticket #{admin_tid}</b> ⚡\n{DIV}\n"
                        f"<blockquote><b>👑 Admin:</b> {html.escape(reply_txt)}</blockquote>\n"
                        f"👇 <i>Open Help & Support to view or reply.</i>"
                    ),
                    parse_mode=ParseMode.HTML,
                    reply_markup=InlineKeyboardMarkup([
                        [styled_button("💬 Open Ticket", callback_data="sup:home", style="success")]
                    ]),
                )
            except Exception:
                pass
            text, kb = _render_admin_ticket(t)
            await _edit_panel(ctx, update, f"✅ <i>Reply sent!</i>\n\n{text}", reply_markup=kb)
            return

        # ── User creating a new ticket ──
        if ctx.user_data.get("awaiting_ticket_new"):
            msg_txt = (update.message.text or "").strip()
            try:
                await update.message.delete()
            except Exception:
                pass
            if len(msg_txt) < 3:
                await _edit_panel(ctx, update, "⚠️ <i>Please describe your issue (at least 3 characters).</i>",
                                  reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data="sup:home", style="danger")]]))
                return
            existing = await db_get_active_ticket(u.id)
            ctx.user_data["awaiting_ticket_new"] = False
            if existing:
                text, kb = _render_user_support(existing)
                await _edit_panel(ctx, update, text, reply_markup=kb)
                return
            tid = await db_create_ticket(u.id, u.username or "", msg_txt)
            t = await db_get_ticket(tid)
            for aid in ADMIN_IDS:
                try:
                    await ctx.bot.send_message(
                        chat_id=aid,
                        text=apply_premium_emojis(
                            f"🆕 <b>NEW SUPPORT TICKET #{tid}</b> 🔥\n{DIV}\n"
                            f"👤 {_fmt_user_link(u.id, u.username or '')}\n"
                            f"<blockquote>{html.escape(msg_txt[:400])}</blockquote>"
                        ),
                        parse_mode=ParseMode.HTML,
                        reply_markup=InlineKeyboardMarkup([
                            [styled_button(f"💬 Manage #{tid}", callback_data=f"atv:{tid}", style="primary")]
                        ]),
                    )
                except Exception:
                    pass
            text, kb = _render_user_support(t)
            await _edit_panel(ctx, update, text, reply_markup=kb)
            return

        # ── User replying to an open ticket (turn-locked) ──
        user_tid = ctx.user_data.get("awaiting_ticket_reply")
        if user_tid:
            msg_txt = (update.message.text or "").strip()
            try:
                await update.message.delete()
            except Exception:
                pass
            if len(msg_txt) < 2:
                await _edit_panel(ctx, update, "⚠️ <i>Reply is too short.</i>",
                                  reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Back", callback_data="sup:home", style="danger")]]))
                return
            ctx.user_data["awaiting_ticket_reply"] = None
            t = await db_get_ticket(user_tid)
            if not t or t["status"] != "open" or t["turn"] != "user":
                await _edit_panel(ctx, update, "⏳ <i>Waiting for admin reply before sending another message.</i>",
                                  reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Back", callback_data="sup:home", style="danger")]]))
                return
            await db_append_ticket_msg(user_tid, "user", msg_txt, "admin")
            t = await db_get_ticket(user_tid)
            for aid in ADMIN_IDS:
                try:
                    await ctx.bot.send_message(
                        chat_id=aid,
                        text=apply_premium_emojis(
                            f"💬 <b>NEW REPLY • Ticket #{user_tid}</b>\n{DIV}\n"
                            f"👤 {_fmt_user_link(u.id, u.username or '')}\n"
                            f"<blockquote>{html.escape(msg_txt[:400])}</blockquote>"
                        ),
                        parse_mode=ParseMode.HTML,
                        reply_markup=InlineKeyboardMarkup([
                            [styled_button(f"💬 Manage #{user_tid}", callback_data=f"atv:{user_tid}", style="primary")]
                        ]),
                    )
                except Exception:
                    pass
            text, kb = _render_user_support(t)
            await _edit_panel(ctx, update, text, reply_markup=kb)
            return

        if not ctx.user_data.get("awaiting_search"):
            try:
                await update.message.delete()
            except Exception:
                pass
            await _edit_panel(
                ctx,
                update,
                f"⚡ <b>VPP BOT • STUDENT HUB</b> 🤖\n{DIV}\n"
                f"<blockquote>👇 <i>Tap <b>Search Student</b> to start a new search.</i></blockquote>",
                reply_markup=InlineKeyboardMarkup([
                    [styled_button("🔍 Search Student", callback_data="search_student", style="primary")],
                    [styled_button("↩️ Menu", callback_data="user_home", style="danger")],
                ]),
            )
            return

        # Only handle student search if the user explicitly tapped Search Student
        if not ctx.user_data.get("awaiting_search"):
            return

        query = _sanitize_query(update.message.text or "")
        try:
            await update.message.delete()
        except Exception:
            pass

        if len(query) < 2:
            await _edit_panel(
                ctx,
                update,
                f"⚠️ <b>INVALID INPUT</b>\n{DIV}\n"
                f"<blockquote>Please enter at least <b>2 letters or numbers</b> (Name or VID).</blockquote>",
                reply_markup=InlineKeyboardMarkup([
                    [styled_button("↩️ Back to Menu", callback_data="user_home", style="danger")]
                ]),
            )
            return

        ctx.user_data["awaiting_search"] = False
        students = await load_cache()
        if not students:
            students = await build_cache(update, ctx)
            if not students:
                return

        ql = query.lower()
        hits = [s for s in students if ql in s.get("_q_name", "") or ql in s.get("_q_vid", "")]
        if not hits:
            await _edit_panel(
                ctx,
                update,
                f"❌ <b>NO MATCH FOUND</b>\n{DIV}\n"
                f"<blockquote>No student matched <code>{html.escape(query)}</code>.</blockquote>",
                reply_markup=InlineKeyboardMarkup([
                    [styled_button("🔍 Search Another", callback_data="search_student", style="success")],
                    [styled_button("↩️ Back to Menu", callback_data="user_home", style="danger")],
                ]),
            )
            return

        # Deduct 1 daily search credit for free users
        allowed, rem = await db_consume_credit(u.id)
        if not allowed:
            plans = await db_list_plans()
            plan_lines = "\n".join(f"• <b>{html.escape(p['name'])}</b> — <code>{html.escape(p['price'])}</code>" for p in plans)
            await _edit_panel(
                ctx,
                update,
                f"🛑 <b>DAILY LIMIT REACHED ({_DAILY_LIMIT}/{_DAILY_LIMIT})</b>\n{DIV}\n"
                f"<blockquote>"
                f"⏳ Your <b>{_DAILY_LIMIT} free daily searches</b> are over.\n"
                f"📅 Come back tomorrow for fresh credits, or upgrade below!"
                f"</blockquote>\n"
                f"<blockquote>⭐ <b>AVAILABLE PLANS</b>\n{plan_lines}</blockquote>",
                reply_markup=InlineKeyboardMarkup([
                    [styled_button("🎟 Redeem Code", callback_data="usr:redeem", style="primary")],
                    [styled_button("💬 Contact Admin", callback_data="sup:home", style="success")],
                    [styled_button("↩️ Menu", callback_data="user_home", style="danger")],
                ]),
            )
            return

        credit_note = ""
        if rem < 900:
            credit_note = f"⚡ <i>1 search credit used · Remaining today: <b>{rem}/{_DAILY_LIMIT}</b></i>\n"
        await _notify_credit(ctx, update.effective_chat.id, rem)
        await db_log_action(u.id, u.username, "Student Search", query)

        if len(hits) == 1:
            s = hits[0]
            ctx.user_data["entity_type"] = "student"
            ctx.user_data["current_student"] = s
            ctx.user_data["current_back"] = "user_home"
            ctx.user_data["last_docs"] = _extract_docs(s)
            text, kb = format_student_tab(s, "overview", "user_home")
            await _edit_panel(ctx, update, credit_note + text, reply_markup=kb)
            return

        ctx.user_data["last_hits"] = hits[:15]
        ctx.user_data["last_query"] = query
        extra = f"\n<i>Showing top 15 of {len(hits)} — narrow down your query.</i>" if len(hits) > 15 else ""
        await _edit_panel(
            ctx,
            update,
            f"{credit_note}🎯 <b>{len(hits)} STUDENTS FOUND</b> 🔥\n"
            f"🔍 Query: <code>{html.escape(query)}</code>\n"
            f"{DIV}\n"
            f"👇 <i>Choose a student to view details:</i>{extra}",
            reply_markup=_build_picker_markup(hits),
        )
    except Exception as e:
        await _edit_panel(
            ctx,
            update,
            f"⚠️ <b>Search Error:</b> <code>{html.escape(str(e)[:180])}</code>",
            reply_markup=InlineKeyboardMarkup([
                [styled_button("🔍 Search Another", callback_data="search_student", style="success")]
            ]),
        )

async def error_handler(update: object, ctx: ContextTypes.DEFAULT_TYPE):
    err = ctx.error
    err_str = str(err or "").lower()
    if any(k in err_str for k in ("query is too old", "query id is invalid", "message is not modified")):
        return
    if any(k in err_str for k in ("connecterror", "networkerror", "timed out", "readtimeout", "pooltimeout")):
        print(f"[!] network blip: {err}")
        return
    print(f"[!] error: {err}")
    try:
        if isinstance(update, Update) and update.effective_message:
            await send_rich(
                update.effective_message,
                "⚠️ <b>Something went wrong.</b> Please try again.",
            )
    except Exception:
        pass

# ─── FACULTY BIRTHDAYS & ANNIVERSARIES ─────────────────────────────────────

_OCCASIONS_CACHE: list[dict] = []
_OCCASIONS_DATE: str = ""

async def _fetch_faculty_occasions() -> list[dict]:
    global _OCCASIONS_CACHE, _OCCASIONS_DATE
    today = _today_ist()
    if _OCCASIONS_CACHE and _OCCASIONS_DATE == today:
        return _OCCASIONS_CACHE
    cookie = await db_get_cookie()
    if not cookie or not cookie.get("token"):
        return []
    try:
        r = await _get_http().get(
            OCCASIONS_URL,
            params={"date": today},
            headers={"Authorization": f"Bearer {cookie['token']}"},
        )
        if r.status_code != 200:
            return []
        data = r.json().get("birthdaysAndAnniversaries") or []
        _OCCASIONS_CACHE = data
        _OCCASIONS_DATE = today
        return data
    except Exception:
        return []

_FACULTY_CACHE: list[dict] = []
_FACULTY_MTIME: float = 0.0

def _index_faculty(rows: list[dict]) -> list[dict]:
    for r in rows:
        r["_q_name"] = (_clean(r.get("name")) or "").lower()
        r["_q_id"] = (_clean(r.get("faculty_clg_id")) or "").lower()
    return rows

async def _load_faculty_cache(force: bool = False) -> list[dict]:
    global _FACULTY_CACHE, _FACULTY_MTIME
    now = time.time()
    if not force and _FACULTY_CACHE and (now - _FACULTY_MTIME) < FACULTY_CACHE_TTL:
        return _FACULTY_CACHE
    if not force and FACULTY_CACHE_PATH.exists():
        try:
            mtime = FACULTY_CACHE_PATH.stat().st_mtime
            if (now - mtime) < FACULTY_CACHE_TTL:
                data = json.loads(FACULTY_CACHE_PATH.read_text(encoding="utf-8"))
                _FACULTY_CACHE = _index_faculty(data)
                _FACULTY_MTIME = mtime
                return _FACULTY_CACHE
        except Exception:
            pass
    # Fetch fresh facultyList from backend
    cookie = await db_get_cookie()
    if not cookie or not cookie.get("token"):
        return _FACULTY_CACHE
    try:
        r = await _get_http().get(
            FACULTY_LIST_URL,
            headers={"Authorization": f"Bearer {cookie['token']}"},
        )
        if r.status_code != 200:
            return _FACULTY_CACHE
        rows = r.json().get("facultyList") or []
        if rows:
            FACULTY_CACHE_PATH.write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")
            _FACULTY_CACHE = _index_faculty(rows)
            _FACULTY_MTIME = time.time()
        return _FACULTY_CACHE
    except Exception:
        return _FACULTY_CACHE

async def _fetch_faculty_by_id(faculty_id: str) -> dict:
    cookie = await db_get_cookie()
    if not cookie or not cookie.get("token"):
        return {}
    try:
        r = await _get_http().get(
            FACULTY_URL,
            params={"facultyId": faculty_id},
            headers={"Authorization": f"Bearer {cookie['token']}"},
        )
        if r.status_code != 200:
            return {}
        data = r.json().get("Faculty")
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}

def _extract_faculty_docs(f: dict) -> list[tuple[str, str]]:
    docs = []
    for k, lbl in (("photo", "Photo"), ("signature", "Signature"), ("cv", "CV")):
        cv = _clean(f.get(k))
        if not cv:
            continue
        if cv.startswith(("http://", "https://")):
            docs.append((lbl, cv))
        else:
            docs.append((lbl, f"{_VPP_UPLOADS_BASE}{cv}"))
    return docs

def _calc_years(source_date, target_date) -> int:
    try:
        sd = _fmt_date(source_date)
        td = _fmt_date(target_date)
        if not sd or not td or sd == "—" or td == "—":
            return 0
        sy = int(sd.split("-")[0])
        ty = int(td.split("-")[0])
        yrs = ty - sy
        return yrs if 0 < yrs < 80 else 0
    except Exception:
        return 0

def _next_occasion(source_date) -> tuple[str, int, int]:
    """Return (next_date_str '02 Jan 2027', years_completed, days_left)."""
    s = _fmt_date(source_date)
    if not s or s == "—":
        return "—", 0, -1
    try:
        src = datetime.strptime(s, "%Y-%m-%d").date()
        today = datetime.now(IST).date()
        try:
            nxt = src.replace(year=today.year)
        except ValueError:
            nxt = src.replace(year=today.year, day=28)
        if nxt < today:
            try:
                nxt = src.replace(year=today.year + 1)
            except ValueError:
                nxt = src.replace(year=today.year + 1, day=28)
        days_left = (nxt - today).days
        yrs = nxt.year - src.year
        return nxt.strftime("%d %b %Y"), (yrs if 0 < yrs < 100 else 0), days_left
    except Exception:
        return "—", 0, -1

def _fmt_occasion_countdown(days_left: int) -> str:
    if days_left == 0:
        return "Today!"
    if days_left == 1:
        return "Tomorrow!"
    if days_left > 1:
        return f"in {days_left}d"
    return ""

def _fmt_pretty_date(val) -> str:
    s = _fmt_date(val)
    if not s or s == "—":
        return "—"
    try:
        dt = datetime.strptime(s, "%Y-%m-%d")
        return dt.strftime("%d %b %Y")
    except Exception:
        return s

def _format_faculty_card(f: dict) -> tuple[str, InlineKeyboardMarkup]:
    def _add(lines: list, emoji: str, label: str, val, code: bool = False):
        cv = _clean(val)
        if not cv or cv == "=":
            return
        sv = html.escape(cv)
        lines.append(f"{emoji} <b>{label}:</b> <code>{sv}</code>" if code else f"{emoji} <b>{label}:</b> {sv}")

    name = html.escape(_clean(f.get("name")) or "—")
    fid = html.escape(_clean(f.get("faculty_clg_id")) or "—")
    lines = []
    _add(lines, "⭐", "Designation", f.get("designation"))
    _add(lines, "🏫", "Department", f.get("depart_name") or f.get("dname"))
    _add(lines, "📖", "Branch", f.get("branch") or f.get("bname"))
    _add(lines, "🏷", "Type", f.get("ftname"))
    _add(lines, "🎓", "Qualification", f.get("qualification"))
    if _clean(f.get("joining_date")):
        jd = _clean(f.get("joining_date"))
        nd, yrs, dl = _next_occasion(jd)
        cd = _fmt_occasion_countdown(dl)
        yr_txt = f" · {yrs} yr{'s' if yrs != 1 else ''}" if yrs else ""
        cd_txt = f" ({cd})" if cd else ""
        _add(lines, "⭐", "Next Anniversary", f"{nd}{yr_txt}{cd_txt}")
    if _clean(f.get("dob")):
        dob = _clean(f.get("dob"))
        nd, _, dl = _next_occasion(dob)
        cd = _fmt_occasion_countdown(dl)
        _add(lines, "🎉", "Birthday", f"{_fmt_pretty_date(dob)} · Next: {nd}" + (f" ({cd})" if cd else ""))
    _add(lines, "👤", "Gender", f.get("gender"))
    _add(lines, "🔥", "Blood Group", f.get("blood_group"))
    _add(lines, "📱", "Phone", f.get("contact"), code=True)
    _add(lines, "📱", "Alt Phone", f.get("alternate_mobile"), code=True)
    _add(lines, "📧", "Email", f.get("email"), code=True)
    _add(lines, "🪪", "Aadhaar", f.get("aadhar_card"), code=True)
    _add(lines, "🆔", "PAN", f.get("pan_no"), code=True)
    _add(lines, "🆔", "APAAR ID", f.get("apar_id"), code=True)
    _add(lines, "🏡", "Address", f.get("permanent_address"))
    exp = _clean(f.get("experience_details"))
    if exp:
        _add(lines, "⚡", "Experience", exp[:280])

    docs = _extract_faculty_docs(f)
    doc_btns = [
        styled_button(f"{_doc_emoji(lbl)} {lbl}", callback_data=f"doc:{i}", style="primary")
        for i, (lbl, _) in enumerate(docs)
    ]
    rows = []
    for i in range(0, len(doc_btns), 2):
        rows.append(doc_btns[i:i + 2])
    raw_fid = _clean(f.get("faculty_clg_id"))
    if raw_fid:
        rows.append([styled_button("💰 Recent Salary Slip", callback_data=f"fac:salfor:{raw_fid}", style="success")])
    rows.append([
        styled_button("🎓 Search Another", callback_data="fac:search", style="success"),
        styled_button("↩️ Menu", callback_data="user_home", style="danger"),
    ])
    text = (
        f"👤 <b>{name}</b>\n{DIV}\n"
        f"<blockquote>" + ("\n".join(lines) if lines else "No details available.") + "</blockquote>"
    )
    return text, InlineKeyboardMarkup(rows)

async def cb_fac_home(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if _is_maint_blocked(q.from_user.id):
        await safe_edit(q.message, _maint_text())
        return
    _clear_awaits(ctx)
    _save_panel(ctx, q.message)
    kb = InlineKeyboardMarkup([
        [
            styled_button("🔍 Search Faculty", callback_data="fac:search", style="primary"),
            styled_button("📁 Browse Faculty", callback_data="fac:browse", style="success"),
        ],
        [styled_button("🎉 Birthdays & Anniversaries", callback_data="fac:bday", style="primary")],
        [styled_button("↩️ Back to Menu", callback_data="user_home", style="danger")],
    ])
    today_iso = _today_ist()
    rows = await _fetch_faculty_occasions()
    today_hits = [
        r for r in (rows or [])
        if str(r.get("date") or "").startswith(today_iso)
    ]
    if today_hits:
        blocks = []
        for r in today_hits:
            occ = html.escape(_clean(r.get("occasion")) or "Occasion")
            is_bday = "birth" in occ.lower()
            nm = html.escape(_clean(r.get("name")) or "Faculty")
            if is_bday:
                blocks.append(f"🎉 <b>Happy Birthday, {nm}!</b> ✨\nWishing you a wonderful year ahead! 🥳")
            else:
                yrs = _calc_years(r.get("source_date"), r.get("date"))
                yr_txt = f" ({yrs} yr{'s' if yrs != 1 else ''})" if yrs else ""
                blocks.append(f"⭐ <b>Happy Work Anniversary{yr_txt}, {nm}!</b> 🏆\nThank you for your dedication! ✨")
        bday_section = (
            f"🎉 <b>TODAY'S CELEBRATIONS</b> ✨\n"
            f"<blockquote>" + "\n\n".join(blocks) + "</blockquote>"
        )
    else:
        bday_section = (
            f"🎉 <b>TODAY'S CELEBRATIONS</b>\n"
            f"<blockquote>No faculty birthdays or anniversaries today. Tap <b>Birthdays</b> to see upcoming ones!</blockquote>"
        )
    text = (
        f"🎓 <b>FACULTY DATA DASHBOARD</b> ⚡\n"
        f"{DIV}\n"
        f"{bday_section}\n"
        f"{DIV}\n"
        f"👇 <i>Choose an option below:</i>"
    )
    await safe_edit(q.message, text, reply_markup=kb)

async def cb_fac_browse(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if await db_is_banned(q.from_user.id):
        await safe_edit(q.message, _banned_text())
        return
    if _is_maint_blocked(q.from_user.id):
        await safe_edit(q.message, _maint_text())
        return
    _clear_awaits(ctx)
    rows = await _load_faculty_cache()
    if not rows:
        await safe_edit(
            q.message,
            f"⚠️ <b>No faculty cache loaded yet.</b>",
            reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Back", callback_data="fac:home", style="danger")]]),
        )
        return
    types = sorted({(_clean(r.get("ftname")) or "Other") for r in rows})
    ctx.user_data["fb_types"] = types
    btns = [
        [styled_button(f"🏷 {t[:32]}", callback_data=f"fac:bt:{i}", style=("primary" if i % 2 == 0 else "success"))]
        for i, t in enumerate(types)
    ]
    btns.append([styled_button("👥 All Categories", callback_data="fac:bt:all", style="primary")])
    btns.append([styled_button("↩️ Back", callback_data="fac:home", style="danger")])
    await safe_edit(
        q.message,
        f"📁 <b>BROWSE FACULTY • STEP 1/2</b>\n{DIV}\n<blockquote>🏷 Select a <b>Category</b> (Teaching / Admin / Technical):</blockquote>",
        reply_markup=InlineKeyboardMarkup(btns),
    )

async def cb_fac_br_type(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    sel = q.data.split(":", 2)[2]
    rows = await _load_faculty_cache()
    types = ctx.user_data.get("fb_types") or sorted({(_clean(r.get("ftname")) or "Other") for r in rows})
    if sel == "all":
        ctx.user_data["fb_type"] = "ALL"
        filtered = rows
        t_lbl = "All Categories"
    else:
        t_name = types[int(sel)]
        ctx.user_data["fb_type"] = t_name
        filtered = [r for r in rows if (_clean(r.get("ftname")) or "Other") == t_name]
        t_lbl = t_name
    depts = sorted({(_clean(r.get("depart_name")) or "Other") for r in filtered})
    ctx.user_data["fb_depts"] = depts
    btns = [
        [styled_button(f"🏫 {d[:32]}", callback_data=f"fac:bd:{i}", style=("primary" if i % 2 == 0 else "success"))]
        for i, d in enumerate(depts)
    ]
    btns.append([styled_button("🏫 All Departments", callback_data="fac:bd:all", style="primary")])
    btns.append([styled_button("↩️ Back", callback_data="fac:browse", style="danger")])
    await safe_edit(
        q.message,
        f"📁 <b>BROWSE FACULTY • STEP 2/2</b>\n{DIV}\n"
        f"<blockquote>🏷 Category: <b>{html.escape(t_lbl)}</b>\n🏫 Select a <b>Department</b>:</blockquote>",
        reply_markup=InlineKeyboardMarkup(btns),
    )

async def cb_fac_br_dept(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    sel = q.data.split(":", 2)[2]
    rows = await _load_faculty_cache()
    t_sel = ctx.user_data.get("fb_type", "ALL")
    depts = ctx.user_data.get("fb_depts") or sorted({(_clean(r.get("depart_name")) or "Other") for r in rows})
    d_sel = "ALL" if sel == "all" else depts[int(sel)]
    ctx.user_data["fb_dept"] = d_sel
    filtered = [
        r for r in rows
        if (t_sel == "ALL" or (_clean(r.get("ftname")) or "Other") == t_sel)
        and (d_sel == "ALL" or (_clean(r.get("depart_name")) or "Other") == d_sel)
    ]
    ctx.user_data["fb_results"] = filtered
    await _render_fac_browse_page(q, ctx, 0)

async def _render_fac_browse_page(q, ctx: ContextTypes.DEFAULT_TYPE, page: int):
    hits = ctx.user_data.get("fb_results") or []
    if not hits:
        await safe_edit(
            q.message,
            f"❌ <b>No faculty found</b> for the selected filters.",
            reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Browse Again", callback_data="fac:browse", style="danger")]]),
        )
        return
    total = len(hits)
    total_pages = max(1, (total + BROWSE_PER_PAGE - 1) // BROWSE_PER_PAGE)
    page = max(0, min(page, total_pages - 1))
    start = page * BROWSE_PER_PAGE
    chunk = hits[start:start + BROWSE_PER_PAGE]
    btns = []
    for offset, f in enumerate(chunk):
        idx = start + offset
        nm = _clean(f.get("name") or "Unknown")[:30]
        lbl = f"🎓 {nm}"
        btns.append([styled_button(lbl, callback_data=f"fac:bview:{idx}", style=("primary" if offset % 2 == 0 else "success"))])
    nav = []
    if page > 0:
        nav.append(styled_button("⬅️ Prev", callback_data=f"fac:bp:{page - 1}", style="primary"))
    if page < total_pages - 1:
        nav.append(styled_button("Next ➡️", callback_data=f"fac:bp:{page + 1}", style="primary"))
    if nav:
        btns.append(nav)
    btns.append([
        styled_button("🔁 Change Filters", callback_data="fac:browse", style="success"),
        styled_button("↩️ Back", callback_data="fac:home", style="danger"),
    ])
    t_lbl = ctx.user_data.get("fb_type", "ALL")
    d_lbl = ctx.user_data.get("fb_dept", "ALL")
    text = (
        f"👥 <b>FACULTY LIST ({total})</b>\n{DIV}\n"
        f"🏷 {html.escape(t_lbl)} · 🏫 {html.escape(d_lbl)}\n"
        f"📄 Page <b>{page + 1}/{total_pages}</b> · <i>Tap any faculty to open profile:</i>"
    )
    await safe_edit(q.message, text, reply_markup=InlineKeyboardMarkup(btns))

async def cb_fac_br_page(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    page = int(q.data.split(":")[2])
    await _render_fac_browse_page(q, ctx, page)

async def cb_fac_br_view(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if await db_is_banned(q.from_user.id):
        await q.answer("Banned!", show_alert=True)
        return
    hits = ctx.user_data.get("fb_results") or []
    try:
        idx = int(q.data.split(":")[2])
        fac = hits[idx]
    except Exception:
        await q.answer("Selection expired.", show_alert=True)
        return
    allowed, rem = await db_consume_credit(q.from_user.id)
    if not allowed:
        await q.answer(f"Daily limit reached ({_DAILY_LIMIT}/{_DAILY_LIMIT})!", show_alert=True)
        await _limit_reached_view(ctx, q.message)
        return
    await q.answer(_credit_badge(rem))
    await _notify_credit(ctx, q.message.chat_id, rem)
    await db_log_action(
        q.from_user.id, q.from_user.username, "Faculty Browse",
        f"{_clean(fac.get('name')) or 'Unknown'} ({_clean(fac.get('faculty_clg_id')) or '—'})",
    )
    ctx.user_data["entity_type"] = "faculty"
    ctx.user_data["current_student"] = fac
    ctx.user_data["last_docs"] = _extract_faculty_docs(fac)
    text, kb = _format_faculty_card(fac)
    _save_panel(ctx, q.message)
    await safe_edit(q.message, text, reply_markup=kb)

async def cb_fac_search(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if _is_maint_blocked(q.from_user.id):
        await safe_edit(q.message, _maint_text())
        return
    _clear_awaits(ctx)
    ctx.user_data["awaiting_fac_search"] = True
    _save_panel(ctx, q.message)
    await safe_edit(
        q.message,
        f"🎓 <b>FACULTY SEARCH</b> ⚡\n{DIV}\n"
        f"<blockquote>Send the faculty <b>Name</b> to view full profile & documents.</blockquote>",
        reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data="fac:home", style="danger")]]),
    )

async def cb_fac_pick(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    hits = ctx.user_data.get("last_fac_hits") or []
    try:
        idx = int(q.data.split(":", 1)[1])
        fac = hits[idx]
    except Exception:
        await safe_edit(q.message, "⚠️ <b>Selection expired — please search again.</b>")
        return
    ctx.user_data["entity_type"] = "faculty"
    ctx.user_data["current_student"] = fac
    ctx.user_data["last_docs"] = _extract_faculty_docs(fac)
    text, kb = _format_faculty_card(fac)
    _save_panel(ctx, q.message)
    await safe_edit(q.message, text, reply_markup=kb)

async def cb_fac_back(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    try:
        await q.answer()
    except Exception:
        pass
    fac = ctx.user_data.get("current_student")
    if not fac or ctx.user_data.get("entity_type") != "faculty":
        await cb_user_home(update, ctx)
        return
    text, kb = _format_faculty_card(fac)
    if q.message.photo or q.message.document:
        sent = await send_rich(q.message, text, reply_markup=kb, disable_web_page_preview=True)
        _save_panel(ctx, sent)
        try:
            await q.message.delete()
        except Exception:
            pass
        return
    _save_panel(ctx, q.message)
    await safe_edit(q.message, text, reply_markup=kb)

async def cb_fac_bday(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if _is_maint_blocked(q.from_user.id):
        await safe_edit(q.message, _maint_text())
        return
    _clear_awaits(ctx)
    _save_panel(ctx, q.message)
    kb = InlineKeyboardMarkup([
        [styled_button("🔍 Search Faculty", callback_data="fac:bday_search", style="primary")],
        [styled_button("↩️ Back", callback_data="fac:home", style="danger")],
    ])
    rows = await _fetch_faculty_occasions()
    if not rows:
        await safe_edit(
            q.message,
            f"🎉 <b>FACULTY BIRTHDAYS</b>\n{DIV}\n<i>No upcoming occasions available right now.</i>",
            reply_markup=kb,
        )
        return
    today_iso = _today_ist()
    today_blocks = []
    upcoming_blocks = []
    for r in rows[:15]:
        occ = html.escape(_clean(r.get("occasion")) or "Occasion")
        is_bday = "birth" in occ.lower()
        icon = "🎉" if is_bday else "⭐"
        dt = _fmt_pretty_date(r.get("date"))
        nm = html.escape(_clean(r.get("name")))
        yrs = _calc_years(r.get("source_date"), r.get("date")) if not is_bday else 0
        occ_txt = f"{occ} · <b>{yrs} yr{'s' if yrs != 1 else ''}</b>" if yrs else occ
        if str(r.get("date") or "").startswith(today_iso):
            today_blocks.append(
                f"🟢✨ <b>TODAY — {nm}</b> 🥳\n"
                f"{icon} <b>{occ_txt}</b> · <code>{dt}</code>"
            )
        elif len(upcoming_blocks) < 10:
            upcoming_blocks.append(
                f"{icon} <b>{nm}</b>\n"
                f"📅 <code>{dt}</code> — {occ_txt}"
            )
    parts = [f"🎉 <b>FACULTY BIRTHDAYS & ANNIVERSARIES</b> ✨\n{DIV}"]
    if today_blocks:
        parts.append(
            f"🟢 <b>✨ CELEBRATING TODAY ✨</b>\n"
            f"<blockquote>" + "\n\n".join(today_blocks) + "</blockquote>"
        )
    if upcoming_blocks:
        parts.append(
            f"📅 <b>UPCOMING OCCASIONS</b>\n"
            f"<blockquote>" + "\n\n".join(upcoming_blocks) + "</blockquote>"
        )
    parts.append(f"{DIV}\n👇 <i>Tap Search to find any faculty by name.</i>")
    text = "\n".join(parts)
    await safe_edit(q.message, text, reply_markup=kb)

async def cb_fac_bday_search(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if _is_maint_blocked(q.from_user.id):
        await safe_edit(q.message, _maint_text())
        return
    _clear_awaits(ctx)
    ctx.user_data["awaiting_fac_bday"] = True
    _save_panel(ctx, q.message)
    await safe_edit(
        q.message,
        f"🔍 <b>SEARCH FACULTY BIRTHDAY</b>\n{DIV}\n"
        f"<blockquote>Send the faculty <b>name</b> to check upcoming birthdays & work anniversaries.</blockquote>",
        reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data="fac:bday", style="danger")]]),
    )

# ─── FACULTY SALARY SLIPS ──────────────────────────────────────────────────

_SALARY_CACHE: dict = {"month": "", "data": [], "ts": 0.0}
_SALARY_CACHE_TTL = 60.0  # short TTL so pagination is instant while always staying fresh

def _recent_salary_months(count: int = 4) -> list[str]:
    """Return candidate month codes like ['Dec2026', 'Nov2026', 'Oct2026', 'Sep2026']."""
    now = datetime.now(IST)
    y, m = now.year, now.month
    months = []
    for _ in range(count):
        months.append(datetime(y, m, 1).strftime("%b%Y"))
        m -= 1
        if m == 0:
            m = 12
            y -= 1
    return months

async def _fetch_latest_salary_slips(force: bool = False) -> tuple[str, list[dict]]:
    now = time.time()
    if not force and _SALARY_CACHE["data"] and (now - _SALARY_CACHE["ts"]) < _SALARY_CACHE_TTL:
        return _SALARY_CACHE["month"], _SALARY_CACHE["data"]
    cookie = await db_get_cookie()
    if not cookie or not cookie.get("token"):
        return _SALARY_CACHE["month"], _SALARY_CACHE["data"]
    headers = {
        "Authorization": f"Bearer {cookie['token']}",
        "Content-Type": "application/json",
    }
    client = _get_http()
    for month_code in _recent_salary_months(4):
        try:
            r = await client.post(SALARY_SLIPS_URL, headers=headers, json={"month": month_code})
            if r.status_code != 200:
                continue
            rows = (r.json() or {}).get("data") or []
            if rows:
                _SALARY_CACHE["month"] = month_code
                _SALARY_CACHE["data"] = rows
                _SALARY_CACHE["ts"] = now
                return month_code, rows
        except Exception:
            continue
    return _SALARY_CACHE["month"], _SALARY_CACHE["data"]

def _format_salary_card(r: dict, back_cb: str = "fac:sal:0") -> tuple[str, InlineKeyboardMarkup]:
    name = html.escape(_clean(r.get("name")) or "Faculty")
    emp_code = _clean(r.get("emp_code")) or ""
    month_label = html.escape(_clean(r.get("pay_slip_month")) or _clean(r.get("salaryDate")) or "Recent")
    month_code = _clean(r.get("salaryDate")) or _SALARY_CACHE.get("month") or ""
    dept = html.escape(_clean(r.get("department")) or "—")
    desig = html.escape(_clean(r.get("designation")) or "—")
    div = html.escape(_clean(r.get("division")) or "—")

    days_paid = r.get("days_paid") if r.get("days_paid") is not None else "—"
    days_present = r.get("days_present") if r.get("days_present") is not None else "—"
    w_off = r.get("w_off") if r.get("w_off") is not None else "—"
    pd_off = r.get("pd_off") if r.get("pd_off") is not None else "—"
    lwp = r.get("lwp") if r.get("lwp") is not None else "—"
    absent = r.get("absent") if r.get("absent") is not None else "—"

    earn_lines = []
    for lbl, key in [
        ("Basic", "earned_basic"), ("DA", "da"), ("HRA", "hra"),
        ("TA", "ta"), ("AGP", "agp"), ("Special Pay", "spl_pay"),
        ("Other Allow", "other_allow"),
    ]:
        val = r.get(key) or 0
        if val:
            earn_lines.append(f"• {lbl}: <code>₹{val}</code>")
    earn_lines.append(f"<b>Total Earning:</b> <code>₹{r.get('total_earning') or 0}</code>")

    ded_lines = []
    for lbl, key in [
        ("PF", "pf"), ("Prof Tax", "ptax"), ("Income Tax", "income_tax"),
        ("Loan", "loan_installment"), ("LWP Ded", "lwp_deduction"),
        ("Other Ded", "other_deduction"),
    ]:
        val = r.get(key) or 0
        if val:
            ded_lines.append(f"• {lbl}: <code>₹{val}</code>")
    ded_lines.append(f"<b>Total Deduction:</b> <code>₹{r.get('total_deduction') or 0}</code>")

    net = r.get("final_net_pay") if r.get("final_net_pay") not in (None, "") else (r.get("net_pay") or 0)
    gen_dt = _fmt_date(r.get("date_of_generation"))

    text = (
        f"💰 <b>SALARY SLIP • {month_label}</b>\n"
        f"{DIV}\n"
        f"👤 <b>{name}</b>\n"
        f"🏫 {dept}\n"
        f"🎓 {desig} · {div}\n"
        f"<blockquote>"
        f"📅 <b>Attendance:</b> Paid <code>{days_paid}</code> | Present <code>{days_present}</code> | W-Off <code>{w_off}</code> | Holiday <code>{pd_off}</code> | LWP <code>{lwp}</code> | Absent <code>{absent}</code>"
        f"</blockquote>\n"
        f"<blockquote><b>➕ Earnings</b>\n" + "\n".join(earn_lines) + "</blockquote>\n"
        f"<blockquote><b>➖ Deductions</b>\n" + "\n".join(ded_lines) + "</blockquote>\n"
        f"<blockquote>💵 <b>Net Pay:</b> <code>₹{net}</code>\n"
        f"🕒 Generated: <code>{gen_dt}</code></blockquote>"
    )
    btns = []
    if emp_code and month_code:
        btns.append([styled_button("📥 Download PDF Slip", callback_data=f"fac:salpdf:{emp_code}:{month_code}", style="success")])
    btns.append([
        styled_button("🔍 Search", callback_data="fac:sal_search", style="primary"),
        styled_button("↩️ Back", callback_data=back_cb, style="danger"),
    ])
    return text, InlineKeyboardMarkup(btns)

async def cb_fac_sal_page(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if _is_maint_blocked(q.from_user.id):
        await safe_edit(q.message, _maint_text())
        return
    _clear_awaits(ctx)
    _save_panel(ctx, q.message)
    try:
        page = int(q.data.split(":")[2])
    except Exception:
        page = 0
    # Refresh on page 0 so user always gets the latest generated month
    month_code, slips = await _fetch_latest_salary_slips(force=(page == 0))
    if not slips:
        await safe_edit(
            q.message,
            f"💰 <b>FACULTY SALARY SLIPS</b>\n{DIV}\n<i>No salary slips available right now.</i>",
            reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Back", callback_data="fac:home", style="danger")]]),
        )
        return
    total = len(slips)
    total_pages = max(1, (total + SALARY_PER_PAGE - 1) // SALARY_PER_PAGE)
    page = max(0, min(page, total_pages - 1))
    start = page * SALARY_PER_PAGE
    chunk = slips[start:start + SALARY_PER_PAGE]
    rows = []
    for offset, r in enumerate(chunk):
        idx = start + offset
        nm = _clean(r.get("name") or "Unknown")[:26]
        net = r.get("final_net_pay") or r.get("net_pay") or 0
        rows.append([styled_button(f"👤 {nm} • ₹{net}", callback_data=f"fac:salview:{idx}", style="primary")])
    nav = []
    if page > 0:
        nav.append(styled_button("⬅️ Prev", callback_data=f"fac:sal:{page - 1}", style="primary"))
    if page < total_pages - 1:
        nav.append(styled_button("Next ➡️", callback_data=f"fac:sal:{page + 1}", style="primary"))
    if nav:
        rows.append(nav)
    rows.append([
        styled_button("🔍 Search", callback_data="fac:sal_search", style="success"),
        styled_button("↩️ Back", callback_data="fac:home", style="danger"),
    ])
    month_label = html.escape(_clean(slips[0].get("pay_slip_month")) or month_code)
    text = (
        f"💰 <b>SALARY SLIPS • {month_label}</b>\n"
        f"{DIV}\n"
        f"👥 Total: <b>{total}</b> · Page <b>{page + 1}/{total_pages}</b>\n"
        f"👇 <i>Tap any faculty to view full slip & download PDF:</i>"
    )
    await safe_edit(q.message, text, reply_markup=InlineKeyboardMarkup(rows))

async def cb_fac_sal_search(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if _is_maint_blocked(q.from_user.id):
        await safe_edit(q.message, _maint_text())
        return
    _clear_awaits(ctx)
    ctx.user_data["awaiting_fac_sal_search"] = True
    _save_panel(ctx, q.message)
    await safe_edit(
        q.message,
        f"🔍 <b>SEARCH SALARY SLIP</b>\n{DIV}\n"
        f"<blockquote>Send the faculty <b>Name</b> or <b>Emp Code</b> to view their latest salary slip.</blockquote>",
        reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data="fac:sal:0", style="danger")]]),
    )

async def cb_fac_sal_view(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if await db_is_banned(q.from_user.id):
        await q.answer("Banned!", show_alert=True)
        return
    try:
        idx = int(q.data.split(":")[2])
    except Exception:
        await q.answer("Selection expired.", show_alert=True)
        return
    allowed, rem = await db_consume_credit(q.from_user.id)
    if not allowed:
        await q.answer(f"Daily limit reached ({_DAILY_LIMIT}/{_DAILY_LIMIT})!", show_alert=True)
        await _limit_reached_view(ctx, q.message)
        return
    await q.answer(_credit_badge(rem))
    await _notify_credit(ctx, q.message.chat_id, rem)
    _, slips = await _fetch_latest_salary_slips()
    if not slips or idx < 0 or idx >= len(slips):
        await safe_edit(q.message, "⚠️ <b>Salary slip not found — please refresh.</b>")
        return
    r = slips[idx]
    await db_log_action(
        q.from_user.id, q.from_user.username, "Salary Slip View",
        f"{_clean(r.get('name')) or 'Unknown'} ({_clean(r.get('emp_code')) or '—'})",
    )
    page = idx // SALARY_PER_PAGE
    text, kb = _format_salary_card(r, back_cb=f"fac:sal:{page}")
    _save_panel(ctx, q.message)
    await safe_edit(q.message, text, reply_markup=kb)

async def cb_fac_sal_for(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    emp_code = q.data.split(":", 2)[2].strip().lower()
    month_code, slips = await _fetch_latest_salary_slips(force=True)
    match = next((r for r in slips if (_clean(r.get("emp_code")) or "").lower() == emp_code), None)
    if not match:
        await q.answer(f"No salary slip found for {emp_code.upper()} in {month_code or 'latest month'}.", show_alert=True)
        return
    await db_log_action(
        q.from_user.id, q.from_user.username, "Salary Slip (from Faculty Profile)",
        f"{_clean(match.get('name')) or 'Unknown'} ({_clean(match.get('emp_code')) or '—'})",
    )
    text, kb = _format_salary_card(match, back_cb="fac:back")
    _save_panel(ctx, q.message)
    await safe_edit(q.message, text, reply_markup=kb)

async def cb_fac_sal_pdf(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    import io
    q = update.callback_query
    await q.answer("⏳ Generating PDF slip...")
    parts = q.data.split(":")
    if len(parts) < 4:
        return
    emp_code, month_code = parts[2], parts[3]
    cookie = await db_get_cookie()
    if not cookie or not cookie.get("token"):
        await q.answer("Admin session expired — cannot download PDF.", show_alert=True)
        return
    headers = {
        "Authorization": f"Bearer {cookie['token']}",
        "Content-Type": "application/json",
    }
    try:
        client = _get_http()
        sr = await client.post(SALARY_SIGN_URL, headers=headers, json={"faculty_id": emp_code, "month": month_code})
        if sr.status_code != 200:
            await q.answer(f"Failed to get PDF link (HTTP {sr.status_code})", show_alert=True)
            return
        pdf_url = (sr.json() or {}).get("url")
        if not pdf_url:
            await q.answer("PDF link not available.", show_alert=True)
            return
        pr = await client.get(pdf_url, headers={"Authorization": f"Bearer {cookie['token']}"})
        if pr.status_code != 200 or not pr.content:
            await q.answer(f"Failed to download PDF (HTTP {pr.status_code})", show_alert=True)
            return
        bio = io.BytesIO(pr.content)
        bio.name = f"SalarySlip_{emp_code}_{month_code}.pdf"
        await q.message.reply_document(
            document=bio,
            caption=apply_premium_emojis(f"💰 <b>Salary Slip</b> • <code>{html.escape(emp_code)}</code> ({html.escape(month_code)})"),
            parse_mode=ParseMode.HTML,
        )
    except Exception:
        await q.answer("Error downloading salary slip PDF.", show_alert=True)

# ─── MAINTENANCE, SUBSCRIPTIONS, BROADCAST & SUPPORT TICKET SYSTEM ─────────

async def cb_user_plans(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if _is_maint_blocked(q.from_user.id):
        await safe_edit(q.message, _maint_text())
        return
    plans = await db_list_plans()
    lines = "\n".join(
        f"⭐ <b>{html.escape(p['name'])}</b> ({p['days']} days) — <code>{html.escape(p['price'])}</code>"
        for p in plans
    )
    text = (
        f"⭐ <b>SUBSCRIPTION PLANS</b> ⚡\n{DIV}\n"
        f"<blockquote>{lines}</blockquote>\n"
        f"<blockquote>"
        f"🚀 Unlimited searches during your plan\n"
        f"⚡ Plan starts the moment you redeem your code\n"
        f"💬 Tap <b>Contact Admin</b> to purchase a code!"
        f"</blockquote>"
    )
    kb = InlineKeyboardMarkup([
        [styled_button("🎟 Redeem Code", callback_data="usr:redeem", style="primary")],
        [styled_button("💬 Contact Admin", callback_data="sup:home", style="success")],
        [styled_button("↩️ Back to Menu", callback_data="user_home", style="danger")],
    ])
    _save_panel(ctx, q.message)
    await safe_edit(q.message, text, reply_markup=kb)

async def cb_user_redeem(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if _is_maint_blocked(q.from_user.id):
        await safe_edit(q.message, _maint_text())
        return
    _clear_awaits(ctx)
    ctx.user_data["awaiting_redeem"] = True
    _save_panel(ctx, q.message)
    await safe_edit(
        q.message,
        f"🎟 <b>REDEEM PLAN CODE</b>\n{DIV}\n"
        f"<blockquote>Send your redeem code (example: <code>VPP-AB12-CD34</code>).\n"
        f"⏳ Your plan starts immediately upon redemption.</blockquote>",
        reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data="user_home", style="danger")]]),
    )

async def cb_admin_broadcast(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    _clear_awaits(ctx)
    ctx.user_data["awaiting_broadcast"] = True
    _save_panel(ctx, q.message)
    await safe_edit(
        q.message,
        f"📢 <b>BROADCAST MESSAGE</b>\n{DIV}\n"
        f"<blockquote>Send the message you want to broadcast to all registered users.</blockquote>",
        reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data="admin_home", style="danger")]]),
    )

def _render_admin_plan(p: dict) -> tuple[str, InlineKeyboardMarkup]:
    text = (
        f"⭐ <b>PLAN: {html.escape(p['name'])}</b>\n{DIV}\n"
        f"<blockquote>"
        f"📅 <b>Duration:</b> {p['days']} days\n"
        f"💰 <b>Price:</b> <code>{html.escape(p['price'])}</code>"
        f"</blockquote>"
    )
    kb = InlineKeyboardMarkup([
        [styled_button("🎟 Generate Redeem Code", callback_data=f"adm:plangen:{p['id']}", style="success")],
        [styled_button("💰 Edit Price", callback_data=f"adm:planprice:{p['id']}", style="primary")],
        [styled_button("↩️ Back to Plans", callback_data="adm:plans", style="danger")],
    ])
    return text, kb

async def cb_admin_plans(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    _clear_awaits(ctx)
    plans = await db_list_plans()
    free_label = "🟢 Free Mode: ON (No Credits)" if _FREE_MODE else "⚡ Free Mode: OFF (Credits ON)"
    free_style = "success" if _FREE_MODE else "primary"
    rows = [
        [styled_button(free_label, callback_data="adm:toggle_free", style=free_style)],
    ] + [
        [styled_button(f"⭐ {p['name']} • {p['price']}", callback_data=f"adm:plan:{p['id']}", style="primary")]
        for p in plans
    ]
    rows.append([styled_button("↩️ Admin Panel", callback_data="admin_home", style="danger")])
    await safe_edit(
        q.message,
        f"⭐ <b>SUBSCRIPTION PLANS & CODES</b>\n{DIV}\n"
        f"<blockquote>👇 Tap a plan to generate a redeem code or edit its price.</blockquote>",
        reply_markup=InlineKeyboardMarkup(rows),
    )

async def cb_admin_plan_view(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    pid = int(q.data.split(":")[2])
    p = await db_get_plan(pid)
    if not p:
        return
    text, kb = _render_admin_plan(p)
    await safe_edit(q.message, text, reply_markup=kb)

async def cb_admin_plan_gen(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer("Code generated!")
    if not is_admin(q.from_user.id):
        return
    pid = int(q.data.split(":")[2])
    p = await db_get_plan(pid)
    if not p:
        return
    code = await db_generate_code(p["name"], p["days"])
    text, kb = _render_admin_plan(p)
    await safe_edit(
        q.message,
        f"🎟 <b>NEW REDEEM CODE</b>\n{DIV}\n"
        f"<blockquote>"
        f"<code>{code}</code>\n"
        f"⭐ {html.escape(p['name'])} ({p['days']} days) · {html.escape(p['price'])}\n"
        f"<i>Tap code to copy and send to user.</i>"
        f"</blockquote>\n\n{text}",
        reply_markup=kb,
    )

async def cb_admin_plan_price(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    pid = int(q.data.split(":")[2])
    _clear_awaits(ctx)
    ctx.user_data["awaiting_plan_price"] = pid
    _save_panel(ctx, q.message)
    await safe_edit(
        q.message,
        f"💰 <b>EDIT PLAN PRICE</b>\n{DIV}\n<blockquote>Send the new price (e.g. <code>₹99</code>).</blockquote>",
        reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data=f"adm:plan:{pid}", style="danger")]]),
    )

async def cb_admin_setlimit(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    _clear_awaits(ctx)
    ctx.user_data["awaiting_daily_limit"] = True
    _save_panel(ctx, q.message)
    await safe_edit(
        q.message,
        f"⚙️ <b>FREE DAILY SEARCH LIMIT</b>\n{DIV}\n"
        f"<blockquote>Current: <b>{_DAILY_LIMIT}</b> searches/day.\nSend a new number (0–500):</blockquote>",
        reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data="admin_home", style="danger")]]),
    )

async def _render_admin_users(q, page: int):
    rows, total = await db_list_users(offset=page * USERS_PER_PAGE, limit=USERS_PER_PAGE)
    now = int(time.time())
    blocks = []
    btns = []
    for r in rows:
        exp = int(r.get("plan_expires_at") or 0)
        is_banned = bool(r.get("banned"))
        bonus = int(r.get("bonus_credits") or 0)
        b_txt = f" · +{bonus} gift" if bonus > 0 else ""
        ban_badge = " · 🚫 <b>BANNED</b>" if is_banned else ""
        status = f"⭐ {html.escape(r.get('plan_name') or 'Plan')} ({cookie_status(exp)})" if exp > now else f"⚡ Free ({r.get('daily_used') or 0}/{_DAILY_LIMIT}{b_txt})"
        blocks.append(f"<blockquote>👤 {_fmt_user_link(r['tg_id'], r.get('username') or '')}{ban_badge}\n{status}</blockquote>")
        btns.append([
            styled_button(f"➕7D", callback_data=f"adm:grant:{r['tg_id']}:7:{page}", style="success"),
            styled_button("🎉 Gift", callback_data=f"adm:gift:{r['tg_id']}:{page}", style="primary"),
            styled_button("🛑 Revoke", callback_data=f"adm:grant:{r['tg_id']}:0:{page}", style="danger"),
            styled_button("✅ Unban" if is_banned else "🚫 Ban", callback_data=f"adm:ban:{r['tg_id']}:{0 if is_banned else 1}:{page}", style=("success" if is_banned else "danger")),
        ])
    nav = []
    if page > 0:
        nav.append(styled_button("↩️ Prev", callback_data=f"adm:users:{page - 1}", style="primary"))
    if (page + 1) * USERS_PER_PAGE < total:
        nav.append(styled_button("🔁 Next", callback_data=f"adm:users:{page + 1}", style="primary"))
    if nav:
        btns.append(nav)
    btns.append([styled_button("↩️ Admin Panel", callback_data="admin_home", style="danger")])
    await safe_edit(
        q.message,
        f"👥 <b>MANAGE USERS ({total})</b> · Page {page + 1}\n{DIV}\n" + ("\n".join(blocks) if blocks else "<i>No users yet.</i>"),
        reply_markup=InlineKeyboardMarkup(btns),
    )

async def cb_admin_users(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    page = int(q.data.split(":")[2])
    await _render_admin_users(q, page)

async def cb_admin_user_grant(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_admin(q.from_user.id):
        await q.answer()
        return
    _, _, uid_s, days_s, page_s = q.data.split(":")
    uid, days, page = int(uid_s), int(days_s), int(page_s)
    await db_grant_plan(uid, f"{days}D Access" if days else "", days)
    await q.answer("Plan revoked!" if days == 0 else f"Granted {days}D access!")
    await _render_admin_users(q, page)

async def cb_admin_user_gift(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    _, _, uid_s, page_s = q.data.split(":")
    uid, page = int(uid_s), int(page_s)
    _clear_awaits(ctx)
    ctx.user_data["awaiting_gift_credits"] = (uid, page)
    _save_panel(ctx, q.message)
    await safe_edit(
        q.message,
        f"🎉 <b>GIFT CREDITS</b>\n{DIV}\n"
        f"<blockquote>To user ID: <code>{uid}</code>\nSend the number of bonus credits to gift (e.g. <code>5</code>, <code>10</code>, <code>50</code>):</blockquote>",
        reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data=f"adm:users:{page}", style="danger")]]),
    )

async def cb_admin_user_ban(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_admin(q.from_user.id):
        await q.answer()
        return
    _, _, uid_s, flag_s, page_s = q.data.split(":")
    uid, flag, page = int(uid_s), bool(int(flag_s)), int(page_s)
    await db_set_banned(uid, flag)
    await q.answer("User banned!" if flag else "User unbanned!")
    await _render_admin_users(q, page)

async def cb_admin_toggle_free(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    global _FREE_MODE
    q = update.callback_query
    if not is_admin(q.from_user.id):
        await q.answer()
        return
    _FREE_MODE = not _FREE_MODE
    await db_set_setting("free_mode", "1" if _FREE_MODE else "0")
    await q.answer("Free Mode ON — no credits needed!" if _FREE_MODE else "Free Mode OFF — credits active!")
    if q.message.text and "SUBSCRIPTION PLANS" in q.message.text:
        await cb_admin_plans(update, ctx)
    else:
        await cb_admin_home(update, ctx)

async def cb_admin_audit(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    top, total_today = await db_audit_top_today(10)
    today_lbl = _today_ist()
    blocks = []
    btns = []
    for i, r in enumerate(top, 1):
        ulnk = _fmt_user_link(r["tg_id"], r.get("username") or "")
        blocks.append(f"{i}. {ulnk}\n   📊 <b>{r['cnt']}</b> actions · Last: <code>{_fmt_ist(r['last_ts'])}</code>")
        short = f"@{r['username']}" if r.get("username") else str(r["tg_id"])
        btns.append([styled_button(f"👁 {short[:20]} ({r['cnt']} today)", callback_data=f"adm:audusr:{r['tg_id']}:0", style="primary")])
    btns.append([styled_button("🕒 Recent Activity (All Users)", callback_data="adm:audrec:0", style="success")])
    btns.append([styled_button("↩️ Admin Panel", callback_data="admin_home", style="danger")])
    body = "<blockquote>" + "\n\n".join(blocks) + "</blockquote>" if blocks else "<blockquote><i>No activity recorded today yet.</i></blockquote>"
    await safe_edit(
        q.message,
        f"📜 <b>AUDIT LOGS • TODAY ({today_lbl})</b>\n"
        f"{DIV}\n"
        f"⚡ Total searches/actions today: <b>{total_today}</b>\n\n"
        f"🏆 <b>TOP USERS TODAY</b>\n{body}\n"
        f"👇 <i>Tap a user to inspect every search & timestamp:</i>",
        reply_markup=InlineKeyboardMarkup(btns),
    )

async def cb_admin_audit_recent(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    page = int(q.data.split(":")[2])
    per_page = 8
    rows, total = await db_audit_recent(offset=page * per_page, limit=per_page)
    total_pages = max(1, (total + per_page - 1) // per_page)
    blocks = []
    for r in rows:
        ulnk = _fmt_user_link(r["tg_id"], r.get("username") or "")
        det = f"\n   🔎 <code>{html.escape(r['detail'])}</code>" if r.get("detail") else ""
        blocks.append(f"<blockquote>{ulnk}\n   📌 <b>{html.escape(r['action'])}</b>{det}\n   🕒 <code>{_fmt_ist(r['ts'])}</code></blockquote>")
    btns = []
    nav = []
    if page > 0:
        nav.append(styled_button("⬅️ Prev", callback_data=f"adm:audrec:{page - 1}", style="primary"))
    if page < total_pages - 1:
        nav.append(styled_button("Next ➡️", callback_data=f"adm:audrec:{page + 1}", style="primary"))
    if nav:
        btns.append(nav)
    btns.append([styled_button("↩️ Audit Dashboard", callback_data="adm:audit", style="danger")])
    await safe_edit(
        q.message,
        f"🕒 <b>RECENT ACTIVITY</b> · Page <b>{page + 1}/{total_pages}</b> ({total} total)\n{DIV}\n"
        + ("\n".join(blocks) if blocks else "<i>No logs yet.</i>"),
        reply_markup=InlineKeyboardMarkup(btns),
    )

async def cb_admin_audit_user(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    _, _, uid_s, page_s = q.data.split(":")
    uid, page = int(uid_s), int(page_s)
    per_page = 8
    rows, total, today_cnt = await db_audit_user(uid, offset=page * per_page, limit=per_page)
    total_pages = max(1, (total + per_page - 1) // per_page)
    uname = rows[0].get("username") if rows else ""
    blocks = []
    for r in rows:
        det = f"\n🔎 <code>{html.escape(r['detail'])}</code>" if r.get("detail") else ""
        blocks.append(f"<blockquote>📌 <b>{html.escape(r['action'])}</b>{det}\n🕒 <code>{_fmt_ist(r['ts'])}</code></blockquote>")
    btns = []
    nav = []
    if page > 0:
        nav.append(styled_button("⬅️ Prev", callback_data=f"adm:audusr:{uid}:{page - 1}", style="primary"))
    if page < total_pages - 1:
        nav.append(styled_button("Next ➡️", callback_data=f"adm:audusr:{uid}:{page + 1}", style="primary"))
    if nav:
        btns.append(nav)
    btns.append([styled_button("↩️ Audit Dashboard", callback_data="adm:audit", style="danger")])
    await safe_edit(
        q.message,
        f"👤 <b>USER ACTIVITY</b>\n{DIV}\n"
        f"{_fmt_user_link(uid, uname or '')}\n"
        f"📊 Today: <b>{today_cnt}</b> · All-time: <b>{total}</b> · Page <b>{page + 1}/{total_pages}</b>\n\n"
        + ("\n".join(blocks) if blocks else "<i>No activity recorded for this user.</i>"),
        reply_markup=InlineKeyboardMarkup(btns),
    )

# ─── CONFESSIONS (ANONYMOUS USER WALL + ADMIN VERIFICATION) ────────────────

async def cb_conf_home(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if await db_is_banned(q.from_user.id):
        await safe_edit(q.message, _banned_text())
        return
    if _is_maint_blocked(q.from_user.id):
        await safe_edit(q.message, _maint_text())
        return
    _clear_awaits(ctx)
    await _clear_credit_msg(ctx, q.message.chat_id)
    _save_panel(ctx, q.message)
    _, total_app = await db_list_confessions("approved", 0, 1)
    text = (
        f"💖 <b>CONFESSIONS CORNER</b> 🌹\n"
        f"{DIV}\n"
        f"<blockquote>"
        f"💌 <i>\"Every silent heart has a story waiting to be told...\"</i>\n\n"
        f"💗 Share your feelings with your crush <b>secretly & safely</b>!\n"
        f"🔒 <b>100% Anonymous Privacy Promise:</b> Your real name is kept strictly private and is <b>NEVER</b> shown publicly.\n"
        f"✨ Approved confessions: <b>{total_app}</b>"
        f"</blockquote>\n"
        f"{DIV}\n"
        f"👇 <i>Choose below, lovebird:</i>"
    )
    kb = InlineKeyboardMarkup([
        [
            styled_button("💌 Write Confession", callback_data="conf:write", style="danger"),
            styled_button("💖 Confession Wall", callback_data="conf:read:0", style="success"),
        ],
        [styled_button("↩️ Back to Menu", callback_data="user_home", style="primary")],
    ])
    await safe_edit(q.message, text, reply_markup=kb)

async def cb_conf_write(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if await db_is_banned(q.from_user.id):
        await safe_edit(q.message, _banned_text())
        return
    if await db_is_conf_blocked(q.from_user.id):
        await safe_edit(
            q.message,
            f"🚫 <b>CONFESSIONS RESTRICTED</b>\n{DIV}\n<blockquote>You have been restricted from submitting confessions.</blockquote>",
            reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Back", callback_data="conf:home", style="primary")]]),
        )
        return
    _clear_awaits(ctx)
    ctx.user_data["awaiting_conf_sender"] = True
    _save_panel(ctx, q.message)
    await safe_edit(
        q.message,
        f"💌 <b>CONFESSION • STEP 1/3</b> 🌹\n{DIV}\n"
        f"<blockquote>"
        f"💗 <i>\"Love begins in a whisper...\"</i>\n\n"
        f"First, send <b>your name</b> (strictly private — only used for admin safety verification).\n"
        f"🔒 <b>Promise:</b> On the public wall, only <b>Anonymous</b> is shown! 🤫"
        f"</blockquote>",
        reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data="conf:home", style="danger")]]),
    )

async def cb_conf_read(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if await db_is_banned(q.from_user.id):
        await safe_edit(q.message, _banned_text())
        return
    try:
        page = int(q.data.split(":")[2])
    except Exception:
        page = 0
    rows, total = await db_list_confessions("approved", offset=max(0, page), limit=1)
    if total == 0 or not rows:
        await safe_edit(
            q.message,
            f"💖 <b>CONFESSIONS WALL</b> 🌹\n{DIV}\n"
            f"<blockquote><i>No confessions yet... be the first brave heart to confess! 💌</i></blockquote>",
            reply_markup=InlineKeyboardMarkup([
                [styled_button("💌 Write First Confession", callback_data="conf:write", style="danger")],
                [styled_button("↩️ Back", callback_data="conf:home", style="primary")],
            ]),
        )
        return
    page = max(0, min(page, total - 1))
    c = rows[0]
    btns = []
    nav = []
    if page > 0:
        nav.append(styled_button("⬅️ Newer", callback_data=f"conf:read:{page - 1}", style="primary"))
    if page < total - 1:
        nav.append(styled_button("Older ➡️", callback_data=f"conf:read:{page + 1}", style="primary"))
    if nav:
        btns.append(nav)
    btns.append([
        styled_button("💌 Write Yours", callback_data="conf:write", style="danger"),
        styled_button("↩️ Back", callback_data="conf:home", style="success"),
    ])
    text = (
        f"💖 <b>CONFESSION #{total - page}</b> 🌹\n"
        f"{DIV}\n"
        f"<blockquote>"
        f"💕 {html.escape(c['message'] or '')}\n\n"
        f"<i>— From: <b>Anonymous</b> 💌</i>"
        f"</blockquote>\n"
        f"{DIV}\n"
        f"💘 <i>Page <b>{page + 1}/{total}</b> · Latest first ✨</i>"
    )
    await safe_edit(q.message, text, reply_markup=InlineKeyboardMarkup(btns))

async def _render_admin_conf(q, status: str, page: int):
    if status not in ("pending", "approved"):
        status = "pending"
    rows, total = await db_list_confessions(status, offset=max(0, page), limit=1)
    tabs = [
        styled_button(f"{'✅ ' if status=='pending' else ''}⏳ Pending", callback_data="adm:conf:pending:0", style="primary"),
        styled_button(f"{'✅ ' if status=='approved' else ''}Approved", callback_data="adm:conf:approved:0", style="success"),
    ]
    btns = [tabs]
    if not rows:
        btns.append([styled_button("↩️ Admin Panel", callback_data="admin_home", style="danger")])
        await safe_edit(
            q.message,
            f"💌 <b>ADMIN CONFESSIONS • {status.upper()}</b>\n{DIV}\n<i>No {status} confessions.</i>",
            reply_markup=InlineKeyboardMarkup(btns),
        )
        return
    c = rows[0]
    page = max(0, min(page, total - 1))
    blocked = await db_is_conf_blocked(c["sender_id"])
    ulnk = _fmt_user_link(c["sender_id"], c.get("sender_username") or "")
    if status == "pending":
        btns.append([
            styled_button("✅ Approve", callback_data=f"adm:confact:approved:{c['id']}:{status}:{page}", style="success"),
            styled_button("🚫 Reject & Delete", callback_data=f"adm:confact:rejected:{c['id']}:{status}:{page}", style="danger"),
        ])
    else:
        btns.append([
            styled_button("🗑 Delete Confession", callback_data=f"adm:confdel:{c['id']}:{page}", style="danger"),
        ])
    btns.append([
        styled_button("🔓 Unblock Conf" if blocked else "🛑 Block Conf", callback_data=f"adm:confblk:{c['sender_id']}:{0 if blocked else 1}:{status}:{page}", style=("success" if blocked else "danger")),
        styled_button("✉️ DM User", callback_data=f"adm:dmuser:{c['sender_id']}", style="primary"),
    ])
    nav = []
    if page > 0:
        nav.append(styled_button("⬅️ Prev", callback_data=f"adm:conf:{status}:{page - 1}", style="primary"))
    if page < total - 1:
        nav.append(styled_button("Next ➡️", callback_data=f"adm:conf:{status}:{page + 1}", style="primary"))
    if nav:
        btns.append(nav)
    btns.append([styled_button("↩️ Admin Panel", callback_data="admin_home", style="danger")])
    blk_txt = " · 🚫 <b>CONF BLOCKED</b>" if blocked else ""
    text = (
        f"💌 <b>CONFESSION REVIEW • {status.upper()} ({page + 1}/{total})</b>\n{DIV}\n"
        f"👤 <b>Sender:</b> {ulnk}{blk_txt}\n"
        f"🪪 <b>Entered Name:</b> <code>{html.escape(c.get('sender_name') or '—')}</code>\n"
        f"💘 <b>To (Crush):</b> <code>{html.escape(c.get('target_name') or '—')}</code>\n"
        f"🕒 <code>{_fmt_ist(c.get('created_at') or 0)}</code>\n"
        f"<blockquote>{html.escape(c.get('message') or '')}</blockquote>"
    )
    await safe_edit(q.message, text, reply_markup=InlineKeyboardMarkup(btns))

async def cb_admin_conf(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    _, _, status, page_s = q.data.split(":")
    await _render_admin_conf(q, status, int(page_s))

async def cb_admin_conf_act(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_admin(q.from_user.id):
        await q.answer()
        return
    _, _, new_status, cid_s, cur_status, page_s = q.data.split(":")
    cid = int(cid_s)
    c = await db_get_confession(cid)
    if new_status == "approved":
        await db_set_confession_status(cid, "approved")
        if c:
            try:
                await ctx.bot.send_message(
                    chat_id=c["sender_id"],
                    text=apply_premium_emojis(
                        f"💖 <b>CONFESSION APPROVED!</b> 🌸\n{DIV}\n"
                        f"<blockquote>✨ Your confession is now live <b>anonymously</b> on the Confession Wall! 💌</blockquote>"
                    ),
                    parse_mode=ParseMode.HTML,
                )
            except Exception:
                pass
        await q.answer("Approved & user notified!")
    else:
        await db_delete_confession(cid)
        if c:
            try:
                await ctx.bot.send_message(
                    chat_id=c["sender_id"],
                    text=apply_premium_emojis(
                        f"💌 <b>CONFESSION UPDATE</b>\n{DIV}\n"
                        f"<blockquote>Your submitted confession could not be approved and was removed.</blockquote>"
                    ),
                    parse_mode=ParseMode.HTML,
                )
            except Exception:
                pass
        await q.answer("Rejected, deleted & user notified!")
    await _render_admin_conf(q, cur_status, int(page_s))

async def cb_admin_conf_del(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_admin(q.from_user.id):
        await q.answer()
        return
    _, _, cid_s, page_s = q.data.split(":")
    await db_delete_confession(int(cid_s))
    await q.answer("Approved confession deleted!")
    await _render_admin_conf(q, "approved", int(page_s))

async def cb_admin_conf_block(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_admin(q.from_user.id):
        await q.answer()
        return
    _, _, uid_s, flag_s, cur_status, page_s = q.data.split(":")
    flag = bool(int(flag_s))
    await db_set_conf_blocked(int(uid_s), flag)
    await q.answer("User blocked from confessions!" if flag else "User unblocked!")
    await _render_admin_conf(q, cur_status, int(page_s))

# ─── ADMIN USER MANAGEMENT HUB (3-IN-1) ───────────────────────────────────

async def cb_admin_umgmt(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    _clear_awaits(ctx)
    uids = await db_all_user_ids()
    await safe_edit(
        q.message,
        f"👥 <b>USER MANAGEMENT</b>\n{DIV}\n"
        f"<blockquote>📊 Registered users: <b>{len(uids)}</b>\n"
        f"Choose an action below:</blockquote>",
        reply_markup=InlineKeyboardMarkup([
            [styled_button("👥 Manage Users (Grant / Revoke / Ban)", callback_data="adm:users:0", style="primary")],
            [styled_button("📢 Broadcast Message to All", callback_data="adm:broadcast", style="success")],
            [styled_button("✉️ Message a Specific User", callback_data="adm:dm", style="primary")],
            [styled_button("↩️ Admin Panel", callback_data="admin_home", style="danger")],
        ]),
    )

# ─── ADMIN CUSTOM DIRECT MESSAGE ───────────────────────────────────────────

async def cb_admin_dm(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    _clear_awaits(ctx)
    ctx.user_data["awaiting_dm_target"] = True
    _save_panel(ctx, q.message)
    await safe_edit(
        q.message,
        f"✉️ <b>MESSAGE A USER</b>\n{DIV}\n"
        f"<blockquote>Send the user's <b>Telegram ID</b> or <b>@username</b>, or pick from the list below:</blockquote>",
        reply_markup=InlineKeyboardMarkup([
            [styled_button("👥 Pick from Users", callback_data="adm:dmpick:0", style="success")],
            [styled_button("↩️ Admin Panel", callback_data="admin_home", style="danger")],
        ]),
    )

async def cb_admin_dm_pick(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    _clear_awaits(ctx)
    page = int(q.data.split(":")[2])
    rows, total = await db_list_users(offset=page * USERS_PER_PAGE, limit=USERS_PER_PAGE)
    btns = [
        [styled_button(f"👤 @{r['username']}" if r.get("username") else f"👤 {r['tg_id']}", callback_data=f"adm:dmuser:{r['tg_id']}", style="primary")]
        for r in rows
    ]
    nav = []
    if page > 0:
        nav.append(styled_button("⬅️ Prev", callback_data=f"adm:dmpick:{page - 1}", style="primary"))
    if (page + 1) * USERS_PER_PAGE < total:
        nav.append(styled_button("Next ➡️", callback_data=f"adm:dmpick:{page + 1}", style="primary"))
    if nav:
        btns.append(nav)
    btns.append([styled_button("↩️ Back", callback_data="adm:dm", style="danger")])
    await safe_edit(
        q.message,
        f"👥 <b>PICK USER TO MESSAGE ({total})</b>\n{DIV}",
        reply_markup=InlineKeyboardMarkup(btns),
    )

async def cb_admin_dm_user(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    uid = int(q.data.split(":")[2])
    _clear_awaits(ctx)
    ctx.user_data["dm_target_id"] = uid
    ctx.user_data["awaiting_dm_text"] = True
    _save_panel(ctx, q.message)
    await safe_edit(
        q.message,
        f"✉️ <b>SEND MESSAGE</b>\n{DIV}\n"
        f"<blockquote>To user ID: <code>{uid}</code>\nType your message below and send:</blockquote>",
        reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data="adm:dm", style="danger")]]),
    )

async def cb_admin_toggle_maint(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    global _MAINTENANCE
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    _MAINTENANCE = not _MAINTENANCE
    await db_set_setting("maintenance", "1" if _MAINTENANCE else "0")
    await cb_admin_home(update, ctx)

def _render_user_support(active: dict = None) -> tuple[str, InlineKeyboardMarkup]:
    if active:
        waiting = active["turn"] == "admin"
        badge = "⏳ <b>Waiting for Admin Reply (Read-Only)</b>" if waiting else "🟢 <b>Admin Replied — You Can Reply</b>"
        text = (
            f"💬 <b>SUPPORT TICKET #{active['id']}</b>\n"
            f"{DIV}\n"
            f"{badge}\n"
            f"<blockquote>{_fmt_thread(active['messages'], viewer='user')}</blockquote>\n"
            f"<i>Only 1 active ticket allowed until admin closes it.</i>"
        )
        rows = []
        if not waiting:
            rows.append([styled_button("✏️ Reply to Admin", callback_data=f"sup:reply:{active['id']}", style="success")])
        rows.append([styled_button("📁 Closed Tickets", callback_data="sup:closed:0", style="primary")])
        rows.append([styled_button("↩️ Back to Menu", callback_data="user_home", style="danger")])
        return text, InlineKeyboardMarkup(rows)

    text = (
        f"💬 <b>HELP & SUPPORT</b> ⚡\n"
        f"{DIV}\n"
        f"<blockquote>"
        f"🎯 Need help with VPP Bot?\n"
        f"✨ Open a private ticket to chat with the Admin.\n"
        f"🛡️ Only <b>1 active ticket</b> allowed at a time."
        f"</blockquote>"
    )
    kb = InlineKeyboardMarkup([
        [styled_button("🆕 Create Ticket", callback_data="sup:new", style="primary")],
        [styled_button("📁 Closed Tickets", callback_data="sup:closed:0", style="success")],
        [styled_button("↩️ Back to Menu", callback_data="user_home", style="danger")],
    ])
    return text, kb

async def cb_support_home(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if _is_maint_blocked(q.from_user.id):
        await safe_edit(q.message, _maint_text())
        return
    ctx.user_data["awaiting_ticket_new"] = False
    ctx.user_data["awaiting_ticket_reply"] = None
    ctx.user_data["awaiting_search"] = False
    active = await db_get_active_ticket(q.from_user.id)
    text, kb = _render_user_support(active)
    _save_panel(ctx, q.message)
    await safe_edit(q.message, text, reply_markup=kb)

async def cb_ticket_new(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if _is_maint_blocked(q.from_user.id):
        await safe_edit(q.message, _maint_text())
        return
    active = await db_get_active_ticket(q.from_user.id)
    if active:
        text, kb = _render_user_support(active)
        await safe_edit(q.message, text, reply_markup=kb)
        return
    ctx.user_data["awaiting_ticket_new"] = True
    _save_panel(ctx, q.message)
    await safe_edit(
        q.message,
        f"🆕 <b>CREATE SUPPORT TICKET</b>\n{DIV}\n"
        f"<blockquote>✍️ Send your message or issue below.\n"
        f"⏳ After sending, the ticket becomes read-only until Admin replies.</blockquote>",
        reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data="sup:home", style="danger")]]),
    )

async def cb_ticket_reply(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    tid = int(q.data.split(":")[2])
    t = await db_get_ticket(tid)
    if not t or t["user_id"] != q.from_user.id or t["status"] != "open" or t["turn"] != "user":
        await safe_edit(q.message, "⏳ <b>Ticket is currently read-only.</b>",
                        reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Back", callback_data="sup:home", style="danger")]]))
        return
    ctx.user_data["awaiting_ticket_reply"] = tid
    _save_panel(ctx, q.message)
    await safe_edit(
        q.message,
        f"✏️ <b>REPLY TO TICKET #{tid}</b>\n{DIV}\n"
        f"<blockquote>Send your single reply below. It will lock again until Admin responds.</blockquote>",
        reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data="sup:home", style="danger")]]),
    )

async def cb_user_closed_tickets(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    page = int(q.data.split(":")[2])
    rows, total = await db_user_closed_tickets(q.from_user.id, offset=page * TICKETS_PER_PAGE, limit=TICKETS_PER_PAGE)
    if not rows:
        await safe_edit(q.message, f"📁 <b>CLOSED TICKETS</b>\n{DIV}\n<i>No closed tickets yet.</i>",
                        reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Back", callback_data="sup:home", style="danger")]]))
        return
    blocks = [
        f"<blockquote>✅ <b>Ticket #{r['id']}</b> · <i>{human_time(r['closed_at'])}</i>\n{_fmt_thread(r['messages'], viewer='user')}</blockquote>"
        for r in rows
    ]
    nav = []
    if page > 0:
        nav.append(styled_button("↩️ Prev", callback_data=f"sup:closed:{page - 1}", style="primary"))
    if (page + 1) * TICKETS_PER_PAGE < total:
        nav.append(styled_button("🔁 Next", callback_data=f"sup:closed:{page + 1}", style="primary"))
    kb_rows = [nav] if nav else []
    kb_rows.append([styled_button("↩️ Back", callback_data="sup:home", style="danger")])
    await safe_edit(q.message, f"📁 <b>CLOSED TICKETS ({total})</b>\n{DIV}\n" + "\n".join(blocks),
                    reply_markup=InlineKeyboardMarkup(kb_rows))

def _render_admin_ticket(t: dict) -> tuple[str, InlineKeyboardMarkup]:
    status_badge = "🟢 OPEN" if t["status"] == "open" else "✅ CLOSED"
    turn_badge = "🔥 Needs Admin Reply" if (t["status"] == "open" and t["turn"] == "admin") else ("⏳ Waiting for User" if t["status"] == "open" else "📁 Archived")
    text = (
        f"💬 <b>TICKET #{t['id']}</b> · {status_badge}\n"
        f"{DIV}\n"
        f"👤 {_fmt_user_link(t['user_id'], t['username'])}\n"
        f"⚡ <b>State:</b> {turn_badge}\n"
        f"<blockquote>{_fmt_thread(t['messages'], viewer='admin')}</blockquote>"
    )
    rows = []
    if t["status"] == "open":
        rows.append([
            styled_button("✏️ Reply", callback_data=f"atr:{t['id']}", style="primary"),
            styled_button("✅ Close Ticket", callback_data=f"atc:{t['id']}", style="danger"),
        ])
    rows.append([styled_button("👤 Open User", url=f"tg://user?id={t['user_id']}", style="success")])
    back_status = "open" if t["status"] == "open" else "closed"
    rows.append([styled_button("↩️ Back to Tickets", callback_data=f"atk:{back_status}:0", style="danger")])
    return text, InlineKeyboardMarkup(rows)

async def cb_admin_tickets(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    ctx.user_data["awaiting_admin_reply"] = None
    _, status, page_s = q.data.split(":")
    page = int(page_s)
    rows, total = await db_list_tickets(status, offset=page * TICKETS_PER_PAGE, limit=TICKETS_PER_PAGE)
    btns = []
    for r in rows:
        tag = "🔥" if (status == "open" and r["turn"] == "admin") else ("⏳" if status == "open" else "✅")
        uname = f"@{r['username']}" if r["username"] else f"ID {r['user_id']}"
        btns.append([styled_button(f"{tag} #{r['id']} • {uname}", callback_data=f"atv:{r['id']}", style="primary")])
    nav = []
    if page > 0:
        nav.append(styled_button("↩️ Prev", callback_data=f"atk:{status}:{page - 1}", style="primary"))
    if (page + 1) * TICKETS_PER_PAGE < total:
        nav.append(styled_button("🔁 Next", callback_data=f"atk:{status}:{page + 1}", style="primary"))
    if nav:
        btns.append(nav)
    btns.append([
        styled_button("🔥 Active", callback_data="atk:open:0", style="success"),
        styled_button("✅ Closed", callback_data="atk:closed:0", style="primary"),
    ])
    btns.append([styled_button("↩️ Admin Panel", callback_data="admin_home", style="danger")])
    title = "ACTIVE" if status == "open" else "CLOSED"
    body = f"<i>Page {page + 1} · Total: {total}</i>" if rows else "<i>No tickets in this category.</i>"
    await safe_edit(q.message, f"💬 <b>{title} TICKETS ({total})</b>\n{DIV}\n{body}",
                    reply_markup=InlineKeyboardMarkup(btns))

async def cb_admin_ticket_view(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    tid = int(q.data.split(":")[1])
    t = await db_get_ticket(tid)
    if not t:
        await q.answer("Ticket not found.", show_alert=True)
        return
    text, kb = _render_admin_ticket(t)
    _save_panel(ctx, q.message)
    await safe_edit(q.message, text, reply_markup=kb)

async def cb_admin_ticket_reply(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id):
        return
    tid = int(q.data.split(":")[1])
    ctx.user_data["awaiting_admin_reply"] = tid
    _save_panel(ctx, q.message)
    await safe_edit(
        q.message,
        f"✏️ <b>ADMIN REPLY • Ticket #{tid}</b>\n{DIV}\n"
        f"<blockquote>Type your reply below. The user will be notified and unlocked to reply once.</blockquote>",
        reply_markup=InlineKeyboardMarkup([[styled_button("↩️ Cancel", callback_data=f"atv:{tid}", style="danger")]]),
    )

async def cb_admin_ticket_close(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer("Ticket closed!")
    if not is_admin(q.from_user.id):
        return
    tid = int(q.data.split(":")[1])
    t = await db_get_ticket(tid)
    if not t:
        return
    await db_close_ticket(tid)
    try:
        await ctx.bot.send_message(
            chat_id=t["user_id"],
            text=apply_premium_emojis(
                f"✅ <b>TICKET #{tid} CLOSED</b>\n{DIV}\n"
                f"<blockquote>Your support ticket has been resolved and saved to <b>Closed Tickets</b>.\n"
                f"You can now open a new ticket anytime.</blockquote>"
            ),
            parse_mode=ParseMode.HTML,
        )
    except Exception:
        pass
    t = await db_get_ticket(tid)
    text, kb = _render_admin_ticket(t)
    await safe_edit(q.message, text, reply_markup=kb)

async def cb_pick_student(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    hits = ctx.user_data.get("last_hits") or []
    try:
        idx = int(q.data.split(":", 1)[1])
        s = hits[idx]
    except Exception:
        await safe_edit(q.message, "⚠️ <b>Selection expired — please search again.</b>")
        return
    ctx.user_data["entity_type"] = "student"
    ctx.user_data["current_student"] = s
    ctx.user_data["current_back"] = "back_to_results"
    ctx.user_data["last_docs"] = _extract_docs(s)
    text, kb = format_student_tab(s, "overview", "back_to_results")
    await safe_edit(q.message, text, reply_markup=kb, disable_web_page_preview=True)

async def cb_student_tab(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if ctx.user_data.get("entity_type") == "faculty":
        await cb_fac_back(update, ctx)
        return
    s = ctx.user_data.get("current_student")
    if not s:
        await safe_edit(q.message, "⚠️ <b>Session expired — please search again.</b>")
        return
    tab = q.data.split(":", 1)[1]
    ctx.user_data["last_docs"] = _extract_docs(s)
    back_cb = ctx.user_data.get("current_back", "user_home")
    text, kb = format_student_tab(s, tab, back_cb)
    # If coming back from a photo/document message, replace it with the text card
    if q.message.photo or q.message.document:
        try:
            await q.message.delete()
        except Exception:
            pass
        sent = await send_rich(q.message, text, reply_markup=kb, disable_web_page_preview=True)
        _save_panel(ctx, sent)
        return
    _save_panel(ctx, q.message)
    await safe_edit(q.message, text, reply_markup=kb, disable_web_page_preview=True)

async def cb_view_doc(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    import io
    from telegram import InputMediaPhoto, InputMediaDocument
    q = update.callback_query

    # Prevent button spamming while another document is still loading
    if ctx.user_data.get("doc_loading"):
        await q.answer("⏳ Please wait, document is loading...")
        return
    await q.answer("⏳ Loading...")

    docs = ctx.user_data.get("last_docs") or []
    try:
        idx = int(q.data.split(":", 1)[1])
        label, url = docs[idx]
    except Exception:
        await q.answer("File expired — search again.", show_alert=True)
        return

    is_fac = ctx.user_data.get("entity_type") == "faculty"
    kb = _docs_kb(
        docs,
        active_idx=idx,
        back_cb=("fac:back" if is_fac else "tab:overview"),
        search_cb=("fac:search" if is_fac else "search_student"),
    )
    s = ctx.user_data.get("current_student") or {}
    sname = html.escape(_clean(s.get("name")) or "Student")
    demoji = _doc_emoji(label)
    caption = apply_premium_emojis(
        f"👤 <b>{sname}</b>\n"
        f"{demoji} <b>{html.escape(label)}</b> ✨"
    )

    ctx.user_data["doc_loading"] = True
    try:
        is_img_url = bool(url.lower().split("?")[0].endswith((".jpg", ".jpeg", ".png", ".webp")))

        # Ultra-fast path 1: cached Telegram file_id (instant, 0ms download/upload)
        cached = _TG_FILE_ID_CACHE.get(url)
        if cached:
            file_id, is_img = cached
            if q.message.photo or q.message.document:
                media = (
                    InputMediaPhoto(media=file_id, caption=caption, parse_mode=ParseMode.HTML)
                    if is_img else
                    InputMediaDocument(media=file_id, caption=caption, parse_mode=ParseMode.HTML)
                )
                await q.message.edit_media(media=media, reply_markup=kb)
                _save_panel(ctx, q.message)
                return
            if is_img:
                sent = await q.message.reply_photo(photo=file_id, caption=caption, parse_mode=ParseMode.HTML, reply_markup=kb)
            else:
                sent = await q.message.reply_document(document=file_id, caption=caption, parse_mode=ParseMode.HTML, reply_markup=kb)
            _save_panel(ctx, sent)
            try:
                await q.message.delete()
            except Exception:
                pass
            return

        # Ultra-fast path 2: let Telegram fetch public CDN URLs directly (no PC bandwidth, still hides URL from user!)
        if not url.startswith(VPP):
            try:
                if q.message.photo or q.message.document:
                    media = (
                        InputMediaPhoto(media=url, caption=caption, parse_mode=ParseMode.HTML)
                        if is_img_url else
                        InputMediaDocument(media=url, caption=caption, parse_mode=ParseMode.HTML)
                    )
                    edited = await q.message.edit_media(media=media, reply_markup=kb)
                    _save_panel(ctx, edited)
                    if is_img_url and getattr(edited, "photo", None):
                        _cache_file_id(url, edited.photo[-1].file_id, True)
                    elif not is_img_url and getattr(edited, "document", None):
                        _cache_file_id(url, edited.document.file_id, False)
                    return
                if is_img_url:
                    sent = await q.message.reply_photo(photo=url, caption=caption, parse_mode=ParseMode.HTML, reply_markup=kb)
                    if sent.photo:
                        _cache_file_id(url, sent.photo[-1].file_id, True)
                else:
                    sent = await q.message.reply_document(document=url, caption=caption, parse_mode=ParseMode.HTML, reply_markup=kb)
                    if sent.document:
                        _cache_file_id(url, sent.document.file_id, False)
                _save_panel(ctx, sent)
                try:
                    await q.message.delete()
                except Exception:
                    pass
                return
            except Exception:
                pass  # Fall back to server-side download below

        # Fallback path: download via persistent pooled HTTP client
        fetch_url = url
        req_headers = {}
        if url.startswith(_VPP_UPLOADS_BASE):
            cookie = await db_get_cookie()
            if not cookie or not cookie.get("token"):
                await q.answer("Admin session expired — cannot load file.", show_alert=True)
                return
            auth_h = {"Authorization": f"Bearer {cookie['token']}"}
            fname = url[len(_VPP_UPLOADS_BASE):].split("?", 1)[0]
            sr = await _get_http().get(SIGN_URL, params={"path": fname}, headers=auth_h)
            if sr.status_code == 200:
                signed = (sr.json() or {}).get("url")
                if signed:
                    fetch_url = signed
                else:
                    req_headers = auth_h
            else:
                await q.answer(f"Failed to sign file URL (HTTP {sr.status_code})", show_alert=True)
                return
        elif url.startswith(VPP):
            cookie = await db_get_cookie()
            if cookie and cookie.get("token"):
                req_headers["Authorization"] = f"Bearer {cookie['token']}"
        r = await _get_http().get(fetch_url, headers=req_headers)
        if r.status_code != 200 or not r.content:
            msg = (
                "Server requires a signed link for this file."
                if r.status_code in (401, 403) and url.startswith(VPP)
                else f"Failed to load (HTTP {r.status_code})"
            )
            await q.answer(msg, show_alert=True)
            return

        ctype = (r.headers.get("content-type") or "").lower()
        buf = io.BytesIO(r.content)
        is_img = "image/" in ctype or url.lower().split("?")[0].endswith((".jpg", ".jpeg", ".png", ".webp"))
        buf.name = f"{label.replace(' ', '_').lower()}{'.jpg' if is_img else '.pdf'}"

        if q.message.photo or q.message.document:
            media = (
                InputMediaPhoto(media=buf, caption=caption, parse_mode=ParseMode.HTML)
                if is_img else
                InputMediaDocument(media=buf, caption=caption, parse_mode=ParseMode.HTML)
            )
            edited = await q.message.edit_media(media=media, reply_markup=kb)
            _save_panel(ctx, edited)
            if is_img and getattr(edited, "photo", None):
                _cache_file_id(url, edited.photo[-1].file_id, True)
            elif not is_img and getattr(edited, "document", None):
                _cache_file_id(url, edited.document.file_id, False)
            return

        # Send new media FIRST, then delete old text card (no disappear gap!)
        if is_img:
            sent = await q.message.reply_photo(photo=buf, caption=caption, parse_mode=ParseMode.HTML, reply_markup=kb)
            if sent.photo:
                _cache_file_id(url, sent.photo[-1].file_id, True)
        else:
            sent = await q.message.reply_document(document=buf, caption=caption, parse_mode=ParseMode.HTML, reply_markup=kb)
            if sent.document:
                _cache_file_id(url, sent.document.file_id, False)
        _save_panel(ctx, sent)
        try:
            await q.message.delete()
        except Exception:
            pass
    except Exception as e:
        await q.answer(f"Error: {str(e)[:80]}", show_alert=True)
    finally:
        ctx.user_data["doc_loading"] = False

async def cb_back_to_results(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    hits = ctx.user_data.get("last_hits") or []
    query = ctx.user_data.get("last_query") or ""
    if not hits:
        await cb_user_home(update, ctx)
        return
    await safe_edit(
        q.message,
        f"🎯 <b>{len(hits)} Students Found</b> for <code>{html.escape(query)}</code>\n"
        f"{DIV}\n"
        f"👇 <i>Choose a student to view full details:</i>",
        reply_markup=_build_picker_markup(hits),
    )

# ─── MAIN ──────────────────────────────────────────────────────────────────

def main():
    import warnings
    from telegram.warnings import PTBUserWarning
    warnings.filterwarnings("ignore", category=PTBUserWarning)

    app = (
        ApplicationBuilder()
        .token(BOT_TOKEN)
        .concurrent_updates(True)
        .connect_timeout(15.0)
        .read_timeout(30.0)
        .write_timeout(30.0)
        .media_write_timeout(45.0)
        .pool_timeout(15.0)
        .get_updates_connect_timeout(15.0)
        .get_updates_read_timeout(30.0)
        .get_updates_write_timeout(15.0)
        .get_updates_pool_timeout(15.0)
        .build()
    )

    login_conv = ConversationHandler(
        entry_points=[CallbackQueryHandler(cb_admin_login,
                                           pattern="^admin_login$")],
        states={
            ASK_EMAIL: [MessageHandler(filters.TEXT & ~filters.COMMAND,
                                       got_email)],
            ASK_PASS:  [MessageHandler(filters.TEXT & ~filters.COMMAND,
                                       got_password)],
        },
        fallbacks=[CommandHandler("cancel", cancel_login)],
        per_user=True,
    )

    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("admin", cmd_admin))
    app.add_handler(login_conv)
    app.add_handler(CallbackQueryHandler(cb_stud_home, pattern="^stud:home$"))
    app.add_handler(CallbackQueryHandler(cb_stud_browse, pattern="^stud:browse$"))
    app.add_handler(CallbackQueryHandler(cb_stud_br_branch, pattern="^stud:br:"))
    app.add_handler(CallbackQueryHandler(cb_stud_br_year, pattern="^stud:yr:"))
    app.add_handler(CallbackQueryHandler(cb_stud_br_gender, pattern="^stud:gn:"))
    app.add_handler(CallbackQueryHandler(cb_stud_br_page, pattern="^stud:bp:"))
    app.add_handler(CallbackQueryHandler(cb_stud_br_view, pattern="^stud:bview:"))
    app.add_handler(CallbackQueryHandler(cb_fac_home, pattern="^fac:home$"))
    app.add_handler(CallbackQueryHandler(cb_fac_browse, pattern="^fac:browse$"))
    app.add_handler(CallbackQueryHandler(cb_fac_br_type, pattern="^fac:bt:"))
    app.add_handler(CallbackQueryHandler(cb_fac_br_dept, pattern="^fac:bd:"))
    app.add_handler(CallbackQueryHandler(cb_fac_br_page, pattern="^fac:bp:"))
    app.add_handler(CallbackQueryHandler(cb_fac_br_view, pattern="^fac:bview:"))
    app.add_handler(CallbackQueryHandler(cb_fac_sal_page, pattern="^fac:sal:[0-9]+$"))
    app.add_handler(CallbackQueryHandler(cb_fac_sal_search, pattern="^fac:sal_search$"))
    app.add_handler(CallbackQueryHandler(cb_fac_sal_view, pattern="^fac:salview:[0-9]+$"))
    app.add_handler(CallbackQueryHandler(cb_fac_sal_for, pattern="^fac:salfor:"))
    app.add_handler(CallbackQueryHandler(cb_fac_sal_pdf, pattern="^fac:salpdf:"))
    app.add_handler(CallbackQueryHandler(cb_fac_search, pattern="^fac:search$"))
    app.add_handler(CallbackQueryHandler(cb_fac_back, pattern="^fac:back$"))
    app.add_handler(CallbackQueryHandler(cb_fac_pick, pattern="^facpick:"))
    app.add_handler(CallbackQueryHandler(cb_fac_bday, pattern="^fac:bday$"))
    app.add_handler(CallbackQueryHandler(cb_fac_bday_search, pattern="^fac:bday_search$"))
    app.add_handler(CallbackQueryHandler(cb_user_plans, pattern="^usr:plans$"))
    app.add_handler(CallbackQueryHandler(cb_user_redeem, pattern="^usr:redeem$"))
    app.add_handler(CallbackQueryHandler(cb_admin_broadcast, pattern="^adm:broadcast$"))
    app.add_handler(CallbackQueryHandler(cb_admin_plans, pattern="^adm:plans$"))
    app.add_handler(CallbackQueryHandler(cb_admin_plan_view, pattern="^adm:plan:"))
    app.add_handler(CallbackQueryHandler(cb_admin_plan_gen, pattern="^adm:plangen:"))
    app.add_handler(CallbackQueryHandler(cb_admin_plan_price, pattern="^adm:planprice:"))
    app.add_handler(CallbackQueryHandler(cb_admin_setlimit, pattern="^adm:setlimit$"))
    app.add_handler(CallbackQueryHandler(cb_admin_users, pattern="^adm:users:"))
    app.add_handler(CallbackQueryHandler(cb_admin_user_grant, pattern="^adm:grant:"))
    app.add_handler(CallbackQueryHandler(cb_admin_user_gift, pattern="^adm:gift:"))
    app.add_handler(CallbackQueryHandler(cb_admin_user_ban, pattern="^adm:ban:"))
    app.add_handler(CallbackQueryHandler(cb_admin_toggle_free, pattern="^adm:toggle_free$"))
    app.add_handler(CallbackQueryHandler(cb_admin_audit, pattern="^adm:audit$"))
    app.add_handler(CallbackQueryHandler(cb_admin_audit_recent, pattern="^adm:audrec:"))
    app.add_handler(CallbackQueryHandler(cb_admin_audit_user, pattern="^adm:audusr:"))
    app.add_handler(CallbackQueryHandler(cb_conf_home, pattern="^conf:home$"))
    app.add_handler(CallbackQueryHandler(cb_conf_write, pattern="^conf:write$"))
    app.add_handler(CallbackQueryHandler(cb_conf_read, pattern="^conf:read:"))
    app.add_handler(CallbackQueryHandler(cb_admin_conf, pattern="^adm:conf:"))
    app.add_handler(CallbackQueryHandler(cb_admin_conf_act, pattern="^adm:confact:"))
    app.add_handler(CallbackQueryHandler(cb_admin_conf_del, pattern="^adm:confdel:"))
    app.add_handler(CallbackQueryHandler(cb_admin_conf_block, pattern="^adm:confblk:"))
    app.add_handler(CallbackQueryHandler(cb_admin_umgmt, pattern="^adm:umgmt$"))
    app.add_handler(CallbackQueryHandler(cb_admin_dm, pattern="^adm:dm$"))
    app.add_handler(CallbackQueryHandler(cb_admin_dm_pick, pattern="^adm:dmpick:"))
    app.add_handler(CallbackQueryHandler(cb_admin_dm_user, pattern="^adm:dmuser:"))
    app.add_handler(CallbackQueryHandler(cb_admin_toggle_maint, pattern="^admin_toggle_maint$"))
    app.add_handler(CallbackQueryHandler(cb_support_home, pattern="^sup:home$"))
    app.add_handler(CallbackQueryHandler(cb_ticket_new, pattern="^sup:new$"))
    app.add_handler(CallbackQueryHandler(cb_ticket_reply, pattern="^sup:reply:"))
    app.add_handler(CallbackQueryHandler(cb_user_closed_tickets, pattern="^sup:closed:"))
    app.add_handler(CallbackQueryHandler(cb_admin_tickets, pattern="^atk:"))
    app.add_handler(CallbackQueryHandler(cb_admin_ticket_view, pattern="^atv:"))
    app.add_handler(CallbackQueryHandler(cb_admin_ticket_reply, pattern="^atr:"))
    app.add_handler(CallbackQueryHandler(cb_admin_ticket_close, pattern="^atc:"))
    app.add_handler(CallbackQueryHandler(cb_student_tab,
                                         pattern="^tab:"))
    app.add_handler(CallbackQueryHandler(cb_view_doc,
                                         pattern="^doc:"))
    app.add_handler(CallbackQueryHandler(cb_pick_student,
                                         pattern="^pick:"))
    app.add_handler(CallbackQueryHandler(cb_back_to_results,
                                         pattern="^back_to_results$"))
    app.add_handler(CallbackQueryHandler(cb_admin_home,
                                         pattern="^admin_home$"))
    app.add_handler(CallbackQueryHandler(cb_user_home,
                                         pattern="^user_home$"))
    app.add_handler(CallbackQueryHandler(cb_search_student,
                                         pattern="^search_student$"))
    app.add_handler(CallbackQueryHandler(cb_user_status,
                                         pattern="^user_status$"))
    app.add_handler(CallbackQueryHandler(cb_admin_cookies,
                                         pattern="^admin_cookies$"))
    app.add_handler(CallbackQueryHandler(cb_admin_status,
                                         pattern="^admin_status$"))
    app.add_handler(MessageHandler(
        filters.TEXT & ~filters.COMMAND & filters.ChatType.PRIVATE,
        handle_search))

    async def on_startup(app):
        global _MAINTENANCE, _FREE_MODE, _DAILY_LIMIT
        await db_init()
        _MAINTENANCE = (await db_get_setting("maintenance", "0")) == "1"
        _FREE_MODE = (await db_get_setting("free_mode", "0")) == "1"
        _DAILY_LIMIT = int(await db_get_setting("daily_free_limit", "3") or "3")
        _get_http()
        await load_cache()
        await _load_faculty_cache()
        print(f"[*] VPP Bot started (maintenance={'ON' if _MAINTENANCE else 'OFF'}, free_mode={'ON' if _FREE_MODE else 'OFF'}, daily_limit={_DAILY_LIMIT})")

    async def on_shutdown(app):
        global _HTTP_CLIENT
        if _HTTP_CLIENT and not _HTTP_CLIENT.is_closed:
            await _HTTP_CLIENT.aclose()

    app.add_error_handler(error_handler)
    app.post_init = on_startup
    app.post_shutdown = on_shutdown
    app.run_polling(
        allowed_updates=Update.ALL_TYPES,
        bootstrap_retries=-1,
        drop_pending_updates=False,
    )

if __name__ == "__main__":
    main()