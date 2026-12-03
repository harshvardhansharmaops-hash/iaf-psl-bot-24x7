#!/usr/bin/env python3
"""
IAF Agniveervayu 01/2027 PSL Monitor — GitHub Actions Edition
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Runs as a cron job via GitHub Actions every 10 minutes.
- Checks ONLY EDCIL Agniveervayu psl.html + home page for 01/2027 PSL PDFs
- Processes Telegram commands (/status, /check, /demo, /dl, /help) + buttons
- Commits state files back to repo (needs Read & Write workflow permission)
- Uses curl_cffi + optional PROXY_URL + web proxies to bypass 403 blocks
"""

import os
import sys
import re
import json
import time
import hashlib
import difflib
import html as html_lib
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.parse import urljoin, quote

import requests
from bs4 import BeautifulSoup
import urllib3
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

try:
    from curl_cffi import requests as cf_requests
    HAS_CURL_CFFI = True
except ImportError:
    HAS_CURL_CFFI = False

# ─── CONFIGURATION ────────────────────────────────────────────────────────
BOT_TOKEN          = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
PROXY_URL          = os.getenv("PROXY_URL", "").strip()  # Optional HTTP/HTTPS/SOCKS proxy secret
ADMIN_ID           = os.getenv("ADMIN_ID", "8960222553").strip()
CHAT_IDS           = [c.strip() for c in os.getenv("CHAT_IDS", "8960222553").split(",") if c.strip()]
RUN_DURATION_SEC   = int(os.getenv("RUN_DURATION_SEC", "225"))   # ~3m 45s active loop per 5-min cron run
CHECK_INTERVAL_SEC = int(os.getenv("CHECK_INTERVAL_SEC", "60"))  # Check EDCIL every 60 seconds

MONITOR_URLS = [
    ("EDCIL Agniveervayu PSL Page", "https://iafrecruitment.edcil.co.in/agniveervayu/psl.html"),
    ("EDCIL Agniveervayu Home",     "https://iafrecruitment.edcil.co.in/agniveervayu/"),
]

BASE_EDCIL = "https://iafrecruitment.edcil.co.in/agniveervayu/"

KEYWORDS = [
    r"enrol(?:l)?ment\s+list.*01[\s/\\-]*2027",
    r"01[\s/\\-]*2027.*enrol(?:l)?ment",
    r"enrol(?:l)?ment\s+list",
    r"call\s+letter.*01[\s/\\-]*2027",
    r"provisional\s+select\s+list",
    r"PSL.*01[\s/\\-]*2027",
    r"01[\s/\\-]*2027.*PSL",
    r"select\s+list.*2027",
    r"merit\s+list.*2027",
]

IST = timezone(timedelta(hours=5, minutes=30))
MAX_TG_MSG_LEN = 3900
MAX_TG_FILE_BYTES = 48 * 1024 * 1024

# ─── STATE FILES (committed back to repo by workflow) ─────────────────────
STATE_DIR      = Path(__file__).parent / "state"
SEEN_FILE      = STATE_DIR / "seen_pdfs.txt"
UPDATE_ID_FILE = STATE_DIR / "last_update_id.txt"
HASH_FILE      = STATE_DIR / "page_hashes.json"
SNAPSHOT_FILE  = STATE_DIR / "page_snapshots.json"
CHATS_FILE     = STATE_DIR / "registered_chats.txt"
MUTED_FILE     = STATE_DIR / "muted_chats.txt"
STATS_FILE         = STATE_DIR / "stats.json"
DEMO_FILE          = STATE_DIR / "last_demo_pdfs.json"
WORKING_PROXY_FILE = STATE_DIR / "working_proxy.txt"
PENDING_SEND_FILE  = STATE_DIR / "pending_send.json"
SENT_MSGS_FILE     = STATE_DIR / "sent_messages.json"
PENDING_ADMIN_FILE = STATE_DIR / "pending_admin_action.json"

STATE_DIR.mkdir(exist_ok=True)

# ─── LOGGING ──────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("IAF-GitHub")

# ─── BROWSER HEADERS ─────────────────────────────────────────────────────
CHROME_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9,hi;q=0.8",
    "Accept-Encoding": "gzip, deflate",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "none",
    "Sec-Fetch-User": "?1",
    "Upgrade-Insecure-Requests": "1",
    "Connection": "keep-alive",
    "Cache-Control": "max-age=0",
}

LAST_WORKING_METHOD = None
CACHED_IN_PROXY = None
CACHED_PROXY_POOL = []

# ─── STATE HELPERS ────────────────────────────────────────────────────────
def load_seen() -> set:
    if SEEN_FILE.exists():
        return set(line.strip() for line in SEEN_FILE.read_text(encoding="utf-8").splitlines() if line.strip())
    return set()

def save_seen(key: str):
    with open(SEEN_FILE, "a", encoding="utf-8") as f:
        f.write(key + "\n")

def load_hashes() -> dict:
    if HASH_FILE.exists():
        try:
            return json.loads(HASH_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {}

def save_hashes(hashes: dict):
    HASH_FILE.write_text(json.dumps(hashes, indent=2), encoding="utf-8")

def load_snapshots() -> dict:
    if SNAPSHOT_FILE.exists():
        try:
            return json.loads(SNAPSHOT_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {}

def save_snapshots(snapshots: dict):
    SNAPSHOT_FILE.write_text(json.dumps(snapshots, indent=1, ensure_ascii=False), encoding="utf-8")

def load_pending_send() -> dict:
    if PENDING_SEND_FILE.exists():
        try:
            return json.loads(PENDING_SEND_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {"awaiting": False, "text": "", "sent_to": []}

def save_pending_send(data: dict):
    PENDING_SEND_FILE.write_text(json.dumps(data, indent=1, ensure_ascii=False), encoding="utf-8")

def load_sent_msgs() -> list:
    if SENT_MSGS_FILE.exists():
        try:
            return json.loads(SENT_MSGS_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return []

def save_sent_msgs(items: list):
    SENT_MSGS_FILE.write_text(json.dumps(items[-25:], indent=1, ensure_ascii=False), encoding="utf-8")

def record_sent_msg(chat_id: str, msg_id: int, preview: str):
    if not msg_id:
        return
    items = load_sent_msgs()
    clean_prev = " ".join(re.sub(r"<[^>]+>", "", str(preview)).split())[:65]
    items.append({
        "cid": str(chat_id),
        "mid": int(msg_id),
        "preview": clean_prev or "Message",
        "ts": datetime.now(IST).strftime("%d %b %H:%M"),
    })
    save_sent_msgs(items)

def delete_tg_msg(chat_id: str, msg_id: int) -> tuple:
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/deleteMessage",
            data={"chat_id": chat_id, "message_id": msg_id},
            timeout=10,
        )
        if r.ok and r.json().get("ok"):
            items = [x for x in load_sent_msgs() if not (str(x.get("cid")) == str(chat_id) and int(x.get("mid", 0)) == int(msg_id))]
            save_sent_msgs(items)
            return True, ""
        return False, r.json().get("description", r.text[:120])
    except Exception as e:
        return False, str(e)[:120]

def load_pending_admin() -> dict:
    if PENDING_ADMIN_FILE.exists():
        try:
            return json.loads(PENDING_ADMIN_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {}

def save_pending_admin(data: dict):
    PENDING_ADMIN_FILE.write_text(json.dumps(data, indent=1, ensure_ascii=False), encoding="utf-8")

def send_plain_msg(chat_id: str, text: str) -> bool:
    """Sends a literal text message without HTML parsing so custom user text never breaks."""
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            data={"chat_id": chat_id, "text": text[:4000], "disable_web_page_preview": True},
            timeout=15,
        )
        if r.ok:
            try:
                mid = r.json().get("result", {}).get("message_id")
                record_sent_msg(chat_id, mid, text)
            except Exception:
                pass
        return r.ok
    except Exception:
        return False

def extract_clean_snapshot(html: str) -> list:
    """Extracts meaningful visible text lines + PDF links (ignores scripts/tokens/whitespace)."""
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup(["script", "style", "noscript", "meta", "input", "svg"]):
        tag.decompose()
    lines = []
    for raw in soup.get_text("\n").splitlines():
        cleaned = " ".join(raw.split())
        if cleaned:
            lines.append(cleaned)
    for a in soup.find_all("a", href=True):
        href = a["href"].strip().replace("\\", "/")
        if ".pdf" in href.lower():
            label = " ".join(a.get_text().split()) or "PDF"
            lines.append(f"[PDF] {label} -> {href}")
    return list(dict.fromkeys(lines))

def compute_before_after(old_lines: list, new_lines: list) -> tuple:
    removed, added = [], []
    sm = difflib.SequenceMatcher(None, old_lines, new_lines)
    for tag, i1, i2, j1, j2 in sm.get_opcodes():
        if tag in ("replace", "delete"):
            removed.extend(old_lines[i1:i2])
        if tag in ("replace", "insert"):
            added.extend(new_lines[j1:j2])
    return removed, added

def format_diff_block(before_lines: list, after_lines: list, max_items: int = 7) -> str:
    b_items = [f"• {html_lib.escape(ln[:170])}" for ln in before_lines[:max_items]]
    a_items = [f"• {html_lib.escape(ln[:170])}" for ln in after_lines[:max_items]]
    if len(before_lines) > max_items:
        b_items.append(f"<i>... (+{len(before_lines) - max_items} more lines)</i>")
    if len(after_lines) > max_items:
        a_items.append(f"<i>... (+{len(after_lines) - max_items} more lines)</i>")
    b_str = "\n".join(b_items) if b_items else "<i>(Naya content add hua — purana kuch delete nahi hua)</i>"
    a_str = "\n".join(a_items) if a_items else "<i>(Purana content hataya gaya)</i>"
    return f"❌ <b>Before:</b>\n{b_str}\n\n✅ <b>After:</b>\n{a_str}"

def load_update_id() -> int:
    if UPDATE_ID_FILE.exists():
        try:
            return int(UPDATE_ID_FILE.read_text().strip())
        except Exception:
            pass
    return 0

def save_update_id(uid: int):
    UPDATE_ID_FILE.write_text(str(uid), encoding="utf-8")

def load_registered_chats() -> set:
    chats = set(CHAT_IDS)
    if CHATS_FILE.exists():
        for line in CHATS_FILE.read_text(encoding="utf-8").splitlines():
            if line.strip():
                chats.add(line.strip())
    return chats

def save_registered_chat(chat_id: str, all_chats: set):
    if chat_id not in all_chats:
        all_chats.add(chat_id)
        with open(CHATS_FILE, "a", encoding="utf-8") as f:
            f.write(chat_id + "\n")

def load_muted_chats() -> set:
    if MUTED_FILE.exists():
        return set(line.strip() for line in MUTED_FILE.read_text(encoding="utf-8").splitlines() if line.strip())
    return set()

def save_muted_chat(chat_id: str):
    cid = str(chat_id).strip()
    if not cid or cid == ADMIN_ID:
        return
    muted = load_muted_chats()
    if cid not in muted:
        muted.add(cid)
        MUTED_FILE.write_text("\n".join(sorted(muted)) + "\n", encoding="utf-8")

def remove_muted_chat(chat_id: str):
    cid = str(chat_id).strip()
    muted = load_muted_chats()
    if cid in muted:
        muted.discard(cid)
        MUTED_FILE.write_text("\n".join(sorted(muted)) + ("\n" if muted else ""), encoding="utf-8")

def clear_muted_chats():
    MUTED_FILE.write_text("", encoding="utf-8")

def load_stats() -> dict:
    default = {
        "total_checks": 0,
        "total_runs": 0,
        "pdfs_found": 0,
        "last_check": "Never",
        "last_method": "Not run yet",
        "last_page_statuses": {},
        "heartbeat": False,
    }
    if STATS_FILE.exists():
        try:
            data = json.loads(STATS_FILE.read_text(encoding="utf-8"))
            default.update(data)
            return default
        except Exception:
            pass
    return default

def save_stats(stats: dict):
    STATS_FILE.write_text(json.dumps(stats, indent=2), encoding="utf-8")

def load_demo_pdfs() -> list:
    if DEMO_FILE.exists():
        try:
            return json.loads(DEMO_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return []

def save_demo_pdfs(items: list):
    DEMO_FILE.write_text(json.dumps(items, indent=2), encoding="utf-8")

# ─── FETCH ENGINE (Direct + Auto Indian Proxy Bypass) ─────────────────────
def _proxies_dict(proxy_str: str = ""):
    p = (proxy_str or PROXY_URL).strip()
    if p:
        return {"http": p, "https": p}
    return None

def _save_working_proxy(proxy_str: str):
    global CACHED_IN_PROXY
    CACHED_IN_PROXY = proxy_str
    try:
        WORKING_PROXY_FILE.write_text(proxy_str, encoding="utf-8")
    except Exception:
        pass

def _load_saved_proxy() -> str:
    global CACHED_IN_PROXY
    if CACHED_IN_PROXY:
        return CACHED_IN_PROXY
    if WORKING_PROXY_FILE.exists():
        p = WORKING_PROXY_FILE.read_text(encoding="utf-8").strip()
        if p:
            CACHED_IN_PROXY = p
            return p
    return ""

def load_indian_proxies() -> list:
    """Fetches fresh free HTTPS/SOCKS5 proxies (prioritizing India, then global HTTPS/SOCKS5)."""
    global CACHED_PROXY_POOL
    if CACHED_PROXY_POOL:
        return CACHED_PROXY_POOL

    found = []
    seen_p = set()

    def _add(p: str):
        p = p.strip()
        if not p or ":" not in p:
            return
        if "://" not in p:
            p = f"http://{p}"
        if p.startswith("socks5://"):
            p = "socks5h://" + p[len("socks5://"):]
        # Note: many proxy lists write https://ip:port for HTTP CONNECT proxies
        variants = [p]
        if p.startswith("https://"):
            variants.insert(0, "http://" + p[len("https://"):])
        for v in variants:
            if v not in seen_p:
                seen_p.add(v)
                found.append(v)

    # 1. Proxifly India feed (all protocols)
    for url in [
        "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/countries/IN/data.txt",
        "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/countries/SG/data.txt",
        "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/countries/AE/data.txt",
    ]:
        try:
            r = requests.get(url, timeout=6)
            if r.status_code == 200 and len(r.text) > 10:
                for line in r.text.splitlines():
                    _add(line)
        except Exception:
            pass

    # 2. ProxyScrape v4 (India HTTP & SOCKS5)
    for proto in ("socks5", "http"):
        try:
            u = f"https://api.proxyscrape.com/v4/free-proxy-list/get?request=displayproxies&protocol={proto}&country=in&timeout=5000"
            r = requests.get(u, timeout=6)
            if r.status_code == 200 and len(r.text) > 10:
                for line in r.text.splitlines():
                    line = line.strip()
                    if line and ":" in line:
                        _add(f"{proto}://{line}")
        except Exception:
            pass

    # 3. Proxifly pre-verified HTTPS & SOCKS5 global feeds (often support CONNECT tunneling cleanly)
    for url in [
        "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/https/data.txt",
        "https://cdn.jsdelivr.net/gh/proxifly/free-proxy-list@main/proxies/protocols/socks5/data.txt",
    ]:
        try:
            r = requests.get(url, timeout=6)
            if r.status_code == 200 and len(r.text) > 10:
                lines = [ln.strip() for ln in r.text.splitlines() if ln.strip()]
                for line in lines[:35]:
                    _add(line)
        except Exception:
            pass

    # Prioritize India / SG / AE & socks5h / http CONNECT proxies
    found.sort(key=lambda x: 0 if x.startswith("socks5h://") else (1 if x.startswith("http://") else 2))
    CACHED_PROXY_POOL = found[:80]
    log.info("  🌐 Loaded %d proxy candidates (sample: %s)", len(CACHED_PROXY_POOL), CACHED_PROXY_POOL[:3])
    return CACHED_PROXY_POOL

def _fetch_via_proxy(proxy_str: str, url: str, timeout: int = 7):
    proxies = _proxies_dict(proxy_str)
    try:
        if HAS_CURL_CFFI:
            resp = cf_requests.get(
                url,
                impersonate="chrome",
                proxies=proxies,
                timeout=timeout,
                verify=False,
                headers={"Accept-Language": "en-US,en;q=0.9,hi;q=0.8"},
            )
        else:
            resp = requests.get(
                url,
                headers=CHROME_HEADERS,
                proxies=proxies,
                timeout=timeout,
                verify=False,
                allow_redirects=True,
            )
        body_low = resp.text.lower()
        if resp.status_code == 200 and len(resp.text) > 400 and "<html" in body_low and "403 forbidden" not in body_low[:400]:
            return proxy_str, resp.text, 200
        return None, None, f"HTTP_{resp.status_code}"
    except Exception as e:
        return None, None, f"ERR:{str(e)[:40]}"

def _fetch_via_jina(url: str) -> tuple:
    """Try Jina Reader API with X-Respond-With: html (renders page in headless browser)."""
    try:
        jina_url = f"https://r.jina.ai/{url}"
        resp = requests.get(
            jina_url,
            headers={
                "X-Respond-With": "html",
                "User-Agent": CHROME_HEADERS["User-Agent"],
                "Accept": "text/html,*/*;q=0.8",
            },
            timeout=18,
        )
        body_low = resp.text.lower()
        if (
            resp.status_code == 200
            and len(resp.text) > 500
            and "<html" in body_low
            and "403 forbidden" not in body_low[:500]
            and ("agniveer" in body_low or "edcil" in body_low or "psl" in body_low)
        ):
            log.info("  ✅ [Jina Reader] HTTP 200 HTML fetched for %s (%d bytes)", url.split("/")[-1] or "home", len(resp.text))
            return 200, resp.text
        log.info("  [Jina Reader] HTTP %d (%d bytes) for %s", resp.status_code, len(resp.text), url.split("/")[-1] or "home")
    except Exception as e:
        log.warning("  [Jina Reader] Error: %s", str(e)[:90])
    return None, None

def fetch_page(url: str) -> tuple:
    """
    Tries multiple methods to fetch HTML:
    0. Custom PROXY_URL secret (if configured)
    1. Direct curl_cffi Chrome TLS (fast check; works if IP isn't geo-blocked)
    2. Cached working Indian proxy (instant)
    3. Parallel batch scan across live Indian proxies (Proxifly / ProxyScrape / Geonode)
    Returns (status_code_or_none, html_or_none, method_name).
    """
    global LAST_WORKING_METHOD, CACHED_IN_PROXY, CACHED_PROXY_POOL
    last_http_status = None
    proxies = _proxies_dict()

    # Method 0: Explicit custom proxy from PROXY_URL secret
    if proxies:
        try:
            resp = (
                cf_requests.get(url, impersonate="chrome", proxies=proxies, timeout=15, verify=False)
                if HAS_CURL_CFFI else
                requests.get(url, headers=CHROME_HEADERS, proxies=proxies, timeout=15, verify=False)
            )
            last_http_status = resp.status_code
            if resp.status_code == 200 and len(resp.text) > 100:
                LAST_WORKING_METHOD = "proxy_env"
                log.info("  ✅ [PROXY_URL] HTTP 200 for %s", url)
                return 200, resp.text, "Custom Proxy"
            log.info("  [PROXY_URL] HTTP %d for %s", resp.status_code, url)
        except Exception as e:
            log.warning("  [PROXY_URL] Error: %s", str(e)[:90])

    # Method 1: Fast direct check (skip repeat direct tries once known 403)
    if LAST_WORKING_METHOD in (None, "curl_cffi"):
        try:
            resp = (
                cf_requests.get(url, impersonate="chrome", timeout=10, headers={"Accept-Language": "en-US,en;q=0.9,hi;q=0.8"})
                if HAS_CURL_CFFI else
                requests.get(url, headers=CHROME_HEADERS, timeout=10, verify=False, allow_redirects=True)
            )
            last_http_status = resp.status_code
            if resp.status_code == 200 and len(resp.text) > 200:
                LAST_WORKING_METHOD = "curl_cffi"
                log.info("  ✅ [Direct] HTTP 200 for %s", url)
                return 200, resp.text, "Direct"
            log.info("  [Direct] HTTP %d for %s -> switching to Indian Proxy pool", resp.status_code, url.split("/")[-1] or "home")
        except Exception as e:
            log.warning("  [Direct] Error: %s", str(e)[:80])

    # Method 2: Try previously cached proxy first (with gentle delay & retry for 48KB Home page)
    saved_p = _load_saved_proxy()
    if saved_p:
        for idx_t, t in enumerate((10, 14)):
            if idx_t > 0:
                time.sleep(0.7)
            ok_p, ok_html, _ = _fetch_via_proxy(saved_p, url, timeout=t)
            if ok_html:
                LAST_WORKING_METHOD = "in_proxy"
                log.info("  ✅ [Proxy Cached] HTTP 200 via %s", ok_p.split("@")[-1])
                return 200, ok_html, "Indian Proxy"
        CACHED_IN_PROXY = None

    # Method 3: Parallel scan across HTTPS/SOCKS5/IN proxies
    candidates = load_indian_proxies()
    if not candidates:
        CACHED_PROXY_POOL = []
        candidates = load_indian_proxies()

    # Keep known reliable Indian proxies prioritized at top of batch
    for priority_p in ("socks5h://103.163.244.106:1080", "socks5h://103.176.187.228:9090"):
        if priority_p not in candidates:
            candidates = [priority_p] + candidates

    batch_size = 20
    seen_codes = {}
    for i in range(0, len(candidates), batch_size):
        batch = candidates[i:i + batch_size]
        pool = ThreadPoolExecutor(max_workers=len(batch))
        try:
            futures = [pool.submit(_fetch_via_proxy, p, url, 10) for p in batch]
            for fut in as_completed(futures):
                ok_p, ok_html, p_code = fut.result()
                if p_code:
                    seen_codes[p_code] = seen_codes.get(p_code, 0) + 1
                if ok_html:
                    _save_working_proxy(ok_p)
                    LAST_WORKING_METHOD = "in_proxy"
                    log.info("  ✅ [Proxy Found] HTTP 200 via %s", ok_p)
                    return 200, ok_html, "Proxy Tunnel"
        finally:
            pool.shutdown(wait=False, cancel_futures=True)

    if seen_codes:
        log.info("  📊 Proxy response summary: %s", seen_codes)

    # Method 4: Jina Reader HTML fallback if proxy pool failed
    j_status, j_html = _fetch_via_jina(url)
    if j_status == 200 and j_html:
        return 200, j_html, "Jina Relay"

    # Reset proxy pool for next run if none worked this batch
    CACHED_PROXY_POOL = []
    if seen_codes and not last_http_status:
        return 504, None, "Proxy Timeout"
    return last_http_status or 403, None, "Blocked/Failed"

def probe_pdf_exists(url: str) -> bool:
    """Fast HEAD/Range probe using Direct or Custom Proxy only."""
    proxies = _proxies_dict()
    try:
        if LAST_WORKING_METHOD == "proxy_env" and proxies:
            r = requests.head(url, headers=CHROME_HEADERS, proxies=proxies, timeout=6, verify=False, allow_redirects=True)
            return r.status_code == 200
        if LAST_WORKING_METHOD == "curl_cffi" and HAS_CURL_CFFI:
            r = cf_requests.get(url, impersonate="chrome", timeout=6, headers={"Range": "bytes=0-15"})
            return r.status_code in (200, 206) and r.content.startswith(b"%PDF")
    except Exception:
        pass
    return False

def _download_pdf_proxy(proxy_str: str, url: str) -> bytes | None:
    proxies = _proxies_dict(proxy_str)
    try:
        resp = (
            cf_requests.get(url, impersonate="chrome", proxies=proxies, timeout=25, verify=False)
            if HAS_CURL_CFFI else
            requests.get(url, headers=CHROME_HEADERS, proxies=proxies, timeout=25, verify=False)
        )
        if resp.status_code == 200 and resp.content.startswith(b"%PDF"):
            return resp.content
    except Exception:
        pass
    return None

def fetch_pdf(url: str) -> bytes | None:
    """Download full PDF bytes using Custom Proxy, Direct, or Working Indian Proxies."""
    if PROXY_URL:
        data = _download_pdf_proxy(PROXY_URL, url)
        if data:
            return data

    # Direct attempt
    try:
        resp = (
            cf_requests.get(url, impersonate="chrome", timeout=15)
            if HAS_CURL_CFFI else
            requests.get(url, headers=CHROME_HEADERS, timeout=15, verify=False)
        )
        if resp.status_code == 200 and resp.content.startswith(b"%PDF"):
            return resp.content
    except Exception:
        pass

    # Cached Indian proxy
    saved_p = _load_saved_proxy()
    if saved_p:
        data = _download_pdf_proxy(saved_p, url)
        if data:
            return data

    # Fallback through top Indian proxy candidates
    for p in load_indian_proxies()[:15]:
        data = _download_pdf_proxy(p, url)
        if data:
            _save_working_proxy(p)
            return data

    return None

# ─── TELEGRAM API ─────────────────────────────────────────────────────────
def remove_registered_chat(chat_id: str, chats: set = None):
    if chats is not None:
        chats.discard(chat_id)
    if CHATS_FILE.exists():
        lines = [ln.strip() for ln in CHATS_FILE.read_text(encoding="utf-8").splitlines()
                 if ln.strip() and ln.strip() != chat_id]
        CHATS_FILE.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")

TERMINATION_NOTICE = (
    "⚠️ <b>Notice: Bot Service Terminated</b>\n\n"
    "The Owner has terminated this bot and recalled it back. "
    "No further automated updates will be sent here."
)

def perform_leave_chat(target_cid: str, chats: set) -> tuple:
    """Sends owner termination/recall notice before leaving and unregistering the chat."""
    cid = str(target_cid).strip()
    if not cid or cid == ADMIN_ID:
        return False, "Owner chat cannot be removed."
    meta = _fetch_chat_meta(cid)
    title = meta.get("title") or cid
    send_msg(cid, TERMINATION_NOTICE, track=False)
    time.sleep(0.3)
    is_group = meta.get("type") in ("group", "supergroup", "channel") or cid.startswith("-")
    if is_group:
        try:
            requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/leaveChat", data={"chat_id": cid}, timeout=6)
        except Exception:
            pass
    remove_registered_chat(cid, chats)
    remove_muted_chat(cid)
    log.info("👋 Recalled & left %s (%s) with termination notice.", title, cid)
    return True, title

def build_leave_picker(chats: set) -> tuple:
    lines = [
        "👋 <b>Recall / Terminate Bot from Group or Chat</b>\n",
        "Kisi bhi group/chat par tap karein — bot wahan notice chhod kar (<i>'Owner has terminated this bot...'</i>) exit ho jayega:\n",
    ]
    kb = []
    count = 0
    for cid in sorted(list(chats)):
        if cid == ADMIN_ID:
            continue
        count += 1
        meta = _fetch_chat_meta(cid)
        is_grp = meta["type"] in ("group", "supergroup", "channel") or cid.startswith("-")
        icon = "👥" if is_grp else "💬"
        lines.append(f"• {icon} <b>{html_lib.escape(meta['title'])}</b> (<code>{cid}</code>)")
        kb.append([{"text": f"👋 Exit: {icon} {meta['title'][:20]}", "callback_data": f"adm_leave:{cid}"}])
    if not count:
        lines.append("<i>Abhi koi extra group ya chat connected nahi hai.</i>")
    kb.append([{"text": "🔙 Admin Panel", "callback_data": "adm_refresh"}])
    return "\n".join(lines), {"inline_keyboard": kb}

def send_msg(chat_id: str, text: str, reply_markup: dict = None, track: bool = True) -> str:
    """Returns 'ok', 'kicked', or 'error'."""
    if len(text) > MAX_TG_MSG_LEN:
        text = text[:MAX_TG_MSG_LEN]
    try:
        payload = {
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        if reply_markup:
            payload["reply_markup"] = json.dumps(reply_markup)
        r = requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            data=payload,
            timeout=15,
        )
        if not r.ok:
            log.warning("Telegram API error for %s (%d): %s", chat_id, r.status_code, r.text[:200])
            if r.status_code in (400, 403) and any(k in r.text.lower() for k in ("kicked", "blocked", "chat not found")):
                return "kicked"
            if reply_markup:
                payload.pop("reply_markup", None)
                r = requests.post(
                    f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
                    data=payload,
                    timeout=15,
                )
        if r.ok and track and not reply_markup:
            try:
                mid = r.json().get("result", {}).get("message_id")
                record_sent_msg(chat_id, mid, text)
            except Exception:
                pass
        return "ok" if r.ok else "error"
    except Exception as e:
        log.error("Send msg failed for %s: %s", chat_id, e)
        return "error"

def broadcast(text: str, chats: set):
    muted = load_muted_chats()
    targets = set(c for c in chats if c not in muted or c == ADMIN_ID)
    targets.add(ADMIN_ID)
    for cid in list(targets):
        res = send_msg(cid, text)
        if res == "kicked":
            remove_registered_chat(cid, chats)
            log.info("  🧹 Removed dead/kicked chat: %s", cid)

def send_pdf(chat_id: str, pdf_bytes: bytes, filename: str, caption: str) -> bool:
    if len(pdf_bytes) > MAX_TG_FILE_BYTES:
        send_msg(chat_id, f"⚠️ <code>{html_lib.escape(filename)}</code> 50 MB se badi hai — direct link se download karein.")
        return False
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendDocument",
            data={"chat_id": chat_id, "caption": caption[:1000], "parse_mode": "HTML"},
            files={"document": (filename, pdf_bytes, "application/pdf")},
            timeout=60,
        )
        if resp.ok:
            try:
                mid = resp.json().get("result", {}).get("message_id")
                record_sent_msg(chat_id, mid, f"📄 {filename}")
            except Exception:
                pass
        return resp.ok
    except Exception as e:
        log.error("Send PDF failed for %s: %s", chat_id, e)
        return False

def broadcast_pdf(pdf_bytes: bytes, filename: str, caption: str, chats: set):
    muted = load_muted_chats()
    targets = set(c for c in chats if c not in muted or c == ADMIN_ID)
    targets.add(ADMIN_ID)
    for cid in list(targets):
        send_pdf(cid, pdf_bytes, filename, caption)
        time.sleep(0.3)

def edit_msg(chat_id: str, message_id: int, text: str, reply_markup: dict = None):
    """Edits an existing Telegram message in-place (used for Back / Next pagination)."""
    if len(text) > MAX_TG_MSG_LEN:
        text = text[:MAX_TG_MSG_LEN]
    try:
        payload = {
            "chat_id": chat_id,
            "message_id": message_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        if reply_markup:
            payload["reply_markup"] = json.dumps(reply_markup)
        r = requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/editMessageText",
            data=payload,
            timeout=15,
        )
        if not r.ok and "message is not modified" not in r.text.lower():
            log.warning("Telegram editMessage error (%d): %s", r.status_code, r.text[:200])
    except Exception as e:
        log.error("Edit msg failed for %s: %s", chat_id, e)

def answer_callback(cb_id: str, text: str = ""):
    try:
        requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/answerCallbackQuery",
            data={"callback_query_id": cb_id, "text": text[:190]},
            timeout=10,
        )
    except Exception:
        pass

# ─── PDF FILTER (Only PSL for auto-alerts) ────────────────────────────────
def is_psl_pdf(name: str) -> bool:
    clean = name.lower()
    blacklist = [
        "guideline", "brochure", "application_form", "syllabus", "model",
        "normalisation", "exam", "instructions", "omr", "tutorial", "mock",
        "diploma", "checklist", "nc_", "non-combatant",
        "2023", "2024", "2025", "01_2025", "02_2025", "01_2026",
        "not in psl", "not_in_psl", "not%20in%20psl",
    ]
    if any(b in clean for b in blacklist):
        return False
    whitelist = [
        "psl", "provisional", "enrolment", "enrol", "ss_men", "ss_women",
        "os_men", "os_women", "science_subjects", "other_than_science", "additional_psl", "additional",
    ]
    return any(w in clean for w in whitelist)

# ─── EXTRACT ALL PDF LINKS (FRONT-END + CODE/COMMENTS) ────────────────────
def extract_all_pdfs_detailed(html: str, page_url: str, page_label: str) -> list:
    """
    Separates visible Front-End PDFs from Hidden/Commented HTML Code PDFs.
    Returns list of dicts: {url, filename, page, location}
    """
    found = {}  # full_url -> dict

    def _add(raw_link: str, location: str):
        raw_link = raw_link.strip().replace("\\", "/")
        if not raw_link or raw_link.startswith(("javascript:", "mailto:", "#")):
            return
        full = urljoin(page_url, raw_link).replace(" ", "%20")
        if not full.startswith(("http://", "https://")):
            return
        if full not in found:
            fname = full.split("/")[-1].split("?")[0] or "document.pdf"
            found[full] = {
                "url": full,
                "filename": fname,
                "page": page_label,
                "location": location,
            }

    # 1. Visible Front-End HTML (strip comments first)
    visible_html = re.sub(r'<!--.*?-->', '', html, flags=re.DOTALL)
    for m in re.findall(r'(?:href|src|data-href|data-url)\s*=\s*["\']([^"\']*\.pdf(?:\?[^"\']*)?)["\']', visible_html, re.IGNORECASE):
        _add(m, "Front-End")
    for m in re.findall(r'["\']([^"\'\s<>]+\.pdf(?:\?[^"\'\s<>]*)?)["\']', visible_html, re.IGNORECASE):
        _add(m, "Front-End/JS")
    for m in re.findall(r'(https?://[^\s"\'<>]+\.pdf(?:\?[^\s"\'<>]*)?)', visible_html, re.IGNORECASE):
        _add(m, "Front-End")

    # 2. Hidden / Commented HTML Code <!-- ... -->
    for comment in re.findall(r'<!--(.*?)-->', html, re.DOTALL):
        for m in re.findall(r'(?:href|src|data-href|data-url)\s*=\s*["\']([^"\']*\.pdf(?:\?[^"\']*)?)["\']', comment, re.IGNORECASE):
            _add(m, "Code Comment")
        for m in re.findall(r'["\']([^"\'\s<>]+\.pdf(?:\?[^"\'\s<>]*)?)["\']', comment, re.IGNORECASE):
            _add(m, "Code Comment")
        for m in re.findall(r'(https?://[^\s"\'<>]+\.pdf(?:\?[^\s"\'<>]*)?)', comment, re.IGNORECASE):
            _add(m, "Code Comment")

    return list(found.values())

# ─── PREDICTED PSL PDF URLS ──────────────────────────────────────────────
def generate_predicted_urls() -> list:
    today = datetime.now(IST)
    dates = [
        today.strftime("%d%m%Y"),
        today.strftime("%d%b%Y"),
        "04122026", "04Dec2026", "Dec2026"
    ]
    dates = list(dict.fromkeys(dates))

    subfolders = [
        "IN%20ENROLMENT/STAR",
        "ENROLMENT_LIST",
        "STAR",
        "IN%20PSL/STAR",
        "CALL_LETTER"
    ]

    short_names = [
        "SS_MEN.pdf", "OS_MEN.pdf", "SS_WOMEN.pdf", "OS_WOMEN.pdf"
    ]

    full_names = [
        "ENROLMENT LIST (SCIENCE SUBJECTS) (MEN).pdf",
        "ENROLMENT LIST (OTHER THAN SCIENCE SUBJECTS) (MEN).pdf",
        "ENROLMENT LIST (SCIENCE SUBJECTS) (WOMEN).pdf",
        "ENROLMENT LIST (OTHER THAN SCIENCE SUBJECTS) (WOMEN).pdf",
        "AGNIVEERVAYU (SCIENCE SUBJECTS) (MEN).pdf",
        "AGNIVEERVAYU (OTHER THAN SCIENCE SUBJECTS) (MEN).pdf",
    ]

    urls = []
    for d in dates:
        for folder in subfolders:
            encoded_folder = quote(folder, safe="/%")
            for name in short_names:
                urls.append(f"{BASE_EDCIL}img/psl/{d}/{encoded_folder}/{name}")
            for name in full_names:
                urls.append(f"{BASE_EDCIL}img/psl/{d}/{encoded_folder}/{quote(name)}")

    return list(dict.fromkeys(urls))

# ─── CHECK CYCLE ──────────────────────────────────────────────────────────
def run_check(chats: set, stats: dict, send_heartbeat: bool = False) -> str:
    now_str = datetime.now(IST).strftime("%H:%M:%S")
    seen = load_seen()
    hashes = load_hashes()
    snapshots = load_snapshots()
    page_statuses = {}
    new_pdfs = []
    changed_pages = []
    used_method = "Unknown"
    any_direct_ok = False

    log.info("═══ Check Cycle at %s (IST) ═══", now_str)

    # 1. Check official EDCIL pages
    for page_name, page_url in MONITOR_URLS:
        status, html, method = fetch_page(page_url)
        used_method = method

        if not html:
            page_statuses[page_name] = (
                "Proxy Timeout (Retrying)" if status == 504 else
                (f"HTTP {status} (Blocked)" if status else "Timeout/Error")
            )
            continue

        page_statuses[page_name] = f"HTTP {status} ✅ ({method})"
        if method in ("Direct", "Custom Proxy"):
            any_direct_ok = True

        # Check for meaningful visible text/link changes (Before vs After diff)
        cur_lines = extract_clean_snapshot(html)
        new_hash = hashlib.md5("\n".join(cur_lines).encode("utf-8", errors="ignore")).hexdigest()
        old_hash = hashes.get(page_name, "")
        old_lines = snapshots.get(page_name, [])

        if old_hash and new_hash != old_hash:
            if old_lines:
                before_lines, after_lines = compute_before_after(old_lines, cur_lines)
            else:
                before_lines, after_lines = [], []

            if before_lines or after_lines:
                log.info("  🔔 [%s] Visible content CHANGED! (-%d / +%d lines)", page_name, len(before_lines), len(after_lines))
                changed_pages.append(page_name)
                diff_key = hashlib.md5(f"{page_name}|{before_lines[:3]}|{after_lines[:3]}".encode("utf-8", errors="ignore")).hexdigest()
                if diff_key not in seen:
                    seen.add(diff_key)
                    save_seen(diff_key)
                    diff_text = format_diff_block(before_lines, after_lines)
                    added_blob = "\n".join(after_lines)
                    kw_hits = []
                    for kw in KEYWORDS:
                        kw_hits.extend(re.findall(kw, added_blob, re.IGNORECASE))
                    header = (
                        f"🚨 <b>ALERT: Enrolment / List Update Detected!</b>"
                        if kw_hits else
                        f"📝 <b>{page_name} — UPDATE DETECTED!</b>"
                    )
                    alert = (
                        f"{header}\n\n"
                        f"📍 Page: <b>{page_name}</b>\n\n"
                        f"{diff_text}\n\n"
                        f"🔗 {page_url}"
                    )
                    broadcast(alert, chats)
            else:
                log.info("  ℹ️ [%s] Only baseline upgraded to clean snapshot (no visible alert).", page_name)

        hashes[page_name] = new_hash
        snapshots[page_name] = cur_lines

        # Extract all PDF links & auto-send PSL PDFs
        for item in extract_all_pdfs_detailed(html, page_url, page_name):
            pdf_url = item["url"]
            if pdf_url not in seen and is_psl_pdf(pdf_url):
                log.info("  🎯 NEW PSL PDF in HTML (%s): %s", item["location"], pdf_url)
                pdf_data = fetch_pdf(pdf_url)
                if pdf_data and len(pdf_data) > 5000:
                    fname = re.sub(r'[^\w.\-]', '_', item["filename"])
                    seen.add(pdf_url)
                    save_seen(pdf_url)
                    new_pdfs.append(fname)
                    stats["pdfs_found"] += 1

                    caption = (
                        f"🎖️ <b>IAF AGNIVEERVAYU 01/2027 — ENROLMENT LIST OUT!</b>\n\n"
                        f"📄 <b>{html_lib.escape(fname)}</b>\n"
                        f"📦 Size: {len(pdf_data)/1024:.1f} KB\n"
                        f"📍 Source: {item['page']} ({item['location']})\n"
                        f"🔗 <code>{html_lib.escape(pdf_url)}</code>"
                    )
                    broadcast_pdf(pdf_data, fname, caption, chats)

    save_hashes(hashes)
    save_snapshots(snapshots)

    # 2. Fast probe predicted URLs ONLY if direct/custom proxy access succeeded
    predicted = generate_predicted_urls()
    probed_count = 0
    if any_direct_ok:
        for purl in predicted:
            if purl in seen:
                continue
            probed_count += 1
            if probe_pdf_exists(purl):
                pdf_data = fetch_pdf(purl)
                if pdf_data and len(pdf_data) > 5000:
                    fname = re.sub(r'[^\w.\-]', '_', purl.split("/")[-1])
                    if is_psl_pdf(fname):
                        seen.add(purl)
                        save_seen(purl)
                        new_pdfs.append(fname)
                        stats["pdfs_found"] += 1
                        caption = (
                            f"🎖️ <b>IAF AGNIVEERVAYU 01/2027 — ENROLMENT LIST OUT!</b>\n\n"
                            f"📄 <b>{html_lib.escape(fname)}</b>\n"
                            f"📦 Size: {len(pdf_data)/1024:.1f} KB\n"
                            f"🔗 <code>{html_lib.escape(purl)}</code>"
                        )
                        broadcast_pdf(pdf_data, fname, caption, chats)

    # Update stats
    stats["total_checks"] += 1
    stats["last_check"] = datetime.now(IST).strftime("%d %b %Y, %H:%M:%S IST")
    stats["last_method"] = used_method
    stats["last_page_statuses"] = page_statuses

    status_lines = "\n".join(f"  • {k}: <code>{v}</code>" for k, v in page_statuses.items())
    change_str = (
        f"🚨 <b>BADLAV DETECT HUA!</b> ({', '.join(changed_pages)})"
        if changed_pages else
        "❌ Koi badlav nahi (No change)"
    )
    summary = (
        f"✅ <b>Check #{stats['total_checks']} at {now_str} IST</b>\n\n"
        f"{status_lines}\n"
        f"• Web Change: {change_str}\n"
        f"• Direct URL Probes: <b>{probed_count}</b>\n"
        f"• New Enrolment PDFs: <b>{len(new_pdfs)}</b>\n\n"
    )
    if new_pdfs:
        summary += f"🎯 <b>FOUND:</b> {', '.join(new_pdfs)}\n"
    elif not any(s.startswith("HTTP 200") for s in page_statuses.values()):
        summary += (
            f"⚠️ <i>GitHub US IP ko EDCIL ne block (403) kiya aur fallback web proxy fail hui.\n"
            f"Bypass karne ke liye GitHub Secret me <code>PROXY_URL</code> (Indian proxy) add karein.</i>"
        )
    else:
        summary += f"<i>Enrolment List 01/2027 abhi release nahi hui. Tracking active hai!</i>"

    if send_heartbeat and stats.get("heartbeat", True):
        hb_msg = (
            f"🕒 <b>5-Min Tracker Update ({now_str} IST)</b>\n"
            f"{status_lines}\n"
            f"• Web Change: {change_str}\n"
            f"• Next 4 min har {CHECK_INTERVAL_SEC}s par auto-check ON\n"
            f"<i>(Band karne ke liye: <code>/heartbeat off</code>)</i>"
        )
        broadcast(hb_msg, chats)
        log.info("  📤 Sent 5-min tracker update to %d chat(s)", len(chats))

    return summary

# ─── DEMO: SCAN ALL PDFs (FRONT-END + CODE) & PROVIDE DOWNLOAD OPTIONS ────
def run_demo(chat_id: str):
    """
    Scans both PSL Page + Home Page (visible front-end AND hidden/commented HTML),
    lists EVERY PDF found, gives 1-tap direct download buttons AND /dl options.
    """
    log.info("🧪 [DEMO] Full PDF scan for chat %s", chat_id)

    all_items = []
    seen_urls = set()
    page_errors = []

    for page_label, page_url in MONITOR_URLS:
        status, html, method = fetch_page(page_url)
        if not html:
            page_errors.append(f"⚠️ {page_label}: HTTP {status or 'Blocked/Error'}")
            continue

        for item in extract_all_pdfs_detailed(html, page_url, page_label):
            if item["url"] not in seen_urls:
                seen_urls.add(item["url"])
                all_items.append(item)

    if not all_items:
        err_text = "\n".join(page_errors) + "\n\n" if page_errors else ""
        send_msg(
            chat_id,
            f"🧪 <b>DEMO Scan Complete</b>\n\n"
            f"{err_text}"
            f"❌ Website ke front-end ya HTML code me koi bhi PDF link nahi mili.\n"
            f"<i>Agar 403 error dikh raha hai, toh GitHub Secret me Indian <code>PROXY_URL</code> lagane ki zaroorat hogi.</i>"
        )
        return

    # Save scanned PDFs so /dl <num> or callback buttons work anytime
    save_demo_pdfs(all_items)

    msg, reply_markup = build_demo_page_payload(all_items, 0)
    send_msg(chat_id, msg, reply_markup=reply_markup)

def build_demo_page_payload(all_items: list, page_idx: int) -> tuple:
    """Builds a single paginated Telegram message (8 PDFs/page) with Back & Next buttons."""
    per_page = 8
    total = len(all_items)
    total_pages = max(1, (total + per_page - 1) // per_page)
    page_idx = max(0, min(page_idx, total_pages - 1))

    start = page_idx * per_page
    chunk = all_items[start:start + per_page]

    lines = []
    inline_rows = []
    for offset, item in enumerate(chunk):
        idx = start + offset + 1
        safe_name = html_lib.escape(item["filename"])
        safe_url = html_lib.escape(item["url"], quote=True)
        tag = "🆕 PSL" if is_psl_pdf(item["filename"]) else item["location"]
        lines.append(
            f"{idx}. 📄 <b>{safe_name}</b>\n"
            f"    📍 {item['page']} • <i>[{tag}]</i>\n"
            f"    🔗 <a href=\"{safe_url}\">Direct 1-Tap Download</a>"
        )
        short_lbl = item["filename"][:22]
        inline_rows.append([
            {"text": f"🌐 #{idx} {short_lbl}", "url": item["url"]},
            {"text": f"🤖 File #{idx}", "callback_data": f"dl:{idx}"},
        ])

    if total_pages > 1:
        nav_row = []
        if page_idx > 0:
            nav_row.append({"text": "⬅️ Back", "callback_data": f"page:{page_idx - 1}"})
        nav_row.append({"text": f"📄 Page {page_idx + 1}/{total_pages}", "callback_data": "noop"})
        if page_idx < total_pages - 1:
            nav_row.append({"text": "Next ➡️", "callback_data": f"page:{page_idx + 1}"})
        inline_rows.append(nav_row)

    msg = (
        f"🧪 <b>DEMO: Website & Code Scan ({total} PDFs Found)</b>\n"
        f"📄 <b>Page {page_idx + 1} / {total_pages}</b> (Showing #{start + 1}–#{start + len(chunk)})\n\n"
        + "\n\n".join(lines)
        + "\n\n━━━━━━━━━━━━━━━\n"
        + "📥 <b>1-Second Download:</b> Button <b>🌐</b> dabakar browser me turant download karein, ya <b>🤖 File</b> dabakar Telegram me mangwayein (ya <code>/dl 1</code>)."
    )
    return msg, {"inline_keyboard": inline_rows}

def handle_dl_command(chat_id: str, arg: str):
    """Download and send requested PDF(s) from the latest /demo scan."""
    items = load_demo_pdfs()
    if not items:
        send_msg(chat_id, "ℹ️ Pehle <code>/demo</code> bhejiye taaki website ki saari PDFs scan ho sakein.")
        return

    targets = []
    arg = arg.strip().lower()
    if arg == "all":
        targets = items
    elif arg.isdigit():
        idx = int(arg) - 1
        if 0 <= idx < len(items):
            targets = [items[idx]]
        else:
            send_msg(chat_id, f"❌ Invalid number! <code>1</code> se <code>{len(items)}</code> ke beech number bhejein.")
            return
    else:
        send_msg(chat_id, "💡 Use karein: <code>/dl 1</code> (ek PDF ke liye) ya <code>/dl all</code> (saari PDFs ke liye).")
        return

    send_msg(chat_id, f"⬇️ <i>{len(targets)} PDF download karke Telegram me bhej raha hoon...</i>")
    sent = 0
    failed_links = []

    for item in targets:
        fname = re.sub(r'[^\w.\-]', '_', item["filename"])
        pdf_bytes = fetch_pdf(item["url"])
        if pdf_bytes and len(pdf_bytes) > 500:
            caption = (
                f"📄 <b>{html_lib.escape(fname)}</b>\n"
                f"📦 Size: {len(pdf_bytes)/1024:.1f} KB\n"
                f"📍 {item['page']} ({item['location']})"
            )
            if send_pdf(chat_id, pdf_bytes, fname, caption):
                sent += 1
                time.sleep(0.4)
            else:
                failed_links.append(item)
        else:
            failed_links.append(item)

    if failed_links:
        fb_lines = "\n".join(
            f"• <a href=\"{html_lib.escape(x['url'], quote=True)}\">{html_lib.escape(x['filename'])}</a>"
            for x in failed_links
        )
        send_msg(
            chat_id,
            f"⚠️ {len(failed_links)} PDF server block (403) ke karan bot se download nahi hui.\n"
            f"Apne phone browser se direct download karein:\n{fb_lines}"
        )
    elif sent:
        send_msg(chat_id, f"✅ Done! <b>{sent}</b> PDF Telegram me bhej di gayi.")

# ─── ADMIN CONTROL PANEL ──────────────────────────────────────────────────
def _fetch_chat_meta(cid: str) -> dict:
    """Fetches chat metadata (type, title/name, username, invite_link) from Telegram."""
    meta = {
        "cid": cid,
        "type": "group" if cid.startswith("-") else "private",
        "title": cid,
        "username": "",
        "invite_link": "",
    }
    try:
        r = requests.get(f"https://api.telegram.org/bot{BOT_TOKEN}/getChat", params={"chat_id": cid}, timeout=5)
        if r.status_code == 200 and r.json().get("ok"):
            c = r.json()["result"]
            ctype = c.get("type", meta["type"])
            meta["type"] = ctype
            if ctype == "private":
                full_name = " ".join(x for x in [c.get("first_name", ""), c.get("last_name", "")] if x).strip()
                meta["title"] = full_name or cid
                meta["username"] = c.get("username", "")
            else:
                meta["title"] = c.get("title") or cid
                meta["username"] = c.get("username", "")
                inv = c.get("invite_link") or (f"https://t.me/{c['username']}" if c.get("username") else "")
                if not inv:
                    try:
                        cr = requests.post(
                            f"https://api.telegram.org/bot{BOT_TOKEN}/createChatInviteLink",
                            data={"chat_id": cid, "name": "IAF Bot Panel"},
                            timeout=5,
                        )
                        if cr.status_code == 200 and cr.json().get("ok"):
                            inv = cr.json()["result"].get("invite_link", "")
                    except Exception:
                        pass
                meta["invite_link"] = inv
    except Exception:
        pass
    return meta

def build_admin_panel(chats: set) -> tuple:
    muted = load_muted_chats()
    groups = []
    privates = []

    for cid in sorted(list(chats)):
        meta = _fetch_chat_meta(cid)
        if meta["type"] in ("group", "supergroup", "channel") or cid.startswith("-"):
            groups.append(meta)
        else:
            privates.append(meta)

    lines = [
        "👑 <b>IAF Cloud Monitor — Admin Control Panel</b>\n",
        f"👥 <b>GROUPS SECTION ({len(groups)}):</b>",
    ]

    inline_keyboard = []

    if groups:
        for g in groups:
            cid = g["cid"]
            is_m = cid in muted
            st = "🔇 Muted" if is_m else "🔔 Active"
            inv_str = html_lib.escape(g["invite_link"]) if g["invite_link"] else "<i>Not available (Bot admin nahi hai)</i>"
            admin_info = get_bot_admin_info(cid)
            adm_badge = " | 🛡️ Bot Admin" if admin_info["is_admin"] else ""
            lines.append(
                f"• <b>{html_lib.escape(g['title'])}</b> ({st}{adm_badge})\n"
                f"  🆔 Group ID: <code>{cid}</code>\n"
                f"  🔗 Invite Link: {inv_str}"
            )
            row = [
                {
                    "text": f"🔊 Unmute: {g['title'][:13]}" if is_m else f"🔇 Mute: {g['title'][:13]}",
                    "callback_data": f"adm_unmute:{cid}" if is_m else f"adm_mute:{cid}",
                },
                {"text": "❌ Leave", "callback_data": f"adm_leave:{cid}"},
            ]
            if admin_info["is_admin"]:
                row.insert(1, {"text": "🛡️ Admin", "callback_data": f"ga_open:{cid}"})
            inline_keyboard.append(row)
    else:
        lines.append("• <i>Koi group connected nahi hai</i>")

    lines.append(f"\n💬 <b>CHATS SECTION ({len(privates)}):</b>")
    if privates:
        for p in privates:
            cid = p["cid"]
            uname = f" (@{html_lib.escape(p['username'])})" if p["username"] else ""
            if cid == ADMIN_ID:
                lines.append(
                    f"• <b>{html_lib.escape(p['title'])}</b>{uname} (👑 Owner — Always Active)\n"
                    f"  🆔 Chat ID: <code>{cid}</code>"
                )
            else:
                is_m = cid in muted
                st = "🔇 Muted" if is_m else "🔔 Active"
                lines.append(
                    f"• <b>{html_lib.escape(p['title'])}</b>{uname} ({st})\n"
                    f"  🆔 Chat ID: <code>{cid}</code>"
                )
                inline_keyboard.append([
                    {
                        "text": f"🔊 Unmute: {p['title'][:15]}" if is_m else f"🔇 Mute: {p['title'][:15]}",
                        "callback_data": f"adm_unmute:{cid}" if is_m else f"adm_mute:{cid}",
                    },
                    {"text": "❌ Remove", "callback_data": f"adm_leave:{cid}"},
                ])
    else:
        lines.append("• <i>Koi personal chat connected nahi hai</i>")

    inline_keyboard.append([
        {"text": "🔇 Mute All Others", "callback_data": "adm_mute:all"},
        {"text": "🔊 Unmute All", "callback_data": "adm_unmute:all"},
    ])
    inline_keyboard.append([
        {"text": "🗑️ Delete Bot Msgs", "callback_data": "del_open"},
        {"text": "🔄 Refresh Panel", "callback_data": "adm_refresh"},
    ])
    return "\n".join(lines), {"inline_keyboard": inline_keyboard}

def get_bot_admin_info(cid: str) -> dict:
    info = {
        "is_admin": False, "can_delete": False, "can_restrict": False,
        "can_pin": False, "can_invite": False, "can_change_info": False,
    }
    try:
        bot_id = int(BOT_TOKEN.split(":")[0]) if ":" in BOT_TOKEN else 0
        if not bot_id:
            return info
        r = requests.get(
            f"https://api.telegram.org/bot{BOT_TOKEN}/getChatMember",
            params={"chat_id": cid, "user_id": bot_id},
            timeout=5,
        )
        if r.ok and r.json().get("ok"):
            res = r.json()["result"]
            if res.get("status") in ("administrator", "creator"):
                info["is_admin"] = True
                is_creator = res.get("status") == "creator"
                info["can_delete"] = is_creator or bool(res.get("can_delete_messages"))
                info["can_restrict"] = is_creator or bool(res.get("can_restrict_members"))
                info["can_pin"] = is_creator or bool(res.get("can_pin_messages"))
                info["can_invite"] = is_creator or bool(res.get("can_invite_users"))
                info["can_change_info"] = is_creator or bool(res.get("can_change_info"))
    except Exception:
        pass
    return info

def build_delete_panel(chats: set) -> tuple:
    items = load_sent_msgs()
    name_map = {}
    for x in items:
        cid = str(x.get("cid", ""))
        if cid not in name_map:
            name_map[cid] = _fetch_chat_meta(cid)["title"]

    lines = [
        "🗑️ <b>Delete Bot Messages Panel</b>\n",
        f"Recent tracked bot messages: <b>{len(items)}</b>",
        "Niche kisi bhi message par tap karke use Telegram se delete kar sakte hain:\n",
    ]
    inline_keyboard = []
    for item in reversed(items[-10:]):
        cid = str(item.get("cid", ""))
        mid = item.get("mid")
        cname = name_map.get(cid, cid)
        prev = item.get("preview", "Message")
        ts = item.get("ts", "")
        lines.append(f"• <b>{html_lib.escape(cname[:18])}</b> ({ts}): <code>{html_lib.escape(prev[:40])}</code>")
        inline_keyboard.append([{
            "text": f"🗑️ {cname[:12]} | {prev[:20]}",
            "callback_data": f"del_one:{cid}:{mid}",
        }])

    if not items:
        lines.append("<i>Abhi koi recent message tracked nahi hai.</i>")

    if items:
        inline_keyboard.append([
            {"text": "🗑️ Delete ALL Recent", "callback_data": "del_all"},
            {"text": "🔄 Refresh", "callback_data": "del_refresh"},
        ])
    inline_keyboard.append([
        {"text": "🔙 Admin Panel", "callback_data": "adm_refresh"},
        {"text": "❌ Close", "callback_data": "del_close"},
    ])
    return "\n".join(lines), {"inline_keyboard": inline_keyboard}

def build_group_admin_selector(chats: set) -> tuple:
    admin_groups = []
    for cid in sorted(list(chats)):
        if cid == ADMIN_ID:
            continue
        meta = _fetch_chat_meta(cid)
        if meta["type"] in ("group", "supergroup", "channel") or cid.startswith("-"):
            ainfo = get_bot_admin_info(cid)
            if ainfo["is_admin"]:
                admin_groups.append(meta)

    if len(admin_groups) == 1:
        return build_group_admin_panel(admin_groups[0]["cid"])

    lines = [
        "🛡️ <b>Group Admin Control Panel</b>\n",
        f"Groups jahan bot Admin hai: <b>{len(admin_groups)}</b>\n",
    ]
    kb = []
    for g in admin_groups:
        lines.append(f"• <b>{html_lib.escape(g['title'])}</b> (<code>{g['cid']}</code>)")
        kb.append([{"text": f"🛡️ Open: {g['title'][:24]}", "callback_data": f"ga_open:{g['cid']}"}])
    if not admin_groups:
        lines.append("<i>Bot abhi kisi group me Admin nahi hai. Pehle bot ko group me Admin banayein.</i>")
    kb.append([{"text": "🔙 Admin Panel", "callback_data": "adm_refresh"}])
    return "\n".join(lines), {"inline_keyboard": kb}

def build_group_admin_panel(cid: str) -> tuple:
    meta = _fetch_chat_meta(cid)
    ainfo = get_bot_admin_info(cid)
    members_count = "?"
    is_locked = False
    try:
        mc = requests.get(f"https://api.telegram.org/bot{BOT_TOKEN}/getChatMemberCount", params={"chat_id": cid}, timeout=5)
        if mc.ok and mc.json().get("ok"):
            members_count = str(mc.json()["result"])
        gc = requests.get(f"https://api.telegram.org/bot{BOT_TOKEN}/getChat", params={"chat_id": cid}, timeout=5)
        if gc.ok and gc.json().get("ok"):
            perms = gc.json()["result"].get("permissions", {})
            if perms and perms.get("can_send_messages") is False:
                is_locked = True
    except Exception:
        pass

    rights = []
    if ainfo["can_delete"]: rights.append("Delete")
    if ainfo["can_restrict"]: rights.append("Ban/Lock")
    if ainfo["can_pin"]: rights.append("Pin")
    if ainfo["can_invite"]: rights.append("Invite")
    if ainfo["can_change_info"]: rights.append("Info")
    rights_str = ", ".join(rights) if rights else "None (Make bot Admin)"
    inv_str = html_lib.escape(meta["invite_link"]) if meta["invite_link"] else "<i>N/A</i>"
    lock_badge = "🔒 LOCKED (Only Admins)" if is_locked else "🔓 UNLOCKED (Members can chat)"

    text = (
        f"🛡️ <b>Group Admin Rights Panel</b>\n\n"
        f"👥 <b>Group:</b> {html_lib.escape(meta['title'])}\n"
        f"🆔 <b>Group ID:</b> <code>{cid}</code>\n"
        f"👤 <b>Members:</b> {members_count}\n"
        f"🔐 <b>Chat Mode:</b> {lock_badge}\n"
        f"⚡ <b>Bot Rights:</b> {rights_str}\n"
        f"🔗 <b>Invite Link:</b> {inv_str}\n\n"
        f"<i>Tip: Group me kisi user ke message par reply karke <code>/del</code>, <code>/pin</code>, <code>/ban</code>, <code>/unban</code> bhi chala sakte hain!</i>"
    )
    kb = []
    if is_locked:
        kb.append([{"text": "🔓 Unlock Group (Allow Chat)", "callback_data": f"ga_unlock:{cid}"}])
    else:
        kb.append([{"text": "🔒 Lock Group (Mute Members)", "callback_data": f"ga_lock:{cid}"}])

    kb.append([
        {"text": "📌 Pin Last Bot Msg", "callback_data": f"ga_pinlast:{cid}"},
        {"text": "📍 Unpin All", "callback_data": f"ga_unpinall:{cid}"},
    ])
    kb.append([
        {"text": "🔗 New Invite Link", "callback_data": f"ga_newlink:{cid}"},
        {"text": "👮 Admins List", "callback_data": f"ga_admins:{cid}"},
    ])
    kb.append([
        {"text": "✏️ Rename Group", "callback_data": f"ga_asktitle:{cid}"},
        {"text": "📝 Set Group Bio", "callback_data": f"ga_askdesc:{cid}"},
    ])
    kb.append([
        {"text": "🚫 Ban User ID", "callback_data": f"ga_askban:{cid}"},
        {"text": "🔓 Unban User ID", "callback_data": f"ga_askunban:{cid}"},
    ])
    kb.append([
        {"text": "🗑️ Delete Bot Msgs", "callback_data": "del_open"},
        {"text": "🔄 Refresh", "callback_data": f"ga_open:{cid}"},
    ])
    kb.append([{"text": "🔙 Back to /admin", "callback_data": "adm_refresh"}])
    return text, {"inline_keyboard": kb}

def build_send_picker(chats: set, pending: dict) -> tuple:
    msg_text = pending.get("text", "")
    sent_to = set(pending.get("sent_to", []))
    preview = html_lib.escape(msg_text[:700]) + ("..." if len(msg_text) > 700 else "")
    body = (
        f"📤 <b>Select Group / Chat to Send Message</b>\n\n"
        f"💬 <b>Message Preview:</b>\n<code>{preview}</code>\n\n"
        f"Niche se choose karein kahan bhejna hai:"
    )
    groups, privates = [], []
    for cid in sorted(list(chats)):
        meta = _fetch_chat_meta(cid)
        if meta["type"] in ("group", "supergroup", "channel") or cid.startswith("-"):
            groups.append(meta)
        else:
            privates.append(meta)

    inline_keyboard = []
    for g in groups:
        cid = g["cid"]
        prefix = "✅ Sent: " if cid in sent_to else "👥 "
        inline_keyboard.append([{"text": f"{prefix}{g['title'][:24]}", "callback_data": f"snd_one:{cid}"}])
    for p in privates:
        cid = p["cid"]
        label = f"{p['title']} (You)" if cid == ADMIN_ID else p["title"]
        prefix = "✅ Sent: " if cid in sent_to else "💬 "
        inline_keyboard.append([{"text": f"{prefix}{label[:24]}", "callback_data": f"snd_one:{cid}"}])

    inline_keyboard.append([
        {"text": "📢 Send to ALL Others", "callback_data": "snd_all"},
        {"text": "❌ Close", "callback_data": "snd_close"},
    ])
    return body, {"inline_keyboard": inline_keyboard}

# ─── TELEGRAM COMMAND & BUTTON PROCESSOR ─────────────────────────────────
def process_telegram_commands(chats: set, stats: dict, poll_timeout: int = 4) -> bool:
    """
    Processes pending Telegram messages and inline button clicks using long-polling.
    Returns True if run_check() was already executed by /check.
    """
    last_id = load_update_id()
    checked_in_cmd = False

    try:
        resp = requests.get(
            f"https://api.telegram.org/bot{BOT_TOKEN}/getUpdates",
            params={
                "offset": last_id + 1,
                "timeout": poll_timeout,
                "allowed_updates": '["message","callback_query"]',
            },
            timeout=poll_timeout + 8,
        )
        data = resp.json()
        if not data.get("ok"):
            return False

        updates = data.get("result", [])
        if not updates:
            return False

        log.info("📨 Processing %d Telegram updates...", len(updates))

        for update in updates:
            uid = update["update_id"]
            if uid > last_id:
                last_id = uid

            # Handle inline button click (page:N, noop, dl:N)
            cb = update.get("callback_query")
            if cb:
                cb_id = cb.get("id", "")
                cb_data = cb.get("data", "")
                cb_msg = cb.get("message", {})
                cb_chat = str(cb_msg.get("chat", {}).get("id", ""))
                cb_msg_id = cb_msg.get("message_id")
                if cb_data.startswith("page:") and cb_chat and cb_msg_id:
                    items = load_demo_pdfs()
                    if not items:
                        answer_callback(cb_id, "List expire ho gayi, /demo dubara bhejein.")
                    else:
                        try:
                            page_num = int(cb_data.split(":", 1)[1])
                        except ValueError:
                            page_num = 0
                        answer_callback(cb_id, f"Page {page_num + 1}")
                        p_text, p_markup = build_demo_page_payload(items, page_num)
                        edit_msg(cb_chat, cb_msg_id, p_text, reply_markup=p_markup)
                elif cb_data == "noop":
                    answer_callback(cb_id, "Back / Next dabayein")
                elif cb_data.startswith("dl:") and cb_chat:
                    answer_callback(cb_id, "PDF fetch kar raha hoon...")
                    handle_dl_command(cb_chat, cb_data.split(":", 1)[1])
                elif cb_data.startswith(("adm_mute:", "adm_unmute:", "adm_leave:", "adm_refresh")) and cb_chat and cb_msg_id:
                    cb_from = str(cb.get("from", {}).get("id", ""))
                    if cb_from != ADMIN_ID:
                        answer_callback(cb_id, "⛔ Access Denied!")
                        continue
                    if cb_data.startswith("adm_mute:"):
                        tgt = cb_data.split(":", 1)[1]
                        if tgt == "all":
                            for gc in list(chats):
                                if gc != ADMIN_ID:
                                    save_muted_chat(gc)
                            answer_callback(cb_id, "🔇 Sabhi groups mute ho gaye!")
                        else:
                            save_muted_chat(tgt)
                            answer_callback(cb_id, f"🔇 Group {tgt} muted!")
                    elif cb_data.startswith("adm_unmute:"):
                        tgt = cb_data.split(":", 1)[1]
                        if tgt == "all":
                            clear_muted_chats()
                            answer_callback(cb_id, "🔊 Sabhi groups unmute ho gaye!")
                        else:
                            remove_muted_chat(tgt)
                            answer_callback(cb_id, f"🔊 Group {tgt} unmuted!")
                    elif cb_data.startswith("adm_leave:"):
                        tgt = cb_data.split(":", 1)[1]
                        ok_lv, lv_info = perform_leave_chat(tgt, chats)
                        answer_callback(cb_id, f"👋 Exited {lv_info[:30]}!" if ok_lv else lv_info[:60])
                        if ok_lv:
                            send_msg(ADMIN_ID, f"👋 Bot left <b>{html_lib.escape(lv_info)}</b> (<code>{tgt}</code>) after posting termination notice.", track=False)
                    elif cb_data == "adm_refresh":
                        answer_callback(cb_id, "🔄 Refreshed!")
                    p_text, p_markup = build_admin_panel(chats)
                    edit_msg(cb_chat, cb_msg_id, p_text, reply_markup=p_markup)
                elif cb_data.startswith(("snd_one:", "snd_all", "snd_close")) and cb_chat and cb_msg_id:
                    cb_from = str(cb.get("from", {}).get("id", ""))
                    if cb_from != ADMIN_ID:
                        answer_callback(cb_id, "⛔ Access Denied!")
                        continue
                    pending = load_pending_send()
                    msg_to_send = pending.get("text", "")
                    if cb_data == "snd_close":
                        save_pending_send({"awaiting": False, "text": "", "sent_to": []})
                        answer_callback(cb_id, "Closed")
                        edit_msg(cb_chat, cb_msg_id, "✅ <b>/send closed.</b>")
                        continue
                    if not msg_to_send:
                        answer_callback(cb_id, "❌ Message expire ho gaya, /send dubara use karein.")
                        continue
                    sent_to = set(pending.get("sent_to", []))
                    if cb_data.startswith("snd_one:"):
                        tgt = cb_data.split(":", 1)[1]
                        if send_plain_msg(tgt, msg_to_send):
                            sent_to.add(tgt)
                            pending["sent_to"] = list(sent_to)
                            save_pending_send(pending)
                            answer_callback(cb_id, "✅ Message bhej diya gaya!")
                        else:
                            answer_callback(cb_id, "❌ Send fail hua!")
                    elif cb_data == "snd_all":
                        cnt = 0
                        for gc in list(chats):
                            if gc != ADMIN_ID and gc not in sent_to:
                                if send_plain_msg(gc, msg_to_send):
                                    sent_to.add(gc)
                                    cnt += 1
                                time.sleep(0.25)
                        pending["sent_to"] = list(sent_to)
                        save_pending_send(pending)
                        answer_callback(cb_id, f"📢 {cnt} chats/groups me bhej diya gaya!")
                    s_text, s_markup = build_send_picker(chats, pending)
                    edit_msg(cb_chat, cb_msg_id, s_text, reply_markup=s_markup)
                elif cb_data.startswith(("del_one:", "del_all", "del_refresh", "del_open", "del_close")) and cb_chat and cb_msg_id:
                    cb_from = str(cb.get("from", {}).get("id", ""))
                    if cb_from != ADMIN_ID:
                        answer_callback(cb_id, "⛔ Access Denied!")
                        continue
                    if cb_data == "del_close":
                        answer_callback(cb_id, "Closed")
                        edit_msg(cb_chat, cb_msg_id, "✅ <b>Delete panel closed.</b>")
                        continue
                    elif cb_data.startswith("del_one:"):
                        _, d_cid, d_mid = cb_data.split(":", 2)
                        ok_d, err_d = delete_tg_msg(d_cid, int(d_mid))
                        answer_callback(cb_id, "🗑️ Message deleted!" if ok_d else f"⚠️ {err_d[:80]}")
                    elif cb_data == "del_all":
                        items = list(load_sent_msgs())
                        ok_cnt = 0
                        for it in items:
                            ok_d, _ = delete_tg_msg(str(it.get("cid")), int(it.get("mid", 0)))
                            if ok_d:
                                ok_cnt += 1
                            time.sleep(0.15)
                        answer_callback(cb_id, f"🗑️ {ok_cnt} messages deleted!")
                    elif cb_data in ("del_open", "del_refresh"):
                        answer_callback(cb_id, "🔄 Updated!")
                    d_text, d_markup = build_delete_panel(chats)
                    edit_msg(cb_chat, cb_msg_id, d_text, reply_markup=d_markup)
                elif cb_data.startswith("ga_") and cb_chat and cb_msg_id:
                    cb_from = str(cb.get("from", {}).get("id", ""))
                    if cb_from != ADMIN_ID:
                        answer_callback(cb_id, "⛔ Access Denied!")
                        continue
                    action, g_cid = cb_data.split(":", 1) if ":" in cb_data else (cb_data, "")
                    if action == "ga_open":
                        answer_callback(cb_id, "🛡️ Group panel loaded!")
                        ga_t, ga_m = build_group_admin_panel(g_cid)
                        edit_msg(cb_chat, cb_msg_id, ga_t, reply_markup=ga_m)
                    elif action in ("ga_lock", "ga_unlock"):
                        allow = (action == "ga_unlock")
                        perms = {
                            "can_send_messages": allow, "can_send_audios": allow,
                            "can_send_documents": allow, "can_send_photos": allow,
                            "can_send_videos": allow, "can_send_video_notes": allow,
                            "can_send_voice_notes": allow, "can_send_polls": allow,
                            "can_send_other_messages": allow, "can_add_web_page_previews": allow,
                        }
                        rp = requests.post(
                            f"https://api.telegram.org/bot{BOT_TOKEN}/setChatPermissions",
                            json={"chat_id": g_cid, "permissions": perms},
                            timeout=10,
                        )
                        if rp.ok and rp.json().get("ok"):
                            answer_callback(cb_id, "🔓 Group Unlocked!" if allow else "🔒 Group Locked!")
                            ga_t, ga_m = build_group_admin_panel(g_cid)
                            edit_msg(cb_chat, cb_msg_id, ga_t, reply_markup=ga_m)
                        else:
                            answer_callback(cb_id, f"❌ {rp.json().get('description', 'Permission error')[:80]}")
                    elif action == "ga_pinlast":
                        grp_msgs = [x for x in load_sent_msgs() if str(x.get("cid")) == str(g_cid)]
                        if not grp_msgs:
                            answer_callback(cb_id, "⚠️ Is group me bot ka koi recent msg tracked nahi hai.")
                        else:
                            last_mid = grp_msgs[-1]["mid"]
                            rp = requests.post(
                                f"https://api.telegram.org/bot{BOT_TOKEN}/pinChatMessage",
                                data={"chat_id": g_cid, "message_id": last_mid, "disable_notification": False},
                                timeout=8,
                            )
                            answer_callback(cb_id, "📌 Pinned!" if (rp.ok and rp.json().get("ok")) else f"❌ {rp.json().get('description', 'Error')[:60]}")
                    elif action == "ga_unpinall":
                        rp = requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/unpinAllChatMessages", data={"chat_id": g_cid}, timeout=8)
                        answer_callback(cb_id, "📍 All unpinned!" if (rp.ok and rp.json().get("ok")) else f"❌ {rp.json().get('description', 'Error')[:60]}")
                    elif action == "ga_newlink":
                        rp = requests.post(
                            f"https://api.telegram.org/bot{BOT_TOKEN}/createChatInviteLink",
                            data={"chat_id": g_cid, "name": "Admin Generated"},
                            timeout=8,
                        )
                        if rp.ok and rp.json().get("ok"):
                            lnk = rp.json()["result"].get("invite_link", "")
                            answer_callback(cb_id, "🔗 New Invite Link Created!")
                            send_msg(ADMIN_ID, f"🔗 <b>New Invite Link for</b> <code>{g_cid}</code>:\n{html_lib.escape(lnk)}", track=False)
                        else:
                            answer_callback(cb_id, f"❌ {rp.json().get('description', 'Error')[:60]}")
                    elif action == "ga_admins":
                        rp = requests.get(f"https://api.telegram.org/bot{BOT_TOKEN}/getChatAdministrators", params={"chat_id": g_cid}, timeout=8)
                        if rp.ok and rp.json().get("ok"):
                            adms = rp.json()["result"]
                            alines = [f"👮 <b>Admins in</b> <code>{g_cid}</code> ({len(adms)}):\n"]
                            for a in adms[:25]:
                                u = a.get("user", {})
                                nm = " ".join(x for x in [u.get("first_name", ""), u.get("last_name", "")] if x).strip()
                                un = f" (@{u['username']})" if u.get("username") else ""
                                role = "👑 Owner" if a.get("status") == "creator" else "🛡️ Admin"
                                alines.append(f"• <b>{html_lib.escape(nm)}</b>{html_lib.escape(un)} — {role} [<code>{u.get('id')}</code>]")
                            answer_callback(cb_id, f"👮 {len(adms)} admins!")
                            send_msg(ADMIN_ID, "\n".join(alines), track=False)
                        else:
                            answer_callback(cb_id, "❌ Could not fetch admins.")
                    elif action in ("ga_asktitle", "ga_askdesc", "ga_askban", "ga_askunban"):
                        act_map = {
                            "ga_asktitle": ("title", "✏️ Group ka naya <b>Title / Name</b> likh kar bhejein:"),
                            "ga_askdesc":  ("desc",  "📝 Group ki nayi <b>Description / Bio</b> likh kar bhejein:"),
                            "ga_askban":   ("ban",   "🚫 Jis user ko Ban karna hai uska <b>Numeric User ID</b> bhejein (e.g. <code>123456789</code>):"),
                            "ga_askunban": ("unban", "🔓 Jis user ko Unban karna hai uska <b>Numeric User ID</b> bhejein:"),
                        }
                        act_name, prompt_txt = act_map[action]
                        save_pending_admin({"action": act_name, "cid": g_cid})
                        answer_callback(cb_id, "Reply in chat!")
                        send_msg(ADMIN_ID, f"{prompt_txt}\n\n<i>(Cancel karne ke liye <code>/cancel</code> bhejein.)</i>", track=False)
                continue

            msg = update.get("message") or update.get("channel_post") or {}
            text = msg.get("text", "").strip()
            chat_id = str(msg.get("chat", {}).get("id", ""))
            from_id = str(msg.get("from", {}).get("id", ""))
            chat_title = msg.get("chat", {}).get("title") or msg.get("chat", {}).get("first_name") or chat_id

            if not chat_id or not text:
                continue

            save_registered_chat(chat_id, chats)
            pending_send = load_pending_send()
            if chat_id == ADMIN_ID and pending_send.get("awaiting") and not text.startswith("/"):
                pending_send = {"awaiting": False, "text": text, "sent_to": []}
                save_pending_send(pending_send)
                s_text, s_markup = build_send_picker(chats, pending_send)
                send_msg(ADMIN_ID, s_text, reply_markup=s_markup, track=False)
                continue

            pending_adm = load_pending_admin()
            if chat_id == ADMIN_ID and pending_adm.get("action") and not text.startswith("/"):
                act = pending_adm["action"]
                g_cid = pending_adm["cid"]
                save_pending_admin({})
                if act == "title":
                    rp = requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/setChatTitle", data={"chat_id": g_cid, "title": text[:128]}, timeout=8)
                    send_msg(ADMIN_ID, f"✅ Group renamed to <b>{html_lib.escape(text[:128])}</b>!" if (rp.ok and rp.json().get("ok")) else f"❌ Failed: {rp.json().get('description', 'Error')}", track=False)
                elif act == "desc":
                    rp = requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/setChatDescription", data={"chat_id": g_cid, "description": text[:255]}, timeout=8)
                    send_msg(ADMIN_ID, "✅ Group description updated!" if (rp.ok and rp.json().get("ok")) else f"❌ Failed: {rp.json().get('description', 'Error')}", track=False)
                elif act in ("ban", "unban"):
                    if not text.strip().lstrip("-").isdigit():
                        send_msg(ADMIN_ID, "❌ Invalid User ID! Numeric User ID bhejein (ya group me us user ke message par reply karke <code>/ban</code> likhein).", track=False)
                    else:
                        uid_num = int(text.strip())
                        ep = "banChatMember" if act == "ban" else "unbanChatMember"
                        payload_u = {"chat_id": g_cid, "user_id": uid_num}
                        if act == "unban":
                            payload_u["only_if_banned"] = True
                        rp = requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/{ep}", data=payload_u, timeout=8)
                        send_msg(ADMIN_ID, f"✅ User <code>{uid_num}</code> {act}ned!" if (rp.ok and rp.json().get("ok")) else f"❌ Failed: {rp.json().get('description', 'Error')}", track=False)
                continue

            parts = text.split(maxsplit=1)
            cmd = parts[0].lower().split("@")[0].strip()
            arg = parts[1].strip() if len(parts) > 1 else ""
            is_owner = (from_id == ADMIN_ID or chat_id == ADMIN_ID or str(msg.get("sender_chat", {}).get("id", "")) == chat_id)

            if cmd in ("/start", "/help"):
                send_msg(
                    chat_id,
                    "🛩️ <b>IAF Agniveervayu 01/2027 Enrolment Monitor (Cloud)</b>\n\n"
                    "Ye bot GitHub Actions par 24×7 cloud me chal raha hai — bina laptop on rakhe!\n"
                    f"Har 5 minute schedule ke andar har {CHECK_INTERVAL_SEC} second me IAF servers probe hote hain.\n\n"
                    "<b>Commands:</b>\n"
                    "• <code>/status</code> - Live status aur check summary dekhein\n"
                    "• <code>/check</code> - Turant fresh server check karwayein\n"
                    "• <code>/demo</code> - Scanned PDFs check karein\n"
                    "• <code>/dl 1</code> ya <code>/dl all</code> - Scanned PDFs Telegram me mangwayein\n"
                    "• <code>/heartbeat on</code> / <code>off</code> - 5-min status update ON/OFF\n"
                    "• <code>/mute</code> - Group alerts mute karein (updates sirf personal chat me aayenge)\n"
                    "• <code>/unmute</code> - Group alerts wapas normal chalu karein\n"
                    "• <code>/send</code> - Kisi group/chat ko choose karke message bhejein (Owner only)\n"
                    "• <code>/del</code> - Bot ke messages delete karein (reply ya panel)\n"
                    "• <code>/grpadmin</code> - Group Admin Rights panel aapki chat me kholein\n"
                    "• <code>/leave</code> - Group/Chat me notice chhod kar bot ko exit karwayein\n"
                    "• <code>/admin</code> - Admin control panel (Owner only)\n"
                    "• <code>/help</code> - Ye menu\n\n"
                    "⚡ <i>04 December Enrolment List release hote hi PDF turant yahan bhej di jayegi!</i>"
                )

            elif cmd == "/status":
                now_ist = datetime.now(IST).strftime("%H:%M:%S IST")
                last_statuses = stats.get("last_page_statuses", {})
                if last_statuses:
                    status_text = "\n".join(f"  • {k}: <code>{v}</code>" for k, v in last_statuses.items())
                else:
                    status_text = "\n".join(f"  • {name}: <i>Pending first run</i>" for name, _ in MONITOR_URLS)
                hb_state = "🟢 ON" if stats.get("heartbeat", True) else "🔴 OFF"
                muted = load_muted_chats()
                mute_line = f"🔇 <b>Muted Groups:</b> {len(muted)}" if muted else "🔔 <b>Group Alerts:</b> Normal (All Active)"

                send_msg(
                    chat_id,
                    f"🛩️ <b>IAF Enrolment 24x7 Cloud Bot Status</b>\n\n"
                    f"• <b>Bot:</b> 🟢 ACTIVE (5-Min Cron + {CHECK_INTERVAL_SEC}s Loop)\n"
                    f"• <b>Check Interval:</b> Har {CHECK_INTERVAL_SEC} second (~4 min window)\n"
                    f"• <b>5-Min Heartbeat Msg:</b> {hb_state}\n"
                    f"• {mute_line}\n"
                    f"• <b>Total Checks:</b> {stats['total_checks']}\n"
                    f"• <b>Last Check:</b> {stats['last_check']}\n"
                    f"• <b>Fetch Method:</b> <code>{stats.get('last_method', 'N/A')}</code>\n"
                    f"• <b>Target:</b> Intake 01/2027 Enrolment List (~04 Dec 2026)\n"
                    f"• <b>Active Chats:</b> {len(chats)}\n"
                    f"• <b>Run #{stats['total_runs']}</b> at {now_ist}\n\n"
                    f"<b>Monitored Pages:</b>\n{status_text}\n\n"
                    f"🎯 <b>Enrolment List 01/2027:</b> Tracking Active 24/7!"
                )

            elif cmd == "/check":
                send_msg(chat_id, "🔍 <i>EDCIL check kar raha hoon...</i>")
                result = run_check(chats, stats, send_heartbeat=False)
                send_msg(chat_id, result)
                checked_in_cmd = True

            elif cmd == "/demo":
                send_msg(chat_id, "🧪 <i>Enrolment / PSL Page + Home Page (Front-End + Code) scan kar raha hoon...</i>")
                run_demo(chat_id)

            elif cmd == "/dl":
                handle_dl_command(chat_id, arg)

            elif cmd == "/heartbeat":
                mode = arg.strip().lower()
                if mode == "off":
                    stats["heartbeat"] = False
                    send_msg(chat_id, "🔕 Har 5-minute ka heartbeat status message <b>OFF</b> kar diya gaya hai. <i>(Enrolment change/PDF alerts fir bhi turant aate rahenge!)</i>")
                elif mode == "on":
                    stats["heartbeat"] = True
                    send_msg(chat_id, "🔔 Har 5-minute ka heartbeat status message <b>ON</b> kar diya gaya hai!")
                else:
                    cur = "ON" if stats.get("heartbeat", True) else "OFF"
                    send_msg(chat_id, f"ℹ️ 5-Min Heartbeat abhi <b>{cur}</b> hai.\nBadalne ke liye bhejein: <code>/heartbeat on</code> ya <code>/heartbeat off</code>")

            elif cmd == "/mute":
                if not is_owner:
                    continue
                if chat_id != ADMIN_ID:
                    save_muted_chat(chat_id)
                    send_msg(
                        ADMIN_ID,
                        f"🔇 <b>Group Muted!</b>\n\n"
                        f"• <b>Group:</b> {html_lib.escape(chat_title)} (<code>{chat_id}</code>)\n"
                        f"Ab is group me koi PDF ya alert nahi jayega — saare updates sirf aapki personal chat me aayenge.\n\n"
                        f"Normal karne ke liye group me <code>/unmute</code> ya yahan <code>/unmute {chat_id}</code> bhejein."
                    )
                else:
                    target = arg.strip()
                    if target and target.lower() != "all":
                        save_muted_chat(target)
                        send_msg(ADMIN_ID, f"🔇 Chat <code>{html_lib.escape(target)}</code> mute kar diya gaya hai! Alerts ab sirf personal chat me aayenge.")
                    else:
                        group_chats = [c for c in chats if c != ADMIN_ID]
                        if not group_chats:
                            send_msg(ADMIN_ID, "ℹ️ Abhi koi extra group connected nahi hai.\nJis group ko mute karna ho wahan jaakar <code>/mute</code> bhejein (ya <code>/mute -100xxxx</code> use karein).")
                        else:
                            for gc in group_chats:
                                save_muted_chat(gc)
                            send_msg(ADMIN_ID, f"🔇 <b>{len(group_chats)} group(s) mute</b> kar diye gaye hain!\nAb saare updates/PDFs sirf aapki personal chat me aayenge. Normal karne ke liye <code>/unmute</code> bhejein.")

            elif cmd == "/unmute":
                if not is_owner:
                    continue
                if chat_id != ADMIN_ID:
                    remove_muted_chat(chat_id)
                    send_msg(chat_id, "🔔 <b>Bot Unmuted!</b> Ab is group me updates aur PDFs normal tarah aayenge.")
                    send_msg(ADMIN_ID, f"🔔 Group <b>{html_lib.escape(chat_title)}</b> (<code>{chat_id}</code>) unmute kar diya gaya hai!")
                else:
                    target = arg.strip()
                    if target and target.lower() != "all":
                        remove_muted_chat(target)
                        send_msg(ADMIN_ID, f"🔔 Chat <code>{html_lib.escape(target)}</code> unmute kar diya gaya hai!")
                    else:
                        clear_muted_chats()
                        send_msg(ADMIN_ID, "🔔 Sabhi muted groups <b>UNMUTE</b> kar diye gaye hain! Ab sab jagah normal ki tarah updates jayenge.")

            elif cmd in ("/admin", "/chats", "/manage"):
                if not is_owner:
                    send_msg(chat_id, "⛔ <i>Ye command sirf Bot Owner ke liye reserved hai!</i>")
                    continue
                p_text, p_markup = build_admin_panel(chats)
                send_msg(ADMIN_ID, p_text, reply_markup=p_markup)

            elif cmd == "/send":
                if not is_owner:
                    send_msg(chat_id, "⛔ <i>Ye command sirf Bot Owner ke liye reserved hai!</i>")
                    continue
                if arg:
                    pending_send = {"awaiting": False, "text": arg, "sent_to": []}
                    save_pending_send(pending_send)
                    s_text, s_markup = build_send_picker(chats, pending_send)
                    send_msg(ADMIN_ID, s_text, reply_markup=s_markup)
                else:
                    save_pending_send({"awaiting": True, "text": "", "sent_to": []})
                    send_msg(
                        ADMIN_ID,
                        "✍️ <b>Custom Message Bhejne ke liye Ready!</b>\n\n"
                        "Ab wo message type karke bhejein jo aapko kisi group/chat me bhejna hai.\n"
                        "Uske baad main aapse choose karwaunga ki kis chat/group me bhejna hai.\n\n"
                        "<i>(Cancel karne ke liye <code>/cancel</code> bhejein.)</i>"
                    )

            elif cmd == "/cancel":
                if not is_owner:
                    continue
                save_pending_send({"awaiting": False, "text": "", "sent_to": []})
                save_pending_admin({})
                send_msg(ADMIN_ID, "❌ Pending action cancel kar diya gaya hai.", track=False)

            elif cmd in ("/del", "/delete"):
                if not is_owner:
                    continue
                reply_msg = msg.get("reply_to_message")
                if reply_msg and reply_msg.get("message_id"):
                    ok_d, err_d = delete_tg_msg(chat_id, int(reply_msg["message_id"]))
                    if chat_id != ADMIN_ID:
                        # Clean up owner's /del command message in group too if bot has delete rights
                        delete_tg_msg(chat_id, int(msg.get("message_id", 0)))
                        send_msg(ADMIN_ID, f"🗑️ Deleted message in <b>{html_lib.escape(chat_title)}</b>!" if ok_d else f"⚠️ Delete failed in {html_lib.escape(chat_title)}: {html_lib.escape(err_d)}", track=False)
                    elif not ok_d:
                        send_msg(ADMIN_ID, f"⚠️ Delete failed: {html_lib.escape(err_d)}", track=False)
                else:
                    d_text, d_markup = build_delete_panel(chats)
                    send_msg(ADMIN_ID, d_text, reply_markup=d_markup, track=False)

            elif cmd in ("/grpadmin", "/gadmin"):
                if not is_owner:
                    send_msg(chat_id, "⛔ <i>Ye command sirf Bot Owner ke liye reserved hai!</i>", track=False)
                    continue
                ga_text, ga_markup = build_group_admin_selector(chats)
                send_msg(ADMIN_ID, ga_text, reply_markup=ga_markup, track=False)

            elif cmd in ("/leave", "/exit", "/recall"):
                if not is_owner:
                    send_msg(chat_id, "⛔ <i>Ye command sirf Bot Owner ke liye reserved hai!</i>", track=False)
                    continue
                if chat_id != ADMIN_ID:
                    delete_tg_msg(chat_id, int(msg.get("message_id", 0)))
                    ok_lv, lv_info = perform_leave_chat(chat_id, chats)
                    if ok_lv:
                        send_msg(ADMIN_ID, f"👋 Bot left <b>{html_lib.escape(lv_info)}</b> (<code>{chat_id}</code>) after posting termination notice.", track=False)
                elif arg:
                    ok_lv, lv_info = perform_leave_chat(arg.strip(), chats)
                    send_msg(ADMIN_ID, f"👋 Bot left <b>{html_lib.escape(lv_info)}</b> (<code>{html_lib.escape(arg.strip())}</code>) after posting termination notice." if ok_lv else f"⚠️ {lv_info}", track=False)
                else:
                    lv_t, lv_m = build_leave_picker(chats)
                    send_msg(ADMIN_ID, lv_t, reply_markup=lv_m, track=False)

            elif cmd in ("/pin", "/unpin", "/ban", "/unban") and chat_id != ADMIN_ID:
                if not is_owner:
                    continue
                reply_msg = msg.get("reply_to_message")
                delete_tg_msg(chat_id, int(msg.get("message_id", 0)))
                if cmd == "/pin" and reply_msg:
                    rp = requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/pinChatMessage", data={"chat_id": chat_id, "message_id": reply_msg["message_id"]}, timeout=8)
                    send_msg(ADMIN_ID, f"📌 Pinned message in <b>{html_lib.escape(chat_title)}</b>!" if rp.ok else f"❌ Pin failed: {rp.text[:80]}", track=False)
                elif cmd == "/unpin":
                    ep = "unpinChatMessage" if reply_msg else "unpinAllChatMessages"
                    pd = {"chat_id": chat_id, "message_id": reply_msg["message_id"]} if reply_msg else {"chat_id": chat_id}
                    rp = requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/{ep}", data=pd, timeout=8)
                    send_msg(ADMIN_ID, f"📍 Unpinned in <b>{html_lib.escape(chat_title)}</b>!" if rp.ok else f"❌ Unpin failed: {rp.text[:80]}", track=False)
                elif cmd in ("/ban", "/unban") and reply_msg:
                    target_u = reply_msg.get("from", {})
                    t_uid = target_u.get("id")
                    if t_uid:
                        ep = "banChatMember" if cmd == "/ban" else "unbanChatMember"
                        pd = {"chat_id": chat_id, "user_id": t_uid}
                        if cmd == "/unban":
                            pd["only_if_banned"] = True
                        rp = requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/{ep}", data=pd, timeout=8)
                        send_msg(ADMIN_ID, f"✅ {cmd[1:].title()} user <code>{t_uid}</code> in <b>{html_lib.escape(chat_title)}</b>!" if rp.ok else f"❌ Failed: {rp.text[:80]}", track=False)

        save_update_id(last_id)

    except Exception as e:
        log.error("Telegram command processing error: %s", e)

    return checked_in_cmd

# ─── REGISTER BOT COMMANDS WITH TELEGRAM ──────────────────────────────────
def setup_commands():
    try:
        cmds = [
            {"command": "status",    "description": "📊 Live bot status dekhein"},
            {"command": "check",     "description": "🔍 Site check karein"},
            {"command": "demo",      "description": "🧪 Website + Code ki saari PDFs scan karein"},
            {"command": "dl",        "description": "📥 Scanned PDF Telegram me mangwayein (/dl 1 or all)"},
            {"command": "heartbeat", "description": "🔔 Har 5-min status msg ON/OFF karein"},
            {"command": "mute",      "description": "🔇 Group alerts mute karein (sirf personal chat)"},
            {"command": "unmute",    "description": "🔊 Group alerts wapas normal on karein"},
            {"command": "send",      "description": "📤 Group/Chat choose karke custom message bhejein"},
            {"command": "del",       "description": "🗑️ Bot ke messages delete karein (reply ya panel)"},
            {"command": "grpadmin",  "description": "🛡️ Group Admin Rights panel open karein"},
            {"command": "leave",     "description": "👋 Termination notice chhod kar group exit karein"},
            {"command": "admin",     "description": "👑 Admin panel (Owner only)"},
            {"command": "help",      "description": "ℹ️ Help aur bot info"},
        ]
        requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/setMyCommands",
            json={"commands": cmds},
            timeout=10,
        )
    except Exception:
        pass

# ─── MAIN ─────────────────────────────────────────────────────────────────
def main():
    if not BOT_TOKEN:
        log.error("❌ TELEGRAM_BOT_TOKEN not set! Add it as a GitHub Repository Secret.")
        sys.exit(1)

    log.info("🛩️  IAF Agniveervayu 01/2027 — GitHub Actions Monitor (60s Loop Mode)")
    log.info(
        "📡 Monitoring %d pages | Window: %ds | Check every %ds | curl_cffi: %s | PROXY_URL: %s",
        len(MONITOR_URLS),
        RUN_DURATION_SEC,
        CHECK_INTERVAL_SEC,
        "✅ Available" if HAS_CURL_CFFI else "❌ Missing",
        "✅ Configured" if PROXY_URL else "Not set (direct + web proxy fallbacks)",
    )

    chats = load_registered_chats()
    stats = load_stats()
    stats["total_runs"] += 1

    if not stats.get("commands_synced"):
        setup_commands()
        stats["commands_synced"] = True

    start_ts = time.monotonic()
    last_site_check = 0.0  # Triggers immediate check on first pass unless /check ran first
    sent_run_heartbeat = False

    while True:
        elapsed = time.monotonic() - start_ts
        remaining = RUN_DURATION_SEC - elapsed
        if remaining <= 1:
            break

        # 1. Poll Telegram commands/buttons immediately (4s long-poll)
        poll_sec = min(4, max(1, int(remaining)))
        checked_in_cmd = process_telegram_commands(chats, stats, poll_timeout=poll_sec)
        if checked_in_cmd:
            last_site_check = time.monotonic()

        # Re-check remaining budget before launching a website check
        elapsed = time.monotonic() - start_ts
        if RUN_DURATION_SEC - elapsed <= 5:
            break

        # 2. Check EDCIL every CHECK_INTERVAL_SEC seconds
        if last_site_check == 0.0 or (time.monotonic() - last_site_check) >= CHECK_INTERVAL_SEC:
            run_check(chats, stats, send_heartbeat=(not sent_run_heartbeat))
            sent_run_heartbeat = True
            last_site_check = time.monotonic()
            save_stats(stats)

    save_stats(stats)
    log.info("✅ Run #%d complete (%ds loop finished).", stats["total_runs"], int(time.monotonic() - start_ts))

if __name__ == "__main__":
    main()
