#!/usr/bin/env python3
"""
Nepal Boxoffice + Advance Tracker + Aggregator (single file).

Modes:
  boxoffice   today's shows, filtered by rolling cutoff window (default 240 min)
  advance     future-date shows (offset N days or explicit --date YYYY-MM-DD)

Commands:
  fetch   pull from Khalti → save local JSON (never deletes, only adds/updates)
  build   aggregate local JSON → compact dataset (movies/index/daily/advance + per-movie)

Examples:
  python nepal.py fetch --mode boxoffice --cutoff-minutes 240 --build
  python nepal.py fetch --mode advance --offset 1 --build
  python nepal.py fetch --mode advance --date 2026-12-12 --build
  python nepal.py build
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import random
import re
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple
from zoneinfo import ZoneInfo

import requests

# =========================================================
# CONFIG
# =========================================================

IST = ZoneInfo(os.getenv("NEPAL_TZ", "Asia/Kathmandu"))

MOVIE_LIST_URL = "https://khaltimovies.text2024mail.workers.dev/"
MOVIE_INFO_URL = "https://khalti.com/api/v5/movie-info/{movie_id}"
SHOWINFO_URL   = "https://khalti.com/api/v5/service/use/movie/showinfo-v2/"
TOKEN_URL      = "https://boxoffice24.pages.dev/Nepal/khaltitoken.txt"

DEFAULT_BO_DIR   = "Nepal Boxoffice"
DEFAULT_ADV_DIR  = "Nepal Advance"
DEFAULT_DATA_DIR = "Nepal Data"

MAX_WORKERS         = 10
MAX_RETRIES         = 5
TIMEOUT             = 15
GLOBAL_COOLDOWN_SEC = 6
DEFAULT_CUTOFF      = 240

# =========================================================
# UTILS
# =========================================================

def log(msg: str) -> None:
    ts = datetime.now(IST).strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def atomic_dump(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def canon(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def write_if_changed(path: Path, obj: Any) -> bool:
    path.parent.mkdir(parents=True, exist_ok=True)
    new = canon(obj) + "\n"
    if path.exists():
        try:
            if sha(path.read_text(encoding="utf-8")) == sha(new):
                return False
        except Exception:
            pass
    path.write_text(new, encoding="utf-8")
    return True


def to_int(v: Any, default: int = 0) -> int:
    try:
        if v is None or isinstance(v, bool):
            return default
        return int(float(v))
    except Exception:
        return default


def round2(v: float) -> float:
    return round(v + 1e-12, 2)


def occupancy(sold: int, reserved: int, seats: int) -> float:
    if seats <= 0:
        return 0.0
    return round2(((sold + reserved) / seats) * 100.0)


def compact_day(d: str) -> str:
    return d.replace("-", "")[:8]


def slugify(name: str) -> str:
    s = name.strip().lower().replace("&", " and ")
    s = re.sub(r"[\u2010-\u2015/\\|]+", "-", s)
    s = re.sub(r"[^a-z0-9]+", "-", s)
    s = re.sub(r"-+", "-", s).strip("-")
    return s or "movie"


def parse_show_datetime(dt_str: str) -> Optional[datetime]:
    """Handles '2025-12-09 12:00:00', '2025-12-09T12:00:00', with optional .ms / Z."""
    if not dt_str:
        return None
    s = str(dt_str).replace("T", " ").strip()
    if "." in s:
        s = s.split(".")[0]
    if s.endswith("Z"):
        s = s[:-1]
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return datetime.strptime(s, fmt).replace(tzinfo=IST)
        except ValueError:
            continue
    return None


def split_show_datetime(dt: str, fallback_date: str) -> Tuple[str, str]:
    """Returns (date_part, time_part) normalized to YYYY-MM-DD / HH:MM."""
    if not dt:
        return fallback_date, ""
    s = str(dt).replace("T", " ").strip()
    parts = s.split(" ")
    date_part = parts[0][:10] if parts and parts[0] else fallback_date
    time_part = parts[1][:5] if len(parts) >= 2 and parts[1] else ""
    return date_part, time_part

# =========================================================
# HTTP
# =========================================================

AUTH_TOKEN: Optional[str] = None

_cooldown_lock = threading.Lock()
_cooldown_until = 0.0
_cooldown_active = False


def init_token() -> None:
    global AUTH_TOKEN
    log("🔑 Fetching token once...")
    r = requests.get(TOKEN_URL, timeout=TIMEOUT)
    r.raise_for_status()
    AUTH_TOKEN = r.text.strip()
    log("✅ Token locked for this run")


def _trigger_cooldown() -> None:
    global _cooldown_until, _cooldown_active
    with _cooldown_lock:
        _cooldown_until = time.time() + GLOBAL_COOLDOWN_SEC
        if not _cooldown_active:
            log(f"🧊 GLOBAL COOLDOWN {GLOBAL_COOLDOWN_SEC}s")
            _cooldown_active = True


def _wait_if_cooldown() -> None:
    global _cooldown_active
    while True:
        with _cooldown_lock:
            remaining = _cooldown_until - time.time()
        if remaining <= 0:
            if _cooldown_active:
                log("✅ Cooldown ended → resume")
                _cooldown_active = False
            return
        time.sleep(min(1.0, remaining))


def random_ip() -> str:
    return ".".join(str(random.randint(0, 255)) for _ in range(4))


def random_user_agent() -> str:
    chrome = random.randint(120, 135)
    android = random.randint(6, 11)
    model = random.choice(["Pixel 4", "Nexus 5", "Moto G5", "Galaxy S7", "Redmi Note 8"])
    return (f"Mozilla/5.0 (Linux; Android {android}; {model}) "
            f"AppleWebKit/537.36 (KHTML, like Gecko) "
            f"Chrome/{chrome}.0.0.0 Mobile Safari/537.36")


def random_device_id() -> str:
    return "kwa-" + uuid.uuid4().hex[:16]


def safe_request(method: str, url: str, **kwargs) -> requests.Response:
    retries = MAX_RETRIES
    while True:
        _wait_if_cooldown()
        try:
            r = requests.request(method, url, timeout=TIMEOUT, **kwargs)
            if r.status_code == 429:
                _trigger_cooldown()
                if retries <= 0:
                    raise Exception("HTTP 429")
                retries -= 1
                continue
            if not r.ok:
                if r.status_code == 404:
                    r.raise_for_status()
                if retries <= 0:
                    r.raise_for_status()
                time.sleep(1.5)
                retries -= 1
                continue
            return r
        except (requests.ConnectionError, requests.Timeout):
            if retries <= 0:
                raise
            time.sleep(1.5)
            retries -= 1

# =========================================================
# FETCH
# =========================================================

def fetch_show_summary(movie_id: str, movie_name: str, show_id: str,
                       fallback_date: str) -> Dict[str, Any]:
    try:
        headers = {
            "accept": "application/json, text/plain, */*",
            "authorization": AUTH_TOKEN,
            "content-type": "application/json",
            "deviceid": random_device_id(),
            "origin": "https://web.khalti.com",
            "referer": "https://web.khalti.com",
            "user-agent": random_user_agent(),
            "x-forwarded-for": random_ip(),
        }
        payload = {"show_id": show_id, "new_layout": False}
        r = safe_request("POST", SHOWINFO_URL, headers=headers, json=payload)
        data = r.json()

        seat_data = data.get("new_seats") or []
        showinfo  = data.get("showinfo") or {}
        tickets   = showinfo.get("tickets") or []

        total = {"seats": 0, "sold": 0, "reserved": 0, "available": 0, "gross": 0}
        ticket_types: Dict[Any, Dict[str, int]] = {}

        for row in seat_data:
            for s in row.get("seats", []):
                if not s.get("is_active") or s.get("seat_status") == "Gap":
                    continue
                t = s.get("ticket_type")
                tt = ticket_types.setdefault(
                    t, {"price": 0, "seats": 0, "sold": 0, "reserved": 0, "available": 0}
                )
                tt["seats"] += 1
                if s.get("seat_status") == "Sold":
                    tt["sold"] += 1
                elif s.get("seat_status") == "Reserved":
                    tt["reserved"] += 1
                else:
                    tt["available"] += 1

        for t in tickets:
            level = t.get("price_level")
            price = round((t.get("price") or 0) / 100)
            if level in ticket_types:
                ticket_types[level]["price"] = price

        for tt in ticket_types.values():
            gross = tt["price"] * (tt["sold"] + tt["reserved"])
            total["seats"]     += tt["seats"]
            total["sold"]      += tt["sold"]
            total["reserved"]  += tt["reserved"]
            total["available"] += tt["available"]
            total["gross"]     += gross

        occ = round2(100 * (total["sold"] + total["reserved"]) / total["seats"]) if total["seats"] else 0

        show = showinfo.get("show", {}) or {}
        dt = show.get("datetime") or ""
        date_part, time_part = split_show_datetime(dt, fallback_date)

        theatre_full = f"{show.get('theatre_name')} - {show.get('auditorium_name')}"
        venue = show_id.split(":")[1] if ":" in show_id else show_id

        return {
            "movie_id": movie_id,
            "movie_name": movie_name,
            "show_id": show_id,
            "venue": venue,
            "theatre": theatre_full,
            "date": date_part,
            "time": time_part,
            "seats": total["seats"],
            "sold": total["sold"],
            "reserved": total["reserved"],
            "available": total["available"],
            "gross": total["gross"],
            "occupancy_percent": occ,
        }
    except Exception as e:
        return {
            "movie_id": movie_id,
            "movie_name": movie_name,
            "show_id": show_id,
            "venue": None,
            "theatre": None,
            "date": fallback_date,
            "time": None,
            "seats": 0, "sold": 0, "reserved": 0, "available": 0, "gross": 0,
            "occupancy_percent": 0,
            "error": str(e),
            "skipped": True,
        }


def fetch_movie_list() -> List[Dict[str, str]]:
    log("📥 Fetching movie list...")
    r = safe_request("GET", MOVIE_LIST_URL)
    data = r.json()
    movies = data.get("movies", [])
    log(f"🎬 Movies found: {len(movies)}")
    return [{"id": m.get("idx"), "name": m.get("name")}
            for m in movies if m.get("idx")]


def process_movie(movie_id: str, movie_name: str,
                  target_date: date, mode: str, cutoff_minutes: int
                  ) -> List[Dict[str, Any]]:
    log(f"\n🎥 Processing: {movie_name}")

    try:
        r = safe_request("GET", MOVIE_INFO_URL.format(movie_id=movie_id))
        movie_json = r.json()
    except requests.exceptions.HTTPError as e:
        if getattr(e.response, "status_code", None) == 404:
            log(f"⛔ Skipping {movie_name} → invalid movie_id")
            return []
        raise

    theatres = movie_json.get("theatres", []) or []
    now = datetime.now(IST)
    show_ids: List[str] = []

    for t in theatres:
        for s in t.get("shows", []) or []:
            dt_str = s.get("datetime")
            if not dt_str:
                continue
            show_dt = parse_show_datetime(dt_str)
            if not show_dt:
                continue

            if mode == "boxoffice":
                mins_left = (show_dt - now).total_seconds() / 60.0
                if not (0 <= mins_left <= cutoff_minutes):
                    continue
            else:  # advance
                if show_dt.date() != target_date:
                    continue

            sid = s.get("show_id")
            if sid:
                show_ids.append(sid)

    total = len(show_ids)
    label = f"within {cutoff_minutes}m" if mode == "boxoffice" else target_date.isoformat()
    log(f"🎯 {movie_name} → {total} shows ({label})")

    if total == 0:
        return []

    results: List[Dict[str, Any]] = []
    completed = 0
    lock = threading.Lock()
    fallback = target_date.isoformat()

    def wrapped(sid: str) -> Dict[str, Any]:
        nonlocal completed
        res = fetch_show_summary(movie_id, movie_name, sid, fallback)
        with lock:
            completed += 1
            log(f"📊 {movie_name} → {completed}/{total}")
        return res

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures = [pool.submit(wrapped, sid) for sid in show_ids]
        for f in as_completed(futures):
            results.append(f.result())

    return results


def build_summary_by_movie(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    movies: Dict[str, Dict[str, Any]] = {}

    for s in rows:
        mid = s["movie_id"]
        mname = s["movie_name"]
        venue = s.get("venue") or "Unknown"

        m = movies.setdefault(mid, {
            "movie_id": mid,
            "movie_name": mname,
            "total_shows": 0,
            "seats": 0, "sold": 0, "reserved": 0, "available": 0,
            "housefull": 0, "fastfilling": 0,
            "venues": {},
        })

        m["total_shows"] += 1
        m["seats"]     += s["seats"]
        m["sold"]      += s["sold"]
        m["reserved"]  += s["reserved"]
        m["available"] += s["available"]

        occ = s["occupancy_percent"]
        if occ >= 98:
            m["housefull"] += 1
        elif 50 <= occ < 98:
            m["fastfilling"] += 1

        v = m["venues"].setdefault(venue, {
            "venue": venue,
            "total_shows": 0,
            "seats": 0, "sold": 0, "reserved": 0, "available": 0,
            "housefull": 0, "fastfilling": 0,
        })
        v["total_shows"] += 1
        v["seats"]     += s["seats"]
        v["sold"]      += s["sold"]
        v["reserved"]  += s["reserved"]
        v["available"] += s["available"]

        if occ >= 98:
            v["housefull"] += 1
        elif 50 <= occ < 98:
            v["fastfilling"] += 1

    out = []
    for m in movies.values():
        m["venues"] = sorted(m["venues"].values(), key=lambda x: x["venue"])
        out.append(m)
    return out

# =========================================================
# FETCH + SAVE  (never deletes — only adds/updates)
# =========================================================

def fetch_and_save(target_date: date, mode: str, cutoff_minutes: int,
                   bo_dir: Path, adv_dir: Path) -> Tuple[int, int, int]:
    target_iso = target_date.isoformat()
    base_dir = bo_dir if mode == "boxoffice" else adv_dir
    year_dir = base_dir / target_date.strftime("%Y")   # target-date year (not today's)
    year_dir.mkdir(parents=True, exist_ok=True)

    detail_file  = year_dir / f"{target_iso}_Detailed.json"
    summary_file = year_dir / f"{target_iso}_Summary.json"

    # --- load existing (NEVER deleted) ---
    existing: List[Dict[str, Any]] = []
    if detail_file.exists():
        try:
            existing = json.loads(detail_file.read_text(encoding="utf-8")).get("shows", []) or []
            log(f"📁 Loaded existing DB: {len(existing)} shows")
        except Exception as e:
            log(f"⚠ Existing DB unreadable ({e}) → fresh start")

    # --- fetch ---
    init_token()
    movies = fetch_movie_list()

    new_rows: List[Dict[str, Any]] = []
    for m in movies:
        new_rows.extend(process_movie(m["id"], m["name"],
                                      target_date, mode, cutoff_minutes))

    log(f"\n🆕 Newly fetched this run: {len(new_rows)}")

    # --- merge by show_id (add/update ONLY — no filtering) ---
    merged: Dict[str, Dict[str, Any]] = {
        s["show_id"]: s for s in existing if s.get("show_id")
    }
    for s in new_rows:
        sid = s.get("show_id")
        if not sid:
            continue
        prev = merged.get(sid)
        # protection: don't overwrite good snapshot with an error stub
        if s.get("skipped") and prev and not prev.get("skipped"):
            continue
        merged[sid] = s

    all_rows = list(merged.values())   # ← NO date filter, NO deletions

    if len(all_rows) < len(existing):
        log(f"⚠ shows decreased: {len(existing)} → {len(all_rows)} (investigate)")

    # --- write ---
    timestamp = datetime.now(IST).strftime("%I:%M %p, %d %B %Y")
    atomic_dump(detail_file, {
        "date": target_iso,
        "mode": mode,
        "lastUpdated": timestamp,
        "shows": all_rows,
    })
    atomic_dump(summary_file, build_summary_by_movie(all_rows))

    print("\n================================================")
    print(f"Mode       : {mode}")
    print(f"Target     : {target_iso}")
    print(f"New shows  : {len(new_rows)}")
    print(f"Total      : {len(all_rows)}")
    print(f"Summary    → {summary_file}")
    print(f"Detailed   → {detail_file}")
    print("================================================\n")

    return len(new_rows), len(all_rows), len(existing)

# =========================================================
# AGGREGATION
# =========================================================

def discover_files(base_dir: Path, start: Optional[date], end: Optional[date]) -> List[Path]:
    if not base_dir.exists():
        return []
    out: List[Path] = []
    for p in sorted(base_dir.glob("*/*_Detailed.json")):
        ds = p.name[:10]
        try:
            d = datetime.strptime(ds, "%Y-%m-%d").date()
        except Exception:
            continue
        if start and d < start:
            continue
        if end and d > end:
            continue
        out.append(p)
    return out


def load_json_sync(path: Path) -> Optional[Dict[str, Any]]:
    try:
        with path.open("r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        print(f"[read error] {path} → {e}")
        return None


async def load_many(paths: List[Path], concurrency: int
                    ) -> List[Optional[Dict[str, Any]]]:
    sem = asyncio.Semaphore(concurrency)

    async def worker(p: Path):
        async with sem:
            return await asyncio.to_thread(load_json_sync, p)

    return await asyncio.gather(*(worker(p) for p in paths))


def normalize_show(raw: Dict[str, Any], fallback_date: str) -> Dict[str, Any]:
    d = str(raw.get("date") or "").strip()
    d = d[:10] if len(d) >= 10 and d[4] == "-" else fallback_date
    return {
        "movie_id":   str(raw.get("movie_id", "")).strip(),
        "movie_name": str(raw.get("movie_name", "")).strip(),
        "show_id":    str(raw.get("show_id", "")).strip(),
        "venue":      str(raw.get("venue", "")).strip(),
        "theatre":    str(raw.get("theatre", "")).strip(),
        "date":       d,
        "seats":      to_int(raw.get("seats")),
        "sold":       to_int(raw.get("sold")),
        "reserved":   to_int(raw.get("reserved")),
        "available":  to_int(raw.get("available")),
        "gross":      to_int(raw.get("gross")),
    }


def aggregate(payloads: List[Dict[str, Any]]) -> Tuple[
    Dict[str, Any], Dict[str, Any], Dict[str, Any], Dict[str, Any]
]:
    seen: Set[Tuple[str, str, str]] = set()
    movies: Dict[str, Dict[str, Any]] = {}
    source_dates: List[str] = []
    daily: Dict[str, Dict[str, Any]] = {}
    today_iso = datetime.now(IST).date().isoformat()

    for payload in payloads:
        if not 
