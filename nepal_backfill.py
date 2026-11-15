# nepal_backfill.py
# Backfill Nepal boxoffice + advance from filmynewsnetwork.com
# Full-replace per date when: file missing OR sum(gross)==0 OR shows empty
# Range: START_DATE .. END_DATE (env overrides supported). Parallel fetches.

import json
import os
import time
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone, date as ddate
from zoneinfo import ZoneInfo

#########################################
# CONFIG
#########################################

IST = ZoneInfo("Asia/Kolkata")

def _parse_date(s):
    return datetime.strptime(s, "%Y-%m-%d").date()

_env_start = os.getenv("START_DATE", "").strip()
_env_end   = os.getenv("END_DATE", "").strip()

START_DATE = _parse_date(_env_start) if _env_start else ddate(2026, 1, 1)
END_DATE   = _parse_date(_env_end)   if _env_end   else datetime.now(IST).date()

BASE_BO   = "https://filmynewsnetwork.com/api/nepal-boxoffice?date={ymd}"
BASE_ADV  = "https://filmynewsnetwork.com/api/nepal-advance?date={ymd}"

OUT_BO_ROOT  = "Nepal Boxoffice"
OUT_ADV_ROOT = "Nepal Advance"

MAX_WORKERS = 10
TIMEOUT     = 30
MAX_RETRIES = 4

#########################################
# LOGGER
#########################################

def log(msg):
    ts = datetime.now(IST).strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)

#########################################
# ATOMIC JSON WRITE
#########################################

def atomic_dump(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)

#########################################
# SAFE REQUEST
#########################################

def safe_get(url):
    last_err = None
    for attempt in range(MAX_RETRIES):
        try:
            r = requests.get(url, timeout=TIMEOUT, headers={
                "accept": "application/json",
                "user-agent": "Mozilla/5.0 (backfill)",
            })
            if r.status_code == 429 or 500 <= r.status_code < 600:
                last_err = f"HTTP {r.status_code}"
                time.sleep(2 * (attempt + 1))
                continue
            r.raise_for_status()
            return r.json()
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as e:
            last_err = str(e)
            time.sleep(2 * (attempt + 1))
    raise Exception(f"GET failed: {url} → {last_err}")

#########################################
# ROW MAPPING  (FilmyNews → your schema)
#########################################

def parse_show_dt(show_date_iso):
    """
    '2026-11-14T07:30:00+05:45' → IST datetime
    Falls back to NPT (+05:45) if tz missing.
    """
    try:
        dt = datetime.fromisoformat(show_date_iso)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone(timedelta(hours=5, minutes=45)))
        return dt.astimezone(IST)
    except Exception:
        return None

def map_row(src):
    dt = parse_show_dt(src.get("show_date") or "")
    if dt:
        date_str = dt.strftime("%Y-%m-%d")
        time_str = dt.strftime("%H:%M")
    else:
        date_str = ""
        time_str = ""

    seats    = int(src.get("seats") or 0)
    sold     = int(src.get("sold") or 0)
    reserved = int(src.get("reserved") or 0)
    avail    = int(src.get("available") or 0)
    gross    = int(src.get("gross") or 0)

    occ = src.get("occupancy_percent")
    if occ is None:
        occ = round(100 * (sold + reserved) / seats, 2) if seats else 0

    return {
        "movie_id": src.get("movie_id"),
        "movie_name": src.get("movie_name"),
        "show_id": src.get("show_id"),
        "venue": src.get("venue"),
        "theatre": src.get("theatre"),
        "date": date_str,
        "time": time_str,
        "seats": seats,
        "sold": sold,
        "reserved": reserved,
        "available": avail,
        "gross": gross,
        "occupancy_percent": occ,
    }

#########################################
# SUMMARY BUILDER (identical output to your scripts)
#########################################

def build_summary_by_movie(all_rows):
    movies = {}
    for s in all_rows:
        mid   = s["movie_id"]
        name  = s["movie_name"]
        venue = s.get("venue") or "Unknown"

        movies.setdefault(mid, {
            "movie_id": mid, "movie_name": name,
            "total_shows": 0, "seats": 0, "sold": 0,
            "reserved": 0, "available": 0,
            "housefull": 0, "fastfilling": 0, "venues": {},
        })
        m = movies[mid]
        m["total_shows"] += 1
        m["seats"]     += s["seats"]
        m["sold"]      += s["sold"]
        m["reserved"]  += s["reserved"]
        m["available"] += s["available"]

        occ = s["occupancy_percent"]
        if occ >= 98:      m["housefull"]   += 1
        elif occ >= 50:    m["fastfilling"] += 1

        m["venues"].setdefault(venue, {
            "venue": venue, "total_shows": 0, "seats": 0,
            "sold": 0, "reserved": 0, "available": 0,
            "housefull": 0, "fastfilling": 0,
        })
        v = m["venues"][venue]
        v["total_shows"] += 1
        v["seats"]     += s["seats"]
        v["sold"]      += s["sold"]
        v["reserved"]  += s["reserved"]
        v["available"] += s["available"]
        if occ >= 98:     v["housefull"]   += 1
        elif occ >= 50:   v["fastfilling"] += 1

    final = []
    for mv in movies.values():
        mv["venues"] = sorted(mv["venues"].values(), key=lambda x: x["venue"])
        final.append(mv)
    return final

#########################################
# FILE CHECK
#########################################

def needs_backfill(path):
    """True if file missing / unparseable / shows empty / sum(gross)==0."""
    if not os.path.exists(path):
        return True, "missing"
    try:
        data = json.load(open(path, "r", encoding="utf-8"))
    except Exception:
        return True, "unparseable"
    shows = data.get("shows") if isinstance(data, dict) else None
    if not shows:
        return True, "empty shows"
    total_gross = sum(int(s.get("gross") or 0) for s in shows)
    if total_gross == 0:
        return True, "zero gross"
    return False, "ok"

#########################################
# PROCESS ONE (mode, date)
#########################################

def process_one(mode, d: ddate):
    year = d.strftime("%Y")
    dstr = d.strftime("%Y-%m-%d")       # our file convention
    ymd  = d.strftime("%Y%m%d")         # endpoint convention

    if mode == "boxoffice":
        out_dir    = os.path.join(OUT_BO_ROOT, year)
        detail_fp  = os.path.join(out_dir, f"{dstr}_Detailed.json")
        summary_fp = os.path.join(out_dir, f"{dstr}_Summary.json")
        url        = BASE_BO.format(ymd=ymd)
    else:
        out_dir    = os.path.join(OUT_ADV_ROOT, year)
        detail_fp  = os.path.join(out_dir, f"{dstr}_Detailed.json")
        summary_fp = os.path.join(out_dir, f"{dstr}_Summary.json")
        url        = BASE_ADV.format(ymd=ymd)

    need, reason = needs_backfill(detail_fp)
    if not need:
        return (mode, dstr, "skip", reason)

    try:
        payload = safe_get(url)
    except Exception as e:
        return (mode, dstr, "error", str(e))

    raw_shows = payload.get("shows") or []
    rows = [map_row(s) for s in raw_shows if s.get("show_id")]

    os.makedirs(out_dir, exist_ok=True)

    timestamp = datetime.now(IST).strftime("%I:%M %p, %d %B %Y")
    atomic_dump(detail_fp, {
        "date": dstr,
        "lastUpdated": timestamp,
        "shows": rows,
    })
    atomic_dump(summary_fp, build_summary_by_movie(rows))

    return (mode, dstr, "done", f"{len(rows)} shows (was {reason})")

#########################################
# MAIN
#########################################

def main():
    if END_DATE < START_DATE:
        log(f"⚠ END_DATE {END_DATE} < START_DATE {START_DATE} — nothing to do")
        return

    dates = []
    cur = START_DATE
    while cur <= END_DATE:
        dates.append(cur)
        cur += timedelta(days=1)

    log(f"📅 Range: {START_DATE} → {END_DATE}  ({len(dates)} days)")
    log(f"🎯 Modes: boxoffice + advance")
    log(f"🧵 Workers: {MAX_WORKERS}\n")

    jobs = [(m, d) for d in dates for m in ("boxoffice", "advance")]

    done = skipped = errored = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futs = {pool.submit(process_one, m, d): (m, d) for m, d in jobs}
        for f in as_completed(futs):
            mode, dstr, status, info = f.result()
            tag = "✅" if status == "done" else ("⏭" if status == "skip" else "❌")
            log(f"{tag} {mode:9s} {dstr} → {status} | {info}")
            if status == "done":   done += 1
            elif status == "skip": skipped += 1
            else:                  errored += 1

    print("\n================================================")
    print(f"✅ Backfilled : {done}")
    print(f"⏭  Skipped    : {skipped}")
    print(f"❌ Errors     : {errored}")
    print("================================================\n")

if __name__ == "__main__":
    main()
