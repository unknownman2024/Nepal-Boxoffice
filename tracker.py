import argparse
import json
import os
import random
import threading
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

#########################################
# CONFIG
#########################################

MOVIE_LIST_URL = "https://khalti.com/api/v5/movie-info/home/"
MOVIE_INFO_URL = "https://khalti.com/api/v5/movie-info/{movie_id}/"
SHOWINFO_URL   = "https://khalti.com/api/v5/movie-info/get-show-info/"

IST = ZoneInfo("Asia/Kolkata")
NPT = ZoneInfo("Asia/Kathmandu")

CUT_OFF_MINUTES  = 200
BOXOFFICE_ROOT   = "Nepal Boxoffice"
ADVANCE_ROOT     = "Nepal Advance"

MAX_WORKERS         = 10
MAX_RETRIES         = 5
TIMEOUT             = 15
GLOBAL_COOLDOWN_SEC = 6

#########################################
# ATOMIC JSON WRITE
#########################################

def atomic_dump(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)

#########################################
# LOGGER
#########################################

def log(msg):
    ts = datetime.now(IST).strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)

#########################################
# GLOBAL 429 COOLDOWN
#########################################

cooldown_lock = threading.Lock()
cooldown_until = 0.0
cooldown_active = False

def trigger_global_cooldown():
    global cooldown_until, cooldown_active
    with cooldown_lock:
        cooldown_until = time.time() + GLOBAL_COOLDOWN_SEC
        if not cooldown_active:
            log(f"GLOBAL COOLDOWN for {GLOBAL_COOLDOWN_SEC}s")
            cooldown_active = True

def wait_if_global_cooldown():
    global cooldown_active
    while True:
        with cooldown_lock:
            remaining = cooldown_until - time.time()
        if remaining <= 0:
            if cooldown_active:
                log("Cooldown ended -> resume")
                cooldown_active = False
            return
        time.sleep(min(1.0, remaining))

#########################################
# RANDOM HELPERS
#########################################

def random_ip():
    return ".".join(str(random.randint(1, 254)) for _ in range(4))

def random_user_agent():
    chrome = random.randint(120, 135)
    android = random.randint(8, 14)
    model = random.choice(["Pixel 7", "Pixel 8", "Moto G5", "Galaxy S22", "Redmi Note 12"])
    return (
        f"Mozilla/5.0 (Linux; Android {android}; {model}) "
        f"AppleWebKit/537.36 (KHTML, like Gecko) "
        f"Chrome/{chrome}.0.0.0 Mobile Safari/537.36"
    )

def random_device_id():
    return "kwa-" + uuid.uuid4().hex[:16]

#########################################
# SAFE HTTP REQUEST
#########################################

def safe_request_json(method, url, headers=None, payload=None):
    retries = MAX_RETRIES
    body_bytes = json.dumps(payload).encode("utf-8") if payload is not None else None

    while True:
        wait_if_global_cooldown()
        req_headers = {
            "Accept": "application/json, text/plain, */*",
            "User-Agent": random_user_agent(),
            "X-Forwarded-For": random_ip(),
            "deviceid": random_device_id(),
            "Origin": "https://movies.khalti.com",
            "Referer": "https://movies.khalti.com/",
        }
        if headers:
            req_headers.update(headers)
        if body_bytes is not None:
            req_headers["Content-Type"] = "application/json"

        req = urllib.request.Request(url, data=body_bytes, headers=req_headers, method=method)

        try:
            with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
                raw = resp.read().decode("utf-8")
                return json.loads(raw)

        except urllib.error.HTTPError as e:
            if e.code == 404:
                raise RuntimeError(f"404 on {url}") from e   # don't retry 404
            if e.code == 429:
                trigger_global_cooldown()
                if retries <= 0:
                    raise RuntimeError("HTTP 429 Too Many Requests") from e
                retries -= 1
                continue
            if retries <= 0:
                raise RuntimeError(f"HTTP {e.code} on {url}") from e
            time.sleep(1.5)
            retries -= 1

        except json.JSONDecodeError as e:
            if retries <= 0:
                raise RuntimeError(f"Invalid JSON from {url}: {e}") from e
            time.sleep(0.5)
            retries -= 1

        except (urllib.error.URLError, TimeoutError) as e:
            if retries <= 0:
                raise RuntimeError(f"Request failed on {url}: {e}") from e
            time.sleep(1.0)
            retries -= 1

#########################################
# TIME PARSING + FILTER
#########################################

def parse_show_datetime(dt_str):
    """Khalti returns Nepal Time: '2026-12-09 19:00:00'"""
    try:
        return datetime.strptime(dt_str.strip(), "%Y-%m-%d %H:%M:%S").replace(tzinfo=NPT)
    except Exception:
        return None

def should_include_show(dt_str, target_date, cutoff_minutes):
    """
    Always require date == target_date.
    If cutoff_minutes > 0  -> boxoffice window (0 <= mins_left <= cutoff).
    If cutoff_minutes <= 0 -> advance mode (all shows on that date).
    """
    st = parse_show_datetime(dt_str)
    if not st:
        return False
    if target_date and st.strftime("%Y-%m-%d") != target_date:
        return False
    if cutoff_minutes <= 0:
        return True
    mins_left = int((st - datetime.now(NPT)).total_seconds() / 60)
    return 0 <= mins_left <= cutoff_minutes

#########################################
# PRICE LEVEL RESOLVER
#########################################

def resolve_price(seat, price_map, default_price):
    k1 = str(seat.get("section_label") or "").strip().lower()
    k2 = str(seat.get("ticket_type") or "").strip().lower()
    if k1 and k1 in price_map:
        return price_map[k1]
    if k2 and k2 in price_map:
        return price_map[k2]
    for lvl, price in price_map.items():
        if (k1 and (k1 in lvl or lvl in k1)) or (k2 and (k2 in lvl or lvl in k2)):
            return price
    return default_price

#########################################
# FETCH SINGLE SHOW SUMMARY
#########################################

def fetch_show_summary(movie_id, movie_name, show_meta, fallback_date):
    show_id = show_meta["show_id"]

    try:
        data = safe_request_json("POST", SHOWINFO_URL, payload={"show_id": show_id})

        seat_data = data.get("new_seats") or data.get("seats") or []
        showinfo  = data.get("showinfo") or {}
        tickets   = showinfo.get("tickets") or []

        price_map = {}
        default_price = 0
        for t in tickets:
            npr = round((t.get("price") or 0) / 100)
            if npr > 0:
                if default_price == 0:
                    default_price = npr
                lvl = str(t.get("price_level") or "").strip().lower()
                if lvl:
                    price_map[lvl] = npr

        total_seats = sold_seats = reserved_seats = available_seats = gross_total = 0

        for row in seat_data:
            for s in row.get("seats", []):
                status = str(s.get("seat_status") or "").strip()
                status_low = status.lower()
                if not s.get("is_active", True) or status_low in ("gap", ""):
                    continue

                price = resolve_price(s, price_map, default_price)
                total_seats += 1

                if status_low in ("normal", "available"):
                    available_seats += 1
                elif status_low in ("sold", "booked"):
                    sold_seats += 1
                    gross_total += price
                else:
                    reserved_seats += 1
                    gross_total += price

        occ = round(100 * (sold_seats + reserved_seats) / total_seats, 2) if total_seats else 0

        show = showinfo.get("show") or {}
        dt = show.get("datetime") or show_meta.get("datetime") or ""
        if "T" in dt:
            date_part, time_part = dt.split("T")[0], dt.split("T")[1][:5]
        elif " " in dt:
            date_part, time_part = dt.split(" ")[0], dt.split(" ")[1][:5]
        else:
            date_part, time_part = fallback_date, ""

        theatre_name = show.get("theatre_name") or show_meta.get("theatre_name") or "Unknown"
        audi_name    = show.get("auditorium_name") or show_meta.get("auditorium_name") or "AUDI 1"
        theatre_full = f"{theatre_name} - {audi_name}"
        venue        = show_id.split(":")[1] if ":" in show_id else show_id

        return {
            "movie_id": movie_id,
            "movie_name": movie_name,
            "show_id": show_id,
            "venue": venue,
            "theatre": theatre_full,
            "date": date_part,
            "time": time_part,
            "seats": total_seats,
            "sold": sold_seats,
            "reserved": reserved_seats,
            "available": available_seats,
            "gross": gross_total,
            "occupancy_percent": occ,
        }

    except Exception as e:
        return {
            "movie_id": movie_id,
            "movie_name": movie_name,
            "show_id": show_id,
            "venue": show_id.split(":")[1] if ":" in show_id else None,
            "theatre": None,
            "date": fallback_date,
            "time": None,
            "seats": 0,
            "sold": 0,
            "reserved": 0,
            "available": 0,
            "gross": 0,
            "occupancy_percent": 0,
            "error": str(e),
            "skipped": True,
        }

#########################################
# FETCH MOVIE LIST
#########################################

def fetch_movie_list():
    log("Fetching live movie list from Khalti...")
    data = safe_request_json("GET", MOVIE_LIST_URL)
    movies = data.get("movies", [])
    log(f"Movies found: {len(movies)}")
    return [{"id": m.get("idx"), "name": m.get("name")} for m in movies if m.get("idx")]

#########################################
# PROCESS ONE MOVIE
#########################################

def process_single_movie(movie_id, movie_name, target_date, cutoff_minutes):
    log(f"Processing: {movie_name}")
    movie_json = safe_request_json("GET", MOVIE_INFO_URL.format(movie_id=movie_id))
    theatres = movie_json.get("theatres", [])
    show_jobs = []

    for t in theatres:
        t_name = t.get("name", "")
        for s in t.get("shows", []):
            dt = s.get("datetime")
            if not dt or not s.get("show_id"):
                continue
            if should_include_show(dt, target_date, cutoff_minutes):
                show_jobs.append({
                    "show_id": s.get("show_id"),
                    "datetime": dt,
                    "theatre_name": t_name,
                    "auditorium_name": s.get("auditorium_name", ""),
                })

    total_shows = len(show_jobs)
    window_label = f"within {cutoff_minutes} mins" if cutoff_minutes > 0 else f"all shows on {target_date}"
    log(f"  {movie_name} -> {total_shows} shows ({window_label})")

    if total_shows == 0:
        return []

    results = []
    completed = 0
    lock = threading.Lock()

    def wrapped(job):
        nonlocal completed
        res = fetch_show_summary(movie_id, movie_name, job, target_date)
        with lock:
            completed += 1
            if completed % 10 == 0 or completed == total_shows:
                log(f"  {movie_name} -> {completed}/{total_shows}")
        return res

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        jobs = [pool.submit(wrapped, job) for job in show_jobs]
        for j in as_completed(jobs):
            results.append(j.result())

    return results

#########################################
# SUMMARY BUILDER
#########################################

def build_summary_by_movie(all_rows):
    movies = {}

    for s in all_rows:
        if s.get("skipped") and s.get("seats", 0) == 0:
            continue
        mid   = s["movie_id"]
        mname = s["movie_name"]
        venue = s.get("venue") or "Unknown"

        if mid not in movies:
            movies[mid] = {
                "movie_id": mid, "movie_name": mname,
                "total_shows": 0, "seats": 0, "sold": 0, "reserved": 0,
                "available": 0, "housefull": 0, "fastfilling": 0, "venues": {},
            }

        m = movies[mid]
        m["total_shows"] += 1
        m["seats"] += s["seats"]; m["sold"] += s["sold"]
        m["reserved"] += s["reserved"]; m["available"] += s["available"]

        occ = s["occupancy_percent"]
        if occ >= 98:  m["housefull"] += 1
        elif 50 <= occ < 98: m["fastfilling"] += 1

        if venue not in m["venues"]:
            m["venues"][venue] = {
                "venue": venue, "total_shows": 0, "seats": 0, "sold": 0,
                "reserved": 0, "available": 0, "housefull": 0, "fastfilling": 0,
            }
        v = m["venues"][venue]
        v["total_shows"] += 1
        v["seats"] += s["seats"]; v["sold"] += s["sold"]
        v["reserved"] += s["reserved"]; v["available"] += s["available"]
        if occ >= 98: v["housefull"] += 1
        elif 50 <= occ < 98: v["fastfilling"] += 1

    final_movies = []
    for mv in movies.values():
        mv["venues"] = sorted(mv["venues"].values(), key=lambda x: x["venue"])
        final_movies.append(mv)
    return final_movies

#########################################
# SAVE & MERGE
#########################################

def merge_and_save_for_date(target_date, new_rows, out_root, mode):
    year = target_date[:4]
    out_dir = os.path.join(out_root, year)
    os.makedirs(out_dir, exist_ok=True)

    summary_file = os.path.join(out_dir, f"{target_date}_Summary.json")
    detail_file  = os.path.join(out_dir, f"{target_date}_Detailed.json")

    existing_rows = []
    if os.path.exists(detail_file):
        try:
            with open(detail_file, "r", encoding="utf-8") as f:
                existing_rows = json.load(f).get("shows", [])
            log(f"Loaded existing DB ({target_date}): {len(existing_rows)} shows")
        except Exception:
            log(f"Warning: {detail_file} corrupted, starting fresh")

    data_map = {s["show_id"]: s for s in existing_rows if s.get("show_id")}
    for s in new_rows:
        sid = s.get("show_id")
        if not sid:
            continue
        if s.get("skipped") and sid in data_map:
            continue
        data_map[sid] = s

    all_rows = list(data_map.values())
    all_rows.sort(key=lambda x: (x.get("movie_name") or "", x.get("time") or "", x.get("theatre") or ""))

    movies_summary = build_summary_by_movie(all_rows)
    timestamp = datetime.now(IST).strftime("%I:%M %p, %d %B %Y")

    atomic_dump(detail_file, {
        "date": target_date,
        "mode": mode,
        "lastUpdated": timestamp,
        "shows": all_rows,
    })
    atomic_dump(summary_file, movies_summary)

    return summary_file, detail_file, len(movies_summary), len(all_rows)

#########################################
# MODE -> (target_date, cutoff, out_root)
#########################################

def resolve_mode(mode, date_arg):
    if mode == "boxoffice":
        target_date = date_arg or datetime.now(IST).strftime("%Y-%m-%d")
        return target_date, CUT_OFF_MINUTES, BOXOFFICE_ROOT
    else:  # advance
        target_date = date_arg or (datetime.now(IST) + timedelta(days=1)).strftime("%Y-%m-%d")
        return target_date, 0, ADVANCE_ROOT

#########################################
# MAIN
#########################################

def main():
    parser = argparse.ArgumentParser(
        description="Nepal Khalti Box-Office + Advance Tracker (unified)"
    )
    parser.add_argument("--mode", choices=["boxoffice", "advance"], default="boxoffice")
    parser.add_argument("--date", type=str, default=None,
                        help="YYYY-MM-DD (boxoffice: default today | advance: default tomorrow)")
    parser.add_argument("--cutoff", type=int, default=None,
                        help="Override cutoff minutes (boxoffice mode only)")
    parser.add_argument("--movie", type=str, default="",
                        help="Optional movie title substring filter")
    args = parser.parse_args()

    target_date, cutoff, out_root = resolve_mode(args.mode, args.date)
    if args.cutoff is not None and args.mode == "boxoffice":
        cutoff = args.cutoff

    print("\n=== Nepal Khalti Tracker ===")
    print(f"Mode    : {args.mode.upper()}")
    print(f"Date    : {target_date}")
    print(f"Cutoff  : {cutoff if cutoff > 0 else 'OFF (all shows on date)'}")
    print(f"Folder  : {out_root}/{target_date[:4]}/")
    print("============================\n")

    movie_list = fetch_movie_list()
    if args.movie:
        q = args.movie.lower()
        movie_list = [m for m in movie_list
                      if q in (m["name"] or "").lower() or q == (m["id"] or "").lower()]

    new_rows = []
    for m in movie_list:
        try:
            rows = process_single_movie(m["id"], m["name"], target_date, cutoff)
            new_rows.extend(rows)
        except Exception as e:
            log(f"Skipping movie {m['name']}: {e}")

    log(f"Newly fetched this run: {len(new_rows)}")

    s_file, d_file, m_cnt, s_cnt = merge_and_save_for_date(target_date, new_rows, out_root, args.mode)

    print("\n================================================")
    print(f"Mode                 : {args.mode.upper()}")
    print(f"Movies Covered       : {m_cnt}")
    print(f"Lifetime Shows Saved : {s_cnt}")
    print(f"Newly Fetched Run    : {len(new_rows)}")
    print(f"Summary  -> {s_file}")
    print(f"Detailed -> {d_file}")
    print("================================================\n")


if __name__ == "__main__":
    main()
