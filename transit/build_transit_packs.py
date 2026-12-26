#!/usr/bin/env python3
"""FindMap transit schedules: GTFS feeds -> compact packs for the app.

Run weekly by .github/workflows/transit-schedules.yml in the public
FindMaps-maps repo (or by hand on a Mac).

What it does:
1. Reads the Mobility Database catalog (https://files.mobilitydatabase.org/feeds_v2.csv)
   and keeps the active GTFS schedule feeds for the chosen countries (every
   country by default; US states can be picked with --states).
2. Downloads each feed (MobilityData's stable "latest" copy), and turns it into
   a small "pack" the iPhone can route on: stops, lines, the timetables (trips
   that share the same stops and the same running times are stored once), the
   service calendar and simplified line shapes.
3. Uploads changed packs to GitHub releases on the public FindMaps-maps
   repo (one release per country: transit-us, transit-fr…; --storage github,
   the default) or to Supabase Storage (bucket "transit", --storage supabase),
   and updates the public.transit_feeds index on Supabase that the app reads
   to find the feeds for a trip. With GitHub storage, packs still on
   Supabase are moved to GitHub (and deleted from Supabase) as it goes.

Only the Python standard library is used.

Environment:
  SUPABASE_URL         https://<project>.supabase.co
  SUPABASE_SECRET_KEY  sb_secret_... (or the legacy service_role key). Never put
                       this key in the app.
  GITHUB_TOKEN         token that can upload releases to GITHUB_REPOSITORY
  GITHUB_REPOSITORY    owner/repo for the packs (nyck1111/FindMaps-maps)

Examples:
  python3 build_transit_packs.py                         # every country
  python3 build_transit_packs.py --countries US,CA,MX
  python3 build_transit_packs.py --countries US --states "California,Arizona"
  python3 build_transit_packs.py --shard 3/8             # one eighth (the GitHub job)
  python3 build_transit_packs.py --local feed.zip --out /tmp/packs --today 20141201
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import io
import json
import math
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
import zlib
from collections import defaultdict

CATALOG_URL = os.environ.get("TRANSIT_CATALOG_URL", "https://files.mobilitydatabase.org/feeds_v2.csv")
BUCKET = "transit"
PACK_VERSION = 1
# Days of service kept in a pack (from yesterday on). The pipeline runs
# weekly, so 60 days leaves plenty of room.
WINDOW_DAYS = 60
# The phone routes on up to 200 MB of packs at once: a bigger single pack
# is a nationwide feed that has to be split by region first.
MAX_PACK_BYTES = 45 * 1024 * 1024
# Feeds bigger than this are whole countries (the UK's BODS feed is
# gigabytes): reading one ran the GitHub runner out of memory and the job
# was killed. They're skipped before being read, to be split by region.
MAX_FEED_ZIP_BYTES = 200 * 1024 * 1024
MAX_FEED_UNZIPPED_BYTES = 1200 * 1024 * 1024


class FeedTooBig(Exception):
    """A nationwide feed too big to read here (skipped, the rest go on)."""
USER_AGENT = "FindMap-transit-pipeline/1.0"

csv.field_size_limit(1 << 30)


def log(*parts):
    print(*parts, flush=True)


# ---------------------------------------------------------------- catalog

def shard_of(feed_id: str, count: int) -> int:
    """Which of `count` parallel jobs handles this feed (stable)."""
    return int(hashlib.sha256(feed_id.encode()).hexdigest()[:8], 16) % count


def read_catalog(states: list[str] | None, skip: set[str], config: dict | None = None,
                 countries: set[str] | None = None, shard: tuple[int, int] | None = None) -> list[dict]:
    """Active GTFS schedule feeds in these countries (None = all) and, for
    the US, these states (None = all states), in this shard (None = all)."""
    log("Reading the Mobility Database catalog…")
    data = http_get(CATALOG_URL, timeout=120)
    rows = list(csv.DictReader(io.StringIO(data.decode("utf-8-sig"))))

    def col(row, *names):
        # Column names have changed between catalog versions ("urls.latest",
        # "latest"…): take the first that exists.
        for name in names:
            if name in row and row[name] not in (None, ""):
                return row[name].strip()
        return ""

    wanted = {s.strip().lower() for s in states} if states else None
    feeds = []
    for row in rows:
        if col(row, "data_type") != "gtfs":
            continue
        country = col(row, "location.country_code", "country_code").upper()
        if not country:
            continue
        if countries is not None and country not in countries:
            continue
        status = col(row, "status").lower()
        if status not in ("", "active"):
            continue
        if col(row, "redirect.id", "redirect"):
            continue   # replaced by another feed
        subdivision = col(row, "location.subdivision_name", "subdivision_name")
        if wanted is not None and country == "US" and subdivision.lower() not in wanted:
            continue
        # The index's "state" column: the US state as before ("California"),
        # elsewhere the country and region ("FR: Île-de-France").
        state = subdivision if country == "US" else (f"{country}: {subdivision}" if subdivision else country)
        feed_id = col(row, "id")
        if not feed_id or feed_id in skip:
            continue
        if shard and shard_of(feed_id, shard[1]) != shard[0]:
            continue
        # Where to download it, best first: a URL set in feeds-config.json,
        # MobilityData's copy ("latest"), then the agency's own address.
        # (Some agency servers refuse MobilityData's copy or scripts; one
        # that answers is enough.)
        config = config or {}
        urls = []
        override = (config.get("urls") or {}).get(feed_id)
        if override:
            urls.append(override)
        latest = col(row, "urls.latest", "latest")
        if latest:
            urls.append(latest)
        auth = col(row, "urls.authentication_type", "authentication_type")
        direct = col(row, "urls.direct_download", "direct_download")
        key_env = (config.get("keys") or {}).get(feed_id)
        if direct:
            if auth in ("", "0"):
                urls.append(direct)
            elif key_env and os.environ.get(key_env):
                # API key feeds (511 SF Bay and others): the key comes from a
                # GitHub secret named in feeds-config.json "keys".
                param = col(row, "urls.api_key_parameter_name", "api_key_parameter_name") or "api_key"
                key = os.environ[key_env]
                if auth == "1":
                    joiner = "&" if "?" in direct else "?"
                    urls.append(direct + joiner + urllib.parse.urlencode({param: key}))
                else:
                    urls.append({"url": direct, "headers": {param: key}})
        feeds.append({
            "id": feed_id,
            "provider": col(row, "provider")[:200],
            "name": col(row, "name")[:200],
            "state": state,
            "country": country,
            "municipality": col(row, "location.municipality", "municipality")[:100],
            "urls": urls,
            "auth": auth,
            "agency_url": direct,
            "info": col(row, "urls.authentication_info", "authentication_info"),
        })
    log(f"{len(feeds)} feeds to check.")
    return feeds


# ---------------------------------------------------------------- GTFS

def gtfs_time(text: str) -> int | None:
    text = (text or "").strip()
    if not text:
        return None
    parts = text.split(":")
    if len(parts) != 3:
        return None
    try:
        h, m, s = (int(p) for p in parts)
    except ValueError:
        return None
    return h * 3600 + m * 60 + s


def read_table(z: zipfile.ZipFile, name: str):
    """Rows of a GTFS file (also when it sits in a folder inside the zip)."""
    match = None
    for info in z.infolist():
        base = info.filename.rsplit("/", 1)[-1]
        if base == name:
            match = info.filename
            break
    if match is None:
        return
    with z.open(match) as raw:
        text = io.TextIOWrapper(raw, encoding="utf-8-sig", errors="replace", newline="")
        reader = csv.DictReader(text)
        if reader.fieldnames:
            reader.fieldnames = [f.strip() for f in reader.fieldnames]
        for row in reader:
            yield row


def ymd(date: dt.date) -> int:
    return date.year * 10000 + date.month * 100 + date.day


def parse_ymd(text: str) -> dt.date | None:
    text = (text or "").strip()
    try:
        return dt.date(int(text[0:4]), int(text[4:6]), int(text[6:8]))
    except (ValueError, IndexError):
        return None


def simplify(points: list[tuple[float, float]], tolerance: float) -> list[tuple[float, float]]:
    """Douglas-Peucker on lat/lon (tolerance in degrees), without recursion."""
    if len(points) < 3:
        return points
    keep = [False] * len(points)
    keep[0] = keep[-1] = True
    stack = [(0, len(points) - 1)]
    while stack:
        first, last = stack.pop()
        (ay, ax), (by, bx) = points[first], points[last]
        dx, dy = bx - ax, by - ay
        length = dx * dx + dy * dy
        worst, index = 0.0, -1
        for i in range(first + 1, last):
            py, px = points[i]
            if length == 0:
                d = (px - ax) ** 2 + (py - ay) ** 2
            else:
                t = max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / length))
                d = (px - ax - t * dx) ** 2 + (py - ay - t * dy) ** 2
            if d > worst:
                worst, index = d, i
        if index >= 0 and worst > tolerance * tolerance:
            keep[index] = True
            stack.append((first, index))
            stack.append((index, last))
    return [p for p, k in zip(points, keep) if k]


def encode_polyline(points: list[tuple[float, float]]) -> str:
    """Google encoded polyline, precision 5."""
    out = []
    last_lat = last_lon = 0
    for lat, lon in points:
        ilat, ilon = round(lat * 1e5), round(lon * 1e5)
        for delta in (ilat - last_lat, ilon - last_lon):
            value = ~(delta << 1) if delta < 0 else (delta << 1)
            while value >= 0x20:
                out.append(chr((0x20 | (value & 0x1F)) + 63))
                value >>= 5
            out.append(chr(value + 63))
        last_lat, last_lon = ilat, ilon
    return "".join(out)


def color(text: str, fallback: str) -> str:
    text = (text or "").strip().lstrip("#").upper()
    if len(text) == 6 and all(c in "0123456789ABCDEF" for c in text):
        return text
    return fallback


def build_pack(zip_bytes: bytes, feed: dict, today: dt.date) -> dict | None:
    """One GTFS zip -> a pack (dict), or None when it has no service soon."""
    z = zipfile.ZipFile(io.BytesIO(zip_bytes))
    window_start = today - dt.timedelta(days=1)
    window_end = today + dt.timedelta(days=WINDOW_DAYS)

    # Agencies (time zone, names).
    agencies = {}
    tz = ""
    for row in read_table(z, "agency.txt"):
        aid = (row.get("agency_id") or "").strip()
        agencies[aid] = (row.get("agency_name") or "").strip()
        tz = tz or (row.get("agency_timezone") or "").strip()
    if not tz:
        tz = "America/Los_Angeles"
    default_agency = next(iter(agencies.values()), feed.get("provider", ""))

    # Services: which days each one runs, inside the window.
    services: dict[str, dict] = {}
    for row in read_table(z, "calendar.txt"):
        sid = (row.get("service_id") or "").strip()
        start, end = parse_ymd(row.get("start_date")), parse_ymd(row.get("end_date"))
        if not sid or not start or not end:
            continue
        mask = 0
        for bit, day in enumerate(("monday", "tuesday", "wednesday", "thursday",
                                    "friday", "saturday", "sunday")):
            if (row.get(day) or "0").strip() == "1":
                mask |= 1 << bit
        services[sid] = {"s": start, "e": end, "d": mask, "add": set(), "rem": set()}
    for row in read_table(z, "calendar_dates.txt"):
        sid = (row.get("service_id") or "").strip()
        date = parse_ymd(row.get("date"))
        if not sid or not date:
            continue
        entry = services.setdefault(sid, {"s": None, "e": None, "d": 0, "add": set(), "rem": set()})
        if (row.get("exception_type") or "").strip() == "1":
            entry["add"].add(date)
        else:
            entry["rem"].add(date)

    def runs_in_window(entry) -> bool:
        if any(window_start <= d <= window_end for d in entry["add"]):
            return True
        if entry["s"] is None or entry["d"] == 0:
            return False
        day = max(entry["s"], window_start)
        last = min(entry["e"], window_end)
        while day <= last:
            if entry["d"] & (1 << day.weekday()) and day not in entry["rem"]:
                return True
            day += dt.timedelta(days=1)
        return False

    active_services = {sid for sid, e in services.items() if runs_in_window(e)}
    if not active_services:
        return None

    # Routes.
    routes_raw = {}
    for row in read_table(z, "routes.txt"):
        rid = (row.get("route_id") or "").strip()
        if not rid:
            continue
        try:
            rtype = int((row.get("route_type") or "3").strip() or 3)
        except ValueError:
            rtype = 3
        routes_raw[rid] = {
            "s": (row.get("route_short_name") or "").strip()[:20],
            "l": (row.get("route_long_name") or "").strip()[:80],
            "t": rtype,
            "c": color(row.get("route_color"), "1F6FE5"),
            "tc": color(row.get("route_text_color"), "FFFFFF"),
            "a": agencies.get((row.get("agency_id") or "").strip(), default_agency)[:80],
        }

    # Trips that run in the window.
    trips = {}
    for row in read_table(z, "trips.txt"):
        tid = (row.get("trip_id") or "").strip()
        sid = (row.get("service_id") or "").strip()
        rid = (row.get("route_id") or "").strip()
        if not tid or sid not in active_services or rid not in routes_raw:
            continue
        trips[tid] = (rid, sid, (row.get("trip_headsign") or "").strip()[:60],
                      (row.get("shape_id") or "").strip())
    if not trips:
        return None

    # Stop times: (sequence, stop, arrival, departure) per trip.
    times: dict[str, list] = defaultdict(list)
    for row in read_table(z, "stop_times.txt"):
        tid = row.get("trip_id", "").strip()
        if tid not in trips:
            continue
        arr = gtfs_time(row.get("arrival_time"))
        dep = gtfs_time(row.get("departure_time"))
        if arr is None and dep is None:
            arr = dep = None   # untimed stop: filled in below
        else:
            arr = arr if arr is not None else dep
            dep = dep if dep is not None else arr
        try:
            seq = int(float(row.get("stop_sequence") or 0))
        except ValueError:
            continue
        stop = (row.get("stop_id") or "").strip()
        # Pickup / drop-off "not available" (1) are skipped as places to
        # board or get off; kept for the shape of the trip.
        times[tid].append((seq, stop, arr, dep))

    # Frequency-based trips: one template, copied every headway.
    frequencies = defaultdict(list)
    for row in read_table(z, "frequencies.txt"):
        tid = (row.get("trip_id") or "").strip()
        start, end = gtfs_time(row.get("start_time")), gtfs_time(row.get("end_time"))
        try:
            headway = int(row.get("headway_secs") or 0)
        except ValueError:
            headway = 0
        if tid in trips and start is not None and end is not None and headway > 0:
            frequencies[tid].append((start, end, headway))

    # Stops (only those used).
    used_stops = {s for rows in times.values() for _, s, _, _ in rows}
    stop_index: dict[str, int] = {}
    stop_names, stop_lat, stop_lon = [], [], []
    for row in read_table(z, "stops.txt"):
        sid = (row.get("stop_id") or "").strip()
        if sid not in used_stops or sid in stop_index:
            continue
        try:
            lat, lon = float(row.get("stop_lat")), float(row.get("stop_lon"))
        except (TypeError, ValueError):
            continue
        if not (-90 <= lat <= 90 and -180 <= lon <= 180) or (lat == 0 and lon == 0):
            continue
        stop_index[sid] = len(stop_names)
        stop_names.append((row.get("stop_name") or "").strip()[:80])
        stop_lat.append(round(lat * 1e5))
        stop_lon.append(round(lon * 1e5))

    # Shapes (only those used), simplified to about 8 m.
    used_shapes = {t[3] for t in trips.values() if t[3]}
    shape_points = defaultdict(list)
    for row in read_table(z, "shapes.txt"):
        sid = (row.get("shape_id") or "").strip()
        if sid not in used_shapes:
            continue
        try:
            shape_points[sid].append((float(row.get("shape_pt_sequence") or 0),
                                      float(row["shape_pt_lat"]), float(row["shape_pt_lon"])))
        except (KeyError, TypeError, ValueError):
            continue
    shape_index: dict[str, int] = {}
    shapes: list[str] = []
    for sid, points in shape_points.items():
        points.sort()
        simple = simplify([(lat, lon) for _, lat, lon in points], 0.00008)
        if len(simple) >= 2:
            shape_index[sid] = len(shapes)
            shapes.append(encode_polyline(simple))

    # Group trips into patterns (same line, same stops, same direction of
    # shape), with running-time profiles shared between trips.
    route_index: dict[str, int] = {}
    routes: list[dict] = []
    service_index: dict[str, int] = {}
    profile_index: dict[tuple, int] = {}
    profiles: list[dict] = []
    pattern_trips: dict[tuple, list] = defaultdict(list)
    pattern_meta: dict[tuple, tuple] = {}

    def service_id(sid: str) -> int:
        if sid not in service_index:
            service_index[sid] = len(service_index)
        return service_index[sid]

    for tid, rows in times.items():
        rid, sid, headsign, shape = trips[tid]
        rows.sort(key=lambda r: r[0])
        rows = [r for r in rows if r[1] in stop_index]
        if len(rows) < 2:
            continue
        # Untimed stops: spread evenly between the timed ones around them.
        timed = [i for i, r in enumerate(rows) if r[2] is not None]
        if len(timed) < 2:
            continue
        rows = rows[timed[0]:timed[-1] + 1]
        timed = [i - timed[0] for i in timed]
        arr = [r[2] for r in rows]
        dep = [r[3] for r in rows]
        for a, b in zip(timed, timed[1:]):
            for i in range(a + 1, b):
                value = round(dep[a] + (arr[b] - dep[a]) * (i - a) / (b - a))
                arr[i] = dep[i] = value
        # Times must never go backwards along a trip.
        for i in range(1, len(arr)):
            arr[i] = max(arr[i], dep[i - 1])
            dep[i] = max(dep[i], arr[i])
        stops = tuple(stop_index[r[1]] for r in rows)
        start = dep[0]
        arr_off = tuple(a - start for a in arr)
        dep_off = tuple(d - start for d in dep)
        key = (arr_off, dep_off)
        if key not in profile_index:
            profile_index[key] = len(profiles)
            entry = {"a": list(arr_off)}
            if dep_off != arr_off:
                entry["d"] = list(dep_off)
            profiles.append(entry)
        pkey = (rid, stops, headsign)
        if rid not in route_index:
            route_index[rid] = len(routes)
            routes.append(routes_raw[rid])
        pattern_meta[pkey] = (route_index[rid], headsign, shape_index.get(shape, -1))
        starts = [start]
        if tid in frequencies:
            starts = []
            for f_start, f_end, headway in frequencies[tid]:
                starts.extend(range(f_start, f_end, headway))
        for s in starts:
            pattern_trips[pkey].append((s, profile_index[key], service_id(sid)))

    # Patterns, split where a later trip overtakes an earlier one (the
    # router needs trips in the same order at every stop).
    patterns = []
    trip_count = 0
    for pkey, plist in pattern_trips.items():
        route, headsign, shape = pattern_meta[pkey]
        stops = list(pkey[1])
        plist.sort()
        groups: list[list] = []
        for trip in plist:
            dep_times = profiles[trip[1]].get("d", profiles[trip[1]]["a"])
            placed = False
            for group in groups:
                last = group[-1]
                last_dep = profiles[last[1]].get("d", profiles[last[1]]["a"])
                if all(trip[0] + dep_times[i] >= last[0] + last_dep[i] for i in range(len(stops))):
                    group.append(trip)
                    placed = True
                    break
            if not placed:
                groups.append([trip])
        for group in groups:
            patterns.append({
                "r": route, "h": headsign, "sh": shape, "st": stops,
                "ts": [t[0] for t in group],
                "tp": [t[1] for t in group],
                "tv": [t[2] for t in group],
            })
            trip_count += len(group)
    if not patterns:
        return None

    service_list = [None] * len(service_index)
    for sid, index in service_index.items():
        e = services[sid]
        service_list[index] = {
            "s": ymd(e["s"]) if e["s"] else 0,
            "e": ymd(e["e"]) if e["e"] else 0,
            "d": e["d"],
            "add": sorted(ymd(d) for d in e["add"] if window_start <= d <= window_end),
            "rem": sorted(ymd(d) for d in e["rem"] if window_start <= d <= window_end),
        }

    return {
        "v": PACK_VERSION,
        "feed": feed["id"],
        "provider": feed.get("provider", ""),
        "tz": tz,
        "stops": {"n": stop_names, "lat": stop_lat, "lon": stop_lon},
        "routes": routes,
        "services": service_list,
        "profiles": profiles,
        "patterns": patterns,
        "shapes": shapes,
        "_stats": {"trips": trip_count, "stops": len(stop_names),
                   "bbox": [min(stop_lat) / 1e5, max(stop_lat) / 1e5,
                            min(stop_lon) / 1e5, max(stop_lon) / 1e5],
                   "start": min((s["s"] for s in service_list if s["s"]), default=0),
                   "end": max((s["e"] for s in service_list if s["e"]), default=0)},
    }


def encode_pack(pack: dict) -> bytes:
    """JSON, raw DEFLATE (what Apple's .zlib decompression reads)."""
    body = {k: v for k, v in pack.items() if not k.startswith("_")}
    data = json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    compressor = zlib.compressobj(9, zlib.DEFLATED, -15)
    return compressor.compress(data) + compressor.flush()


# ---------------------------------------------------------------- Supabase

def http_get(url: str, timeout: int = 300, headers: dict | None = None, attempts: int = 3,
             max_bytes: int | None = None) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, **(headers or {})})
    for attempt in range(attempts):
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                if max_bytes is None:
                    return response.read()
                # Stop early on a huge file (it would fill the runner's memory).
                length = int(response.headers.get("Content-Length") or 0)
                if length > max_bytes:
                    raise FeedTooBig(length)
                chunks, total = [], 0
                while True:
                    chunk = response.read(1024 * 1024)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > max_bytes:
                        raise FeedTooBig(total)
                    chunks.append(chunk)
                return b"".join(chunks)
        except urllib.error.HTTPError as error:
            # Refused or missing: asking again won't change it.
            if error.code in (400, 401, 403, 404, 406, 410) or attempt == attempts - 1:
                raise
            log(f"  retrying ({error})")
            time.sleep(5 * (attempt + 1))
        except (urllib.error.URLError, TimeoutError) as error:
            if attempt == attempts - 1:
                raise
            log(f"  retrying ({error})")
            time.sleep(5 * (attempt + 1))
    raise RuntimeError("unreachable")


BROWSER_AGENT = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 "
                 "(KHTML, like Gecko) Version/18.0 Safari/605.1.15")


def download_feed(feed: dict, start: int = 0) -> tuple[bytes, int]:
    """The feed's GTFS zip, and which address gave it: each address from
    `start` in turn, each first as FindMap and then as a web browser (some
    agency servers answer 403 to scripts)."""
    if not feed["urls"]:
        if feed.get("auth") not in ("", "0", None):
            raise RuntimeError("needs an API key (see feeds-config.json \"keys\")"
                               + (f": {feed['info']}" if feed.get("info") else ""))
        raise RuntimeError("no download address in the catalog")
    problems = []
    for index, entry in enumerate(feed["urls"]):
        if index < start:
            continue
        url = entry["url"] if isinstance(entry, dict) else entry
        extra = entry.get("headers", {}) if isinstance(entry, dict) else {}
        for agent in (USER_AGENT, BROWSER_AGENT):
            try:
                data = http_get(url, headers={"User-Agent": agent, "Accept": "*/*", **extra}, attempts=2,
                                max_bytes=MAX_FEED_ZIP_BYTES)
            except FeedTooBig as big:
                raise RuntimeError(too_big_text(f"over {big.args[0] / 1e6:.0f} MB to download")) from None
            except urllib.error.HTTPError as error:
                problems.append(f"{error.code} from {urllib.parse.urlsplit(url).netloc}")
                if error.code not in (401, 403, 406, 429):
                    break   # a browser name won't help (404, 500…)
                continue
            except Exception as error:
                problems.append(f"{type(error).__name__} from {urllib.parse.urlsplit(url).netloc}")
                break
            if not data.startswith(b"PK"):
                problems.append(f"not a zip from {urllib.parse.urlsplit(url).netloc} (a web page?)")
                break
            return data, index
    raise RuntimeError("download failed: " + "; ".join(dict.fromkeys(problems)))


class Supabase:
    def __init__(self, url: str, key: str):
        self.url = url.rstrip("/")
        self.key = key

    def _request(self, method: str, path: str, body: bytes | None = None,
                 headers: dict | None = None) -> bytes:
        # Secret keys go on "apikey"; the Authorization header may only
        # repeat the same value.
        all_headers = {"apikey": self.key, "Authorization": f"Bearer {self.key}",
                       "User-Agent": USER_AGENT, **(headers or {})}
        request = urllib.request.Request(self.url + path, data=body, method=method, headers=all_headers)
        try:
            with urllib.request.urlopen(request, timeout=300) as response:
                return response.read()
        except urllib.error.HTTPError as error:
            detail = error.read().decode("utf-8", "replace")[:500]
            raise RuntimeError(f"{method} {path}: {error.code} {detail}") from None

    def index(self) -> dict[str, dict]:
        data = self._request("GET", "/rest/v1/transit_feeds?select=id,pack_path,source_hash,state,service_end,provider")
        return {row["id"]: row for row in json.loads(data)}

    def upload(self, path: str, data: bytes):
        self._request("POST", f"/storage/v1/object/{BUCKET}/{urllib.parse.quote(path)}", data,
                      {"Content-Type": "application/octet-stream", "x-upsert": "true",
                       "Cache-Control": "max-age=604800"})

    def remove(self, paths: list[str]):
        if paths:
            self._request("DELETE", f"/storage/v1/object/{BUCKET}",
                          json.dumps({"prefixes": paths}).encode(),
                          {"Content-Type": "application/json"})

    def upsert(self, row: dict):
        self._request("POST", "/rest/v1/transit_feeds?on_conflict=id", json.dumps([row]).encode(),
                      {"Content-Type": "application/json",
                       "Prefer": "resolution=merge-duplicates,return=minimal"})

    def delete_row(self, feed_id: str):
        self._request("DELETE", f"/rest/v1/transit_feeds?id=eq.{urllib.parse.quote(feed_id)}",
                      headers={"Prefer": "return=minimal"})


class GitHubReleases:
    """Packs as files on GitHub releases of a public repo: one release per
    country (transit-us, transit-fr…), continued on transit-fr-2… past
    PER_RELEASE files (GitHub allows 1000). Downloads need no key and
    don't count against Supabase's free 1 GB / 5 GB.

    Keeps under GitHub's request limit for job tokens (1,000 an hour per
    repository): when few requests are left it waits for the limit to reset."""

    PER_RELEASE = 950

    def __init__(self, repo: str, token: str):
        self.repo, self.token = repo, token
        self.releases: dict[str, dict] = {}          # tag -> {"id", "assets": {name: id}}
        self._load()

    def _request(self, method: str, url: str, body: bytes | None = None,
                 headers: dict | None = None) -> tuple[bytes, dict]:
        for attempt in range(8):
            request = urllib.request.Request(url, data=body, method=method, headers={
                "Authorization": f"Bearer {self.token}",
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
                "User-Agent": USER_AGENT,
                **(headers or {}),
            })
            try:
                with urllib.request.urlopen(request, timeout=600) as response:
                    data = response.read()
                    self._pace(response.headers)
                    return data, dict(response.headers)
            except urllib.error.HTTPError as error:
                detail = error.read().decode("utf-8", "replace")[:300]
                limited = error.code in (403, 429) and "rate limit" in detail.lower()
                if limited or error.code >= 500:
                    wait = self._reset_wait(error.headers) if limited else 30 * (attempt + 1)
                    log(f"  GitHub {'request limit reached' if limited else f'error {error.code}'}: waiting {wait} s")
                    time.sleep(wait)
                    continue
                raise RuntimeError(f"GitHub {method} {url}: {error.code} {detail}") from None
            except (urllib.error.URLError, TimeoutError) as error:
                log(f"  GitHub connection problem ({error}): retrying")
                time.sleep(30 * (attempt + 1))
        raise RuntimeError(f"GitHub {method} {url}: gave up after retries")

    @staticmethod
    def _reset_wait(headers) -> int:
        try:
            reset = int(headers.get("X-RateLimit-Reset") or 0)
        except (TypeError, ValueError):
            reset = 0
        wait = reset - int(time.time()) + 5 if reset else 300
        return max(30, min(wait, 3700))

    def _pace(self, headers):
        """Few requests left this hour: wait until it resets (other jobs
        of the same run share the limit)."""
        try:
            remaining = int(headers.get("X-RateLimit-Remaining") or 1000)
        except (TypeError, ValueError):
            return
        if remaining < 40:
            wait = self._reset_wait(headers)
            log(f"  {remaining} GitHub requests left this hour: waiting {wait} s")
            time.sleep(wait)

    def _api(self, method: str, path: str, payload: dict | None = None):
        body = json.dumps(payload).encode() if payload is not None else None
        data, _ = self._request(method, f"https://api.github.com/repos/{self.repo}{path}", body,
                                {"Content-Type": "application/json"} if body else None)
        return json.loads(data) if data else None

    def _load(self):
        page = 1
        while True:
            batch = self._api("GET", f"/releases?per_page=100&page={page}") or []
            for release in batch:
                tag = release.get("tag_name", "")
                if tag.startswith("transit-"):
                    self.releases[tag] = {
                        "id": release["id"],
                        "assets": {a["name"]: a["id"] for a in release.get("assets", [])},
                    }
            if len(batch) < 100:
                break
            page += 1

    def _release_for(self, country: str) -> str:
        """The country's release with room for one more file."""
        base = f"transit-{(country or 'xx').lower()}"
        number = 1
        while True:
            tag = base if number == 1 else f"{base}-{number}"
            release = self.releases.get(tag)
            if release is None:
                made = self._api("POST", "/releases", {
                    "tag_name": tag, "name": f"Transit schedules ({tag})", "make_latest": "false",
                    "body": "Transit schedule packs for FindMap, built from the agencies' open GTFS "
                            "schedules via the Mobility Database. Each agency's data is under its own license.",
                })
                self.releases[tag] = {"id": made["id"], "assets": {}}
                return tag
            if len(release["assets"]) < self.PER_RELEASE:
                return tag
            number += 1

    def upload(self, name: str, data: bytes, country: str) -> str:
        """Uploads a pack; returns its public download URL."""
        for tag, release in self.releases.items():
            if name in release["assets"]:
                return self.url(tag, name)           # already there (a rerun)
        tag = self._release_for(country)
        release = self.releases[tag]
        query = urllib.parse.urlencode({"name": name})
        raw, _ = self._request("POST", f"https://uploads.github.com/repos/{self.repo}/releases/{release['id']}/assets?{query}",
                               data, {"Content-Type": "application/octet-stream"})
        asset = json.loads(raw)
        release["assets"][name] = asset["id"]
        return self.url(tag, name)

    def url(self, tag: str, name: str) -> str:
        return f"https://github.com/{self.repo}/releases/download/{tag}/{urllib.parse.quote(name)}"

    def remove(self, url: str):
        """Deletes a pack this class uploaded (by its download URL)."""
        prefix = f"https://github.com/{self.repo}/releases/download/"
        if not url.startswith(prefix):
            return
        tag, _, name = url[len(prefix):].partition("/")
        name = urllib.parse.unquote(name)
        release = self.releases.get(tag)
        if not release or name not in release["assets"]:
            return
        self._api("DELETE", f"/releases/assets/{release['assets'].pop(name)}")


# ---------------------------------------------------------------- main

def too_big_text(detail: str) -> str:
    return f"too big to read here ({detail}): a nationwide feed, to be split by region"


def process(feed: dict, zip_bytes: bytes, today: dt.date):
    # Small to download but huge unzipped: skip it before reading it.
    try:
        unzipped = sum(info.file_size for info in zipfile.ZipFile(io.BytesIO(zip_bytes)).infolist())
    except zipfile.BadZipFile:
        unzipped = 0
    if unzipped > MAX_FEED_UNZIPPED_BYTES:
        raise RuntimeError(too_big_text(f"{unzipped / 1e9:.1f} GB unzipped"))
    pack = build_pack(zip_bytes, feed, today)
    if pack is None:
        return None, None
    data = encode_pack(pack)
    return pack, data


def row_country(row: dict) -> str:
    """The country of an index row: "FR: Île-de-France" / "FR" -> FR; a
    plain US state name (rows from before the worldwide schedules) -> US."""
    state = (row.get("state") or "").strip()
    if ":" in state:
        return state.split(":", 1)[0].strip().upper()
    if len(state) == 2 and state.isalpha() and state.isupper():
        return state
    return "US"


def row_for(feed: dict, pack: dict, data: bytes, path: str, source_hash: str) -> dict:
    stats = pack["_stats"]
    return {
        "id": feed["id"], "provider": feed["provider"], "name": feed["name"],
        "state": feed["state"],
        "min_lat": stats["bbox"][0], "max_lat": stats["bbox"][1],
        "min_lon": stats["bbox"][2], "max_lon": stats["bbox"][3],
        "pack_path": path, "pack_bytes": len(data), "version": PACK_VERSION,
        "source_hash": source_hash, "stop_count": stats["stops"],
        "trip_count": stats["trips"], "service_start": stats["start"],
        "service_end": stats["end"],
        "updated_at": dt.datetime.now(dt.timezone.utc).isoformat(),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--countries", default=os.environ.get("TRANSIT_COUNTRIES", "ALL"),
                        help='Comma-separated country codes (US,FR,DE), or "ALL" for every country')
    parser.add_argument("--states", default=os.environ.get("TRANSIT_STATES", "ALL"),
                        help='US only: comma-separated state names, or "ALL" for every US state')
    parser.add_argument("--shard", default=os.environ.get("TRANSIT_SHARD", ""),
                        help='"3/8": only the feeds of part 3 of 8 (parallel jobs); empty = all')
    parser.add_argument("--storage", choices=["github", "supabase"],
                        default=os.environ.get("TRANSIT_STORAGE", "github"),
                        help="Where the packs go (github: releases of GITHUB_REPOSITORY)")
    parser.add_argument("--local", nargs="*", help="Build packs from local GTFS zips (no upload)")
    parser.add_argument("--out", default="packs", help="Folder for --local packs")
    parser.add_argument("--today", help="YYYYMMDD (testing old feeds)")
    parser.add_argument("--force", action="store_true", help="Rebuild every feed, even unchanged")
    parser.add_argument("--limit", type=int, default=0, help="Only the first N feeds (testing)")
    args = parser.parse_args()

    today = parse_ymd(args.today) if args.today else dt.date.today()
    config_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "feeds-config.json")
    config = {}
    if os.path.exists(config_path):
        with open(config_path, encoding="utf-8") as f:
            config = json.load(f)
    skip = set(config.get("skip", []))

    if args.local:
        os.makedirs(args.out, exist_ok=True)
        for path in args.local:
            name = os.path.splitext(os.path.basename(path))[0]
            with open(path, "rb") as f:
                zip_bytes = f.read()
            started = time.time()
            pack, data = process({"id": name, "provider": name, "name": "", "state": ""}, zip_bytes, today)
            if pack is None:
                log(f"{name}: no service in the next {WINDOW_DAYS} days")
                continue
            out = os.path.join(args.out, name + ".bin")
            with open(out, "wb") as f:
                f.write(data)
            s = pack["_stats"]
            log(f"{name}: {s['stops']} stops, {len(pack['patterns'])} patterns, {s['trips']} trips, "
                f"{len(pack['profiles'])} profiles, {len(data) / 1e6:.2f} MB in {time.time() - started:.1f}s -> {out}")
        return

    url, key = os.environ.get("SUPABASE_URL", ""), os.environ.get("SUPABASE_SECRET_KEY", "")
    if not url or not key:
        sys.exit("Set SUPABASE_URL and SUPABASE_SECRET_KEY.")
    supabase = Supabase(url, key)
    github = None
    if args.storage == "github":
        token = os.environ.get("GITHUB_TOKEN", "")
        repo = os.environ.get("TRANSIT_PACK_REPO") or os.environ.get("GITHUB_REPOSITORY", "")
        if not token or not repo:
            sys.exit("Set GITHUB_TOKEN and GITHUB_REPOSITORY (or use --storage supabase).")
        github = GitHubReleases(repo, token)
        log(f"Packs go to GitHub releases on {repo} ({len(github.releases)} transit releases there).")

    def remove_pack(path: str):
        # A pack lives on GitHub (a full https:// link) or on Supabase (a path).
        if not path:
            return
        if path.startswith("https://"):
            if github:
                github.remove(path)
        else:
            supabase.remove([path])

    states = None if args.states.strip().upper() == "ALL" else [s for s in args.states.split(",") if s.strip()]
    countries = None if args.countries.strip().upper() == "ALL" else {
        c.strip().upper() for c in args.countries.split(",") if c.strip()}
    shard = None
    if args.shard:
        part, _, count = args.shard.partition("/")
        shard = (int(part), int(count))
        log(f"Part {shard[0] + 1} of {shard[1]}.")
    feeds = read_catalog(states, skip, config, countries, shard)
    if args.limit:
        feeds = feeds[:args.limit]
    existing = supabase.index()
    kept: set[str] = set()
    failed: set[str] = set()
    problems: list[tuple[dict, str]] = []   # for the report at the end
    built = unchanged = empty = 0

    for number, feed in enumerate(feeds, 1):
        log(f"[{number}/{len(feeds)}] {feed['provider']} ({feed['id']}, {feed['state']})")
        try:
            zip_bytes, used = download_feed(feed)
            source_hash = hashlib.sha256(zip_bytes).hexdigest()
            old = existing.get(feed["id"])
            # Still on Supabase while packs now go to GitHub: build it again
            # and move it (frees the Supabase storage).
            moving = bool(github and old and old.get("pack_path")
                          and not old["pack_path"].startswith("https://"))
            if old and old.get("source_hash") == source_hash and not args.force and not moving:
                kept.add(feed["id"])
                unchanged += 1
                log("  unchanged")
                continue
            pack, data = process(feed, zip_bytes, today)
            # An old copy (MobilityData's can lag behind): try the agency's
            # own address before giving up on it.
            while pack is None and used + 1 < len(feed["urls"]):
                try:
                    zip_bytes, used = download_feed(feed, start=used + 1)
                except Exception:
                    break
                log("  old schedule there; trying the agency's own address")
                source_hash = hashlib.sha256(zip_bytes).hexdigest()
                pack, data = process(feed, zip_bytes, today)
            if pack is None:
                # The new copy has no service, but the schedule already on
                # the server still runs: keep it until it ends (a new copy
                # with dates missing must not wipe out BART for a week).
                if old and (old.get("service_end") or 0) >= ymd(today):
                    kept.add(feed["id"])
                    unchanged += 1
                    log(f"  new copy has no service; keeping the one on the server (runs to {old['service_end']})")
                    continue
                empty += 1
                log(f"  no service in the next {WINDOW_DAYS} days: skipped")
                continue
            if len(data) > MAX_PACK_BYTES:
                failed.add(feed["id"])
                problems.append((feed, f"pack too big ({len(data) / 1e6:.1f} MB): a nationwide feed, "
                                       "to be split by region"))
                log(f"  pack too big ({len(data) / 1e6:.1f} MB): skipped (nationwide feed, split later)")
                continue
            name = f"{feed['id']}-{source_hash[:10]}.bin"
            if github:
                path = github.upload(name, data, feed.get("country", ""))
            else:
                path = f"packs/{name}"
                supabase.upload(path, data)
            supabase.upsert(row_for(feed, pack, data, path, source_hash))
            if old and old.get("pack_path") and old["pack_path"] != path:
                remove_pack(old["pack_path"])
            if moving:
                log("  moved from Supabase to GitHub")
            kept.add(feed["id"])
            built += 1
            s = pack["_stats"]
            log(f"  {s['stops']} stops, {s['trips']} trips, {len(data) / 1e6:.2f} MB")
        except Exception as error:   # one bad feed must not stop the rest
            failed.add(feed["id"])
            problems.append((feed, str(error)))
            log(f"  failed: {error}")

    # Feeds that left the catalog or have no service any more (in the
    # countries, states and part just checked; a feed that only failed to
    # download keeps its old pack).
    checked_states = None if states is None else {s.strip().lower() for s in states}
    listed = {feed["id"] for feed in feeds}
    for feed_id, row in existing.items():
        if feed_id in kept or feed_id in failed or args.limit:
            continue
        if shard and shard_of(feed_id, shard[1]) != shard[0]:
            continue
        country = row_country(row)
        if countries is not None and country not in countries:
            continue
        if checked_states is not None and country == "US" \
                and (row.get("state") or "").lower() not in checked_states:
            continue
        why = "no service" if feed_id in listed else "no longer in the catalog"
        log(f"Removing {feed_id} {row.get('provider') or ''} ({why})")
        try:
            remove_pack(row["pack_path"])
            supabase.delete_row(feed_id)
        except Exception as error:
            log(f"  failed: {error}")

    log(f"Done: {built} updated, {unchanged} unchanged, {empty} without service, {len(failed)} failed.")
    report_problems(problems, existing)


def report_problems(problems: list[tuple[dict, str]], existing: dict):
    """The feeds that didn't load, in the log and on the run's Summary
    page on GitHub, with what to try for each."""
    if not problems:
        return
    log("")
    log(f"{len(problems)} feeds didn't load:")
    for feed, reason in problems:
        log(f"  {feed['id']}  {feed['state']}  {feed['provider']}  ({feed.get('municipality') or '-'}): {reason}")
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary:
        return
    lines = [
        f"## {len(problems)} transit feeds didn't load",
        "",
        "A feed that loaded before keeps its old schedule. To fix one, find a working "
        "download address (the agency's website, or transit.land) and add it to "
        "`transit/feeds-config.json` under `\"urls\"`, e.g. "
        "`\"urls\": {\"mdb-123\": \"https://agency.example/gtfs.zip\"}`.",
        "",
        "| Feed | State | Agency | City | Problem | Old schedule kept |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for feed, reason in problems:
        cells = [feed["id"], feed["state"], feed["provider"], feed.get("municipality") or "",
                 reason, "yes" if feed["id"] in existing else "no"]
        lines.append("| " + " | ".join(c.replace("|", "/") for c in cells) + " |")
    with open(summary, "a", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")


if __name__ == "__main__":
    main()
