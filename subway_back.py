import time
import threading
from typing import Dict, List, Tuple, Optional
from contextlib import asynccontextmanager

import requests
from fastapi import FastAPI, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from google.transit import gtfs_realtime_pb2

# ================= CONFIG =================

FEED_URL = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs-bdfm"
POLL_SECONDS = 20

# ================= CACHE ==================
cache: Dict[Tuple[str, str], List[int]] = {}
cache_meta = {"last_updated": None, "last_error": None}

# We'll auto-resolve the real Delancey/Essex uptown stop_id from what's in cache.
DELANCEY_UPTOWN_STOP_ID: Optional[str] = None

def resolve_delancey_uptown_stop_id() -> Optional[str]:
    """
    Tries to find the Delancey/Essex (F) uptown stop_id in the cached feed keys.
    Commonly it's F15N, but we’ll fall back if the feed uses a different stop code.

    Heuristics:
      1) Prefer exactly "F15N"
      2) Else any stop_id starting with "F15" and ending with "N"
      3) Else any stop_id containing "F15" and ending with "N"
      4) Else just any northbound F stop_id (ends with N) (last resort)
    """
    f_stops = sorted({stop for (r, stop) in cache.keys() if r == "F"})

    if "F15N" in f_stops:
        return "F15N"

    for s in f_stops:
        if s.startswith("F15") and s.endswith("N"):
            return s

    for s in f_stops:
        if "F15" in s and s.endswith("N"):
            return s

    # last resort: any northbound F stop in cache
    for s in f_stops:
        if s.endswith("N"):
            return s

    return None

# ================= POLLER =================

def poll_feed():
    global cache, DELANCEY_UPTOWN_STOP_ID

    while True:
        try:
            resp = requests.get(FEED_URL, timeout=15)
            resp.raise_for_status()

            feed = gtfs_realtime_pb2.FeedMessage()
            feed.ParseFromString(resp.content)

            now = int(time.time())
            new_cache: Dict[Tuple[str, str], List[int]] = {}

            for entity in feed.entity:
                if not entity.HasField("trip_update"):
                    continue

                tu = entity.trip_update
                route = tu.trip.route_id or ""

                for stu in tu.stop_time_update:
                    stop_id = stu.stop_id
                    if not stop_id:
                        continue

                    t = None
                    if stu.arrival and stu.arrival.time:
                        t = int(stu.arrival.time)
                    elif stu.departure and stu.departure.time:
                        t = int(stu.departure.time)

                    if not t:
                        continue

                    # Keep arrivals in next 2 hours
                    if t < now or t > now + 2 * 3600:
                        continue

                    new_cache.setdefault((route, stop_id), []).append(t)

            for k, v in new_cache.items():
                new_cache[k] = sorted(set(v))[:10]

            cache = new_cache
            cache_meta["last_updated"] = int(time.time())
            cache_meta["last_error"] = None

            # Resolve the stop_id we will use for the "Delancey F Uptown" endpoint
            DELANCEY_UPTOWN_STOP_ID = resolve_delancey_uptown_stop_id()

        except Exception as e:
            cache_meta["last_error"] = str(e)

        time.sleep(POLL_SECONDS)

# ================= FASTAPI =================

@asynccontextmanager
async def lifespan(app: FastAPI):
    threading.Thread(target=poll_feed, daemon=True).start()
    yield

app = FastAPI(title="NYC Subway (BDFM)", lifespan=lifespan)

app.mount("/static", StaticFiles(directory="static"), name="static")

@app.get("/")
def home():
    return FileResponse("static/index.html")

@app.get("/health")
def health():
    return {
        "ok": True,
        "last_updated": cache_meta["last_updated"],
        "cached": len(cache),
        "error": cache_meta["last_error"],
        "delancey_uptown_stop_id": DELANCEY_UPTOWN_STOP_ID
    }

@app.get("/delancey/times")
def delancey_times(limit: int = 5):
    """
    Single-purpose endpoint for the UI:
    F Train — Delancey St (Uptown)
    """
    if not DELANCEY_UPTOWN_STOP_ID:
        raise HTTPException(
            status_code=503,
            detail="Delancey uptown stop_id not found in cache yet. Try again in ~20 seconds."
        )

    key = ("F", DELANCEY_UPTOWN_STOP_ID)
    times = cache.get(key)

    if not times:
        raise HTTPException(404, "No arrivals cached yet for Delancey F uptown")

    now = int(time.time())
    return {
        "label": "F Train — Delancey St (Uptown)",
        "route": "F",
        "stop_id": DELANCEY_UPTOWN_STOP_ID,
        "server_now": now,
        "arrival_times": times[:limit],
        "updated": cache_meta["last_updated"]
    }
