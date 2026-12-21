"""Winnipeg 311 requests. Default: deterministic synthetic API (works offline). WDP_LIVE_API=1 uses the real Open Data API."""
import os
import random
from datetime import timedelta

import requests

from src.common import config
from src.sources import source_system, weather

SERVICES = ["Pothole", "Snow Removal", "Graffiti", "Missed Garbage", "Water Main", "Street Light", "Tree Trimming"]


def fetch_since(since: str | None, page_size=5000, max_pages=20) -> list:
    if os.getenv("WDP_FORCE_FAIL") == "311":
        raise ConnectionError("simulated 311 API outage")
    if config.USE_LIVE_API:
        rows, offset = [], 0
        for _ in range(max_pages):
            params = {"$limit": page_size, "$offset": offset, "$order": "date_created"}
            if since:
                params["$where"] = f"date_created > '{since}'"
            r = requests.get(config.OPEN_311_URL, params=params, timeout=60)
            r.raise_for_status()
            batch = r.json()
            rows += batch
            if len(batch) < page_size:
                break
            offset += page_size
        return rows
    end = source_system.sim_now().date()
    d, rows = weather.BASE, []
    while d <= end:
        rng = random.Random(d.toordinal() * 7)
        mx, _, _ = weather.weather_for(d)
        mx = min(mx, 40)
        n = max(20, int(120 + (-mx) * 1.5 + rng.gauss(0, 10)))   # cold days -> more requests
        for k in range(n):
            ts = (source_system.datetime.combine(d, source_system.datetime.min.time())
                  + timedelta(seconds=rng.randrange(86400))).strftime(source_system.FMT)
            created = ts if rng.random() > 0.002 else None            # a few bad rows for DQ
            if since and created and created <= since:
                continue
            if since and created is None:
                continue
            rows.append({"service_request_id": f"311-{d:%Y%m%d}-{k:04d}", "date_created": created,
                         "service_area": rng.choice(SERVICES), "status": rng.choice(["Open", "Closed"])})
        d += timedelta(days=1)
    return rows
