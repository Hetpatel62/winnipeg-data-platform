"""Environment Canada-style daily weather (synthetic, deterministic) written as CSV into the landing zone."""
import csv
import math
import random
from datetime import date, timedelta

from src.common import config

BASE = date(2025, 1, 1)
HEADER = ["Date/Time", "Max Temp (°C)", "Min Temp (°C)", "Total Precip (mm)"]


def weather_for(d: date):
    rng = random.Random(d.toordinal())
    seasonal = -8 + 20 * math.sin(2 * math.pi * (d.timetuple().tm_yday - 110) / 365)
    mx = round(seasonal + rng.gauss(0, 4), 1)
    mn = round(mx - rng.uniform(5, 12), 1)
    precip = round(max(0.0, rng.gauss(1.0, 3.0)), 1)
    if rng.random() < 0.01:
        mx = 999.9                                   # sensor error, caught by DQ
    return mx, mn, precip


def write_weather_csv(end: date) -> str:
    folder = config.LANDING / "weather"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / "weather_daily.csv"
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(HEADER)
        d = BASE
        while d <= end:
            w.writerow([d.isoformat(), *weather_for(d)])
            d += timedelta(days=1)
    return str(folder)
