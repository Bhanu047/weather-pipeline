"""Extraction from the Open-Meteo archive API.

The API is free and needs no key, which keeps this repo runnable by anyone
who clones it. The interesting part is not the source, it is the watermark
handling: we only ever ask for the window we do not already have, and a
re-run of the same window overwrites rather than appends.
"""

from __future__ import annotations

import datetime as dt
import logging
from dataclasses import dataclass
from pathlib import Path

import httpx
import pandas as pd

log = logging.getLogger(__name__)

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"

# A handful of stations so the fact table has a real dimension to join on.
STATIONS = {
    "berlin": (52.52, 13.41),
    "munich": (48.14, 11.58),
    "hamburg": (53.55, 9.99),
    "frankfurt": (50.11, 8.68),
}

HOURLY_VARS = ["temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m"]


@dataclass(frozen=True)
class Window:
    """A closed date interval. Both ends inclusive, matching the API."""

    start: dt.date
    end: dt.date

    def __post_init__(self) -> None:
        if self.start > self.end:
            raise ValueError(f"window start {self.start} is after end {self.end}")

    @property
    def partitions(self) -> list[dt.date]:
        n = (self.end - self.start).days + 1
        return [self.start + dt.timedelta(days=i) for i in range(n)]


def resolve_window(
    watermark: dt.date | None,
    today: dt.date,
    lookback_days: int = 3,
    max_backfill_days: int = 30,
) -> Window | None:
    """Decide what to fetch given where we got to last time.

    Three things are going on here, and each one exists because of a way
    this breaks in production:

    1. The archive lags real time, so we never ask for anything more recent
       than yesterday. Asking for today returns a partial day that looks
       complete, which is the worst kind of wrong.

    2. We re-fetch the last `lookback_days` even though we already have
       them. Upstream revises recent observations. Without this you keep
       whatever you happened to read first, and it is silently stale.

    3. A first run with no watermark would otherwise try to pull the whole
       archive. We cap it, and let repeated runs walk backwards instead.

    Returns None when there is genuinely nothing to do, which is the normal
    case for a schedule that runs more often than the source updates.
    """
    latest_available = today - dt.timedelta(days=1)

    if watermark is None:
        start = latest_available - dt.timedelta(days=max_backfill_days - 1)
        return Window(start, latest_available)

    start = watermark - dt.timedelta(days=lookback_days - 1)
    if start > latest_available:
        return None

    span = (latest_available - start).days + 1
    if span > max_backfill_days:
        latest_available = start + dt.timedelta(days=max_backfill_days - 1)

    return Window(start, latest_available)


def fetch_station(
    station: str,
    window: Window,
    client: httpx.Client | None = None,
) -> pd.DataFrame:
    """Pull one station over one window. Raises on a bad response."""
    if station not in STATIONS:
        raise KeyError(f"unknown station {station!r}; known: {sorted(STATIONS)}")

    lat, lon = STATIONS[station]
    params = {
        "latitude": lat,
        "longitude": lon,
        "start_date": window.start.isoformat(),
        "end_date": window.end.isoformat(),
        "hourly": ",".join(HOURLY_VARS),
        "timezone": "UTC",
    }

    owns_client = client is None
    client = client or httpx.Client(timeout=30.0)
    try:
        resp = client.get(ARCHIVE_URL, params=params)
        resp.raise_for_status()
        payload = resp.json()
    finally:
        if owns_client:
            client.close()

    hourly = payload.get("hourly")
    if not hourly or not hourly.get("time"):
        log.warning("station=%s window=%s returned no rows", station, window)
        return pd.DataFrame(columns=["station", "observed_at", *HOURLY_VARS])

    frame = pd.DataFrame(hourly)
    frame = frame.rename(columns={"time": "observed_at"})
    frame["observed_at"] = pd.to_datetime(frame["observed_at"], utc=True)
    frame.insert(0, "station", station)
    return frame


def write_partitions(frame: pd.DataFrame, root: Path) -> list[Path]:
    """Write one Parquet file per (station, date).

    Overwrite, not append. That is what makes a re-run safe: the same input
    window always produces the same files, so a retry after a half-finished
    run leaves no duplicates behind.
    """
    if frame.empty:
        return []

    written: list[Path] = []
    frame = frame.assign(partition_date=frame["observed_at"].dt.date)

    for (station, day), group in frame.groupby(["station", "partition_date"], sort=True):
        target = root / f"station={station}" / f"date={day.isoformat()}"
        target.mkdir(parents=True, exist_ok=True)
        path = target / "data.parquet"
        group.drop(columns=["partition_date"]).to_parquet(path, index=False)
        written.append(path)

    log.info("wrote %d partitions under %s", len(written), root)
    return written
