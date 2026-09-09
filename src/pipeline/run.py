"""Entry point. Wires extract -> quality -> load and moves the watermark."""

from __future__ import annotations

import argparse
import datetime as dt
import logging
import sys
from pathlib import Path

import httpx
import pandas as pd

from src.pipeline import extract, load, quality

PIPELINE = "weather_observations"
log = logging.getLogger(PIPELINE)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path("warehouse/weather.duckdb"))
    parser.add_argument("--raw", type=Path, default=Path("data/raw"))
    parser.add_argument("--lookback-days", type=int, default=3)
    parser.add_argument("--max-backfill-days", type=int, default=30)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)-7s %(name)s: %(message)s"
    )

    conn = load.connect(args.db)
    watermark = load.read_watermark(conn, PIPELINE)
    window = extract.resolve_window(
        watermark,
        today=dt.date.today(),
        lookback_days=args.lookback_days,
        max_backfill_days=args.max_backfill_days,
    )

    if window is None:
        log.info("watermark %s is current, nothing to do", watermark)
        return 0

    log.info("window %s to %s (watermark was %s)", window.start, window.end, watermark)

    frames = []
    with httpx.Client(timeout=30.0) as client:
        for station in extract.STATIONS:
            frames.append(extract.fetch_station(station, window, client=client))
    batch = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    report = quality.run_all(batch)
    log.info("quality: %s", report.summary())
    if not report.ok:
        log.error("quality gate failed, refusing to load")
        return 1

    if args.dry_run:
        log.info("dry run, would have loaded %d rows", len(batch))
        return 0

    extract.write_partitions(batch, args.raw)
    load.load(conn, batch)
    load.write_watermark(conn, PIPELINE, window.end)
    log.info("done, watermark now %s", window.end)
    return 0


if __name__ == "__main__":
    sys.exit(main())
