"""Daily incremental load of weather observations.

Task boundaries follow the failure modes, not the code structure. Extract
can fail on a flaky upstream and is worth retrying. The quality gate fails
on bad data and retrying it is pointless, so it gets no retries. Load and
the watermark bump are separate because advancing the watermark after a
failed load is the one mistake that loses data silently.
"""

from __future__ import annotations

import datetime as dt
import logging
from pathlib import Path

import httpx
import pandas as pd
import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException

from src.pipeline import extract, load, quality

PIPELINE = "weather_observations"
DB_PATH = Path("warehouse/weather.duckdb")
RAW_PATH = Path("data/raw")

log = logging.getLogger(__name__)


@dag(
    dag_id=PIPELINE,
    schedule="0 4 * * *",  # after the archive settles for the previous day
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,  # the watermark handles backfill, not Airflow's scheduler
    max_active_runs=1,  # two concurrent runs would race on the watermark
    default_args={
        "owner": "data-eng",
        "retries": 3,
        "retry_delay": dt.timedelta(minutes=5),
        "retry_exponential_backoff": True,
    },
    tags=["weather", "incremental"],
)
def weather_observations():
    @task
    def resolve_window() -> dict | None:
        conn = load.connect(DB_PATH)
        try:
            watermark = load.read_watermark(conn, PIPELINE)
        finally:
            conn.close()

        window = extract.resolve_window(watermark, today=dt.date.today())
        if window is None:
            raise AirflowSkipException(f"watermark {watermark} is current")

        log.info("window %s to %s", window.start, window.end)
        return {"start": window.start.isoformat(), "end": window.end.isoformat()}

    @task
    def fetch(window: dict) -> str:
        w = extract.Window(
            dt.date.fromisoformat(window["start"]), dt.date.fromisoformat(window["end"])
        )
        frames = []
        with httpx.Client(timeout=30.0) as client:
            for station in extract.STATIONS:
                frames.append(extract.fetch_station(station, w, client=client))

        batch = pd.concat(frames, ignore_index=True)
        staged = RAW_PATH / f"_staging_{window['start']}_{window['end']}.parquet"
        staged.parent.mkdir(parents=True, exist_ok=True)
        batch.to_parquet(staged, index=False)
        log.info("staged %d rows at %s", len(batch), staged)
        return str(staged)

    @task(retries=0)  # bad data will still be bad on the retry
    def validate(staged: str) -> str:
        batch = pd.read_parquet(staged)
        report = quality.run_all(batch)
        log.info("quality: %s", report.summary())
        if not report.ok:
            raise ValueError(f"quality gate failed: {report.summary()}")
        return staged

    @task
    def publish(staged: str, window: dict) -> int:
        batch = pd.read_parquet(staged)
        extract.write_partitions(batch, RAW_PATH)

        conn = load.connect(DB_PATH)
        try:
            rows = load.load(conn, batch)
            # Only after the load has committed.
            load.write_watermark(conn, PIPELINE, dt.date.fromisoformat(window["end"]))
        finally:
            conn.close()

        Path(staged).unlink(missing_ok=True)
        return rows

    window = resolve_window()
    staged = fetch(window)
    checked = validate(staged)
    publish(checked, window)


weather_observations()
