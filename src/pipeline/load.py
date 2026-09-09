"""Load into DuckDB, and the watermark table that drives incremental runs.

DuckDB rather than Postgres so that `git clone && make run` works with no
services to start. The SQL is deliberately plain: a delete-then-insert
inside one transaction, which is the same shape you would write against
Redshift or Snowflake.
"""

from __future__ import annotations

import datetime as dt
import logging
from pathlib import Path

import duckdb
import pandas as pd

log = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS observations (
    station           VARCHAR    NOT NULL,
    observed_at       TIMESTAMPTZ NOT NULL,
    temperature_2m    DOUBLE,
    relative_humidity_2m DOUBLE,
    precipitation     DOUBLE,
    wind_speed_10m    DOUBLE,
    loaded_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS pipeline_watermark (
    pipeline    VARCHAR PRIMARY KEY,
    watermark   DATE    NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


def connect(db_path: Path) -> duckdb.DuckDBPyConnection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(db_path))
    conn.execute(SCHEMA)
    return conn


def read_watermark(conn: duckdb.DuckDBPyConnection, pipeline: str) -> dt.date | None:
    row = conn.execute(
        "SELECT watermark FROM pipeline_watermark WHERE pipeline = ?", [pipeline]
    ).fetchone()
    return row[0] if row else None


def write_watermark(
    conn: duckdb.DuckDBPyConnection, pipeline: str, watermark: dt.date
) -> None:
    """Only ever moves forward.

    A failed run that already advanced the watermark would skip data on the
    next attempt, so the guard matters more than it looks.
    """
    current = read_watermark(conn, pipeline)
    if current is not None and watermark <= current:
        log.info("watermark %s not ahead of %s, leaving it alone", watermark, current)
        return

    conn.execute(
        """
        INSERT INTO pipeline_watermark (pipeline, watermark)
        VALUES (?, ?)
        ON CONFLICT (pipeline) DO UPDATE
            SET watermark = excluded.watermark, updated_at = now()
        """,
        [pipeline, watermark],
    )


def load(conn: duckdb.DuckDBPyConnection, frame: pd.DataFrame) -> int:
    """Replace every (station, date) present in `frame`, then insert.

    Delete-then-insert scoped to the incoming partitions is what makes this
    safe to re-run. An upsert on the row key would also work; this is
    cheaper when the window is small and the partition is the natural unit
    of replacement.
    """
    if frame.empty:
        return 0

    frame = frame.copy()
    frame["partition_date"] = frame["observed_at"].dt.date
    keys = frame[["station", "partition_date"]].drop_duplicates()

    conn.execute("BEGIN TRANSACTION")
    try:
        conn.register("incoming_keys", keys)
        conn.execute(
            """
            DELETE FROM observations
            WHERE (station, CAST(observed_at AS DATE)) IN (
                SELECT station, partition_date FROM incoming_keys
            )
            """
        )
        payload = frame.drop(columns=["partition_date"])
        conn.register("incoming_rows", payload)
        conn.execute(
            """
            INSERT INTO observations (
                station, observed_at, temperature_2m,
                relative_humidity_2m, precipitation, wind_speed_10m
            )
            SELECT station, observed_at, temperature_2m,
                   relative_humidity_2m, precipitation, wind_speed_10m
            FROM incoming_rows
            """
        )
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.unregister("incoming_keys")
        conn.unregister("incoming_rows")

    log.info("loaded %d rows across %d partitions", len(frame), len(keys))
    return len(frame)
