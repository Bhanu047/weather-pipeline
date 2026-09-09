"""Tests for the parts that are easy to get wrong.

Deliberately no test that hits the API. The window arithmetic and the
idempotency of the load are where the bugs live, and both are testable
without a network.
"""

from __future__ import annotations

import datetime as dt

import pandas as pd
import pytest

from src.pipeline import extract, load, quality

TODAY = dt.date(2026, 6, 15)
YESTERDAY = dt.date(2026, 6, 14)


class TestResolveWindow:
    def test_first_run_backfills_capped_window(self):
        window = extract.resolve_window(None, TODAY, max_backfill_days=30)
        assert window.end == YESTERDAY
        assert len(window.partitions) == 30

    def test_never_requests_today(self):
        # Today is a partial day at the source; asking for it produces data
        # that looks complete and is not.
        window = extract.resolve_window(None, TODAY)
        assert window.end < TODAY

    def test_reprocesses_lookback_days(self):
        window = extract.resolve_window(dt.date(2026, 6, 10), TODAY, lookback_days=3)
        assert window.start == dt.date(2026, 6, 8)
        assert window.end == YESTERDAY

    def test_returns_none_when_current(self):
        # Watermark at yesterday with lookback 1 leaves nothing to fetch.
        assert extract.resolve_window(dt.date(2026, 6, 20), TODAY, lookback_days=1) is None

    def test_caps_a_long_backfill(self):
        window = extract.resolve_window(
            dt.date(2020, 1, 1), TODAY, lookback_days=1, max_backfill_days=10
        )
        assert len(window.partitions) == 10

    def test_rejects_inverted_window(self):
        with pytest.raises(ValueError):
            extract.Window(dt.date(2026, 1, 2), dt.date(2026, 1, 1))


def _frame(rows: int = 24, station: str = "berlin", start: str = "2026-06-01") -> pd.DataFrame:
    return pd.DataFrame(
        {
            "station": [station] * rows,
            "observed_at": pd.date_range(start, periods=rows, freq="h", tz="UTC"),
            "temperature_2m": [15.0] * rows,
            "relative_humidity_2m": [60.0] * rows,
            "precipitation": [0.0] * rows,
            "wind_speed_10m": [10.0] * rows,
        }
    )


class TestQuality:
    def test_clean_batch_passes(self):
        assert quality.run_all(_frame()).ok

    def test_empty_batch_fails(self):
        assert not quality.run_all(pd.DataFrame()).ok

    def test_duplicate_keys_fail(self):
        doubled = pd.concat([_frame(), _frame()], ignore_index=True)
        report = quality.run_all(doubled)
        assert not report.ok
        assert any(r.name == "no_duplicate_keys" for r in report.failures)

    def test_impossible_temperature_fails(self):
        frame = _frame()
        frame.loc[0, "temperature_2m"] = 999.0
        report = quality.run_all(frame)
        assert not report.ok

    def test_short_day_warns_but_does_not_block(self):
        # Partial days near the archive edge are normal. Warn, do not stop.
        report = quality.run_all(_frame(rows=18))
        assert report.ok
        assert any(r.name == "completeness" for r in report.failures)


class TestLoadIdempotency:
    def test_reload_does_not_duplicate(self, tmp_path):
        conn = load.connect(tmp_path / "w.duckdb")
        frame = _frame()

        load.load(conn, frame)
        first = conn.execute("SELECT count(*) FROM observations").fetchone()[0]

        load.load(conn, frame)
        second = conn.execute("SELECT count(*) FROM observations").fetchone()[0]

        assert first == second == 24

    def test_reload_replaces_revised_values(self, tmp_path):
        conn = load.connect(tmp_path / "w.duckdb")
        load.load(conn, _frame())

        revised = _frame()
        revised["temperature_2m"] = 20.0
        load.load(conn, revised)

        temps = conn.execute("SELECT DISTINCT temperature_2m FROM observations").fetchall()
        assert temps == [(20.0,)]

    def test_load_leaves_other_partitions_alone(self, tmp_path):
        conn = load.connect(tmp_path / "w.duckdb")
        load.load(conn, _frame(start="2026-06-01"))
        load.load(conn, _frame(start="2026-06-02"))

        load.load(conn, _frame(start="2026-06-01"))
        total = conn.execute("SELECT count(*) FROM observations").fetchone()[0]
        assert total == 48

    def test_watermark_never_moves_backwards(self, tmp_path):
        conn = load.connect(tmp_path / "w.duckdb")
        load.write_watermark(conn, "p", dt.date(2026, 6, 10))
        load.write_watermark(conn, "p", dt.date(2026, 6, 1))
        assert load.read_watermark(conn, "p") == dt.date(2026, 6, 10)
