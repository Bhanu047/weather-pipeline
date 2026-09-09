"""Quality gates that run before anything is published.

The rule this module exists to enforce: bad data does not reach the
warehouse. Checks return a report rather than raising, so a caller can
decide whether a given failure is fatal or merely worth logging. In
practice the DAG treats any `severity="error"` result as fatal.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import pandas as pd

# Physically plausible bounds. Anything outside these is a sensor fault or a
# unit mix-up, not weather.
BOUNDS = {
    "temperature_2m": (-60.0, 60.0),
    "relative_humidity_2m": (0.0, 100.0),
    "precipitation": (0.0, 500.0),
    "wind_speed_10m": (0.0, 250.0),
}

EXPECTED_HOURS_PER_DAY = 24


@dataclass
class CheckResult:
    name: str
    passed: bool
    severity: str  # "error" or "warning"
    detail: str = ""


@dataclass
class Report:
    results: list[CheckResult] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not any(r.severity == "error" and not r.passed for r in self.results)

    @property
    def failures(self) -> list[CheckResult]:
        return [r for r in self.results if not r.passed]

    def summary(self) -> str:
        if self.ok and not self.failures:
            return f"all {len(self.results)} checks passed"
        lines = [f"{len(self.failures)} of {len(self.results)} checks failed:"]
        for r in self.failures:
            lines.append(f"  [{r.severity}] {r.name}: {r.detail}")
        return "\n".join(lines)


def check_not_empty(frame: pd.DataFrame) -> CheckResult:
    return CheckResult(
        name="not_empty",
        passed=not frame.empty,
        severity="error",
        detail="" if not frame.empty else "no rows extracted",
    )


def check_no_duplicate_keys(frame: pd.DataFrame) -> CheckResult:
    """(station, observed_at) is the grain. Duplicates mean the merge is wrong."""
    if frame.empty:
        return CheckResult("no_duplicate_keys", True, "error")
    dupes = frame.duplicated(subset=["station", "observed_at"]).sum()
    return CheckResult(
        name="no_duplicate_keys",
        passed=dupes == 0,
        severity="error",
        detail="" if dupes == 0 else f"{dupes} duplicate (station, observed_at) rows",
    )


def check_within_bounds(frame: pd.DataFrame) -> list[CheckResult]:
    out: list[CheckResult] = []
    for column, (low, high) in BOUNDS.items():
        if column not in frame.columns:
            out.append(CheckResult(f"bounds:{column}", False, "error", "column missing"))
            continue
        series = frame[column].dropna()
        bad = ((series < low) | (series > high)).sum()
        out.append(
            CheckResult(
                name=f"bounds:{column}",
                passed=bad == 0,
                severity="error",
                detail="" if bad == 0 else f"{bad} values outside [{low}, {high}]",
            )
        )
    return out


def check_completeness(frame: pd.DataFrame, tolerance: float = 0.05) -> CheckResult:
    """Warn when a day is missing hours.

    A warning rather than an error on purpose. Partial days are common near
    the edge of the archive window and blocking on them would mean the
    pipeline stops every time the upstream is slightly behind.
    """
    if frame.empty:
        return CheckResult("completeness", False, "warning", "no rows")

    counts = (
        frame.assign(day=frame["observed_at"].dt.date)
        .groupby(["station", "day"])
        .size()
    )
    threshold = EXPECTED_HOURS_PER_DAY * (1 - tolerance)
    short = counts[counts < threshold]
    return CheckResult(
        name="completeness",
        passed=short.empty,
        severity="warning",
        detail="" if short.empty else f"{len(short)} station-days below {threshold:.0f} hours",
    )


def check_null_rate(frame: pd.DataFrame, max_null_rate: float = 0.10) -> list[CheckResult]:
    out: list[CheckResult] = []
    if frame.empty:
        return out
    for column in BOUNDS:
        if column not in frame.columns:
            continue
        rate = frame[column].isna().mean()
        out.append(
            CheckResult(
                name=f"null_rate:{column}",
                passed=rate <= max_null_rate,
                severity="warning",
                detail="" if rate <= max_null_rate else f"{rate:.1%} null",
            )
        )
    return out


def run_all(frame: pd.DataFrame) -> Report:
    results = [
        check_not_empty(frame),
        check_no_duplicate_keys(frame),
        check_completeness(frame),
        *check_within_bounds(frame),
        *check_null_rate(frame),
    ]
    return Report(results=results)
