# Incremental weather pipeline

[![CI](https://github.com/Bhanu047/weather-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Bhanu047/weather-pipeline/actions/workflows/ci.yml)

A small Airflow pipeline that pulls hourly weather observations for four
German cities, validates them, and loads them into a warehouse table. It
runs daily and is safe to re-run.

The pipeline itself is not the interesting part — it is about two hundred
lines. What this repo is actually for is the set of decisions underneath
it, which are the same ones I keep making on larger systems and which are
usually invisible in a finished pipeline. So the rest of this README is
mostly *why*, not *what*.

```
extract  →  quality gate  →  load  →  advance watermark
```

## Running it

```bash
pip install -r requirements-dev.txt
python -m src.pipeline.run          # first run backfills 30 days
python -m src.pipeline.run          # second run does almost nothing
pytest
```

No API key, no services to start. The warehouse is DuckDB in a local file.

Airflow is deliberately not in the default install — the CLI runs the same
code without it. `requirements-airflow.txt` adds it if you want the DAG.

## Why a watermark instead of Airflow catchup

Airflow's `catchup=True` will happily fire one task instance per missed
schedule interval. That works until the source has an outage, or you pause
the DAG for a week, or someone changes the schedule — then you get a
thundering herd of runs, each fetching one day.

Storing the watermark in the warehouse instead means the pipeline knows how
far it got regardless of what the scheduler thinks. A run that has been off
for a month issues one request for a capped window rather than thirty
requests. It also means I can move the DAG to a different orchestrator
without losing state.

The watermark is only ever moved forward, and only after the load commits.
Advancing it before the load is the failure that loses data quietly: the
run dies, the next run starts from the new watermark, and the gap is never
noticed until someone queries it months later.

## Why every run re-fetches the last three days

The upstream revises recent observations. If you only ever fetch data you
have not seen, you keep whatever value you happened to read first, and the
warehouse drifts away from the source in a way nothing alerts on.

Re-fetching a short trailing window costs almost nothing and keeps the
table converging on the truth. Three days is a guess tuned to this source;
on a system where I could measure revision lag I would set it from that.

This only works because the load is idempotent, which is the next decision.

## Why delete-then-insert rather than append

The load replaces every `(station, date)` partition present in the incoming
batch, inside one transaction. Same input, same result, however many times
it runs.

That is what makes a retry safe. A run that dies halfway through leaves the
warehouse in its previous state, and the retry rewrites the whole window.
With an append you would need to reason about which rows made it, which is
the kind of reasoning that goes wrong at 3am.

An upsert keyed on `(station, observed_at)` would also be correct. I chose
partition replacement because the partition is the natural unit here and
the windows are small. On a very wide table with a small change ratio I
would pick the merge instead.

## Why the quality gate can warn without failing

Two classes of problem, treated differently:

**Errors** stop the load. Duplicate keys mean the merge logic is wrong.
A temperature of 999°C means a unit mix-up or a sensor fault. Loading
either would corrupt the table, and no downstream consumer can recover
from that.

**Warnings** are logged and let through. A day with 18 hours instead of 24
is normal near the edge of the archive window. Blocking on it would mean
the pipeline halts every time the upstream is slightly behind, and a
pipeline that cries wolf gets its alerts muted, which is worse than not
having them.

The distinction I care about: does this data being wrong break something
downstream, or is it merely incomplete? Incomplete is usually fine and
self-heals on the next run. Wrong is not.

## Why the validate task has no retries

Everything else retries with exponential backoff, because the usual failure
is a flaky network. Validation is different — bad data will still be bad on
the second attempt, so retrying just delays the alert by fifteen minutes
and burns a worker slot.

## Schema notes

The grain is `(station, observed_at)`, one row per station-hour. `loaded_at`
is kept so you can tell when a row was last written, which is what you want
when someone asks why a number changed.

Raw Parquet is partitioned `station=x/date=y`. Partitioning by date first
would give fewer, larger files, which is better for scans; station-first is
better here because the most common access pattern during development is
"show me one city". On a real system I would partition by date and let the
query engine prune on station.

## What is missing

Deliberately, to keep this readable:

- No dbt layer. The transformations are thin enough that a modelling tool
  would be ceremony.
- No alerting. In production the quality report would go to Slack with the
  failing check names, not just a log line.
- No schema evolution handling. If the upstream adds a column, this ignores
  it. Handling that properly means a contract and a migration path, which
  is a bigger piece of work than this repo is trying to show.
- Four stations. The shape does not change at four hundred; the fetch would
  just need to be parallel and rate-limited.

## Layout

```
dags/weather_observations.py   Airflow DAG, task boundaries drawn on failure modes
src/pipeline/extract.py        API client and window arithmetic
src/pipeline/quality.py        Checks, split into errors and warnings
src/pipeline/load.py           Idempotent load and watermark handling
src/pipeline/run.py            CLI entry point, runs without Airflow
tests/test_pipeline.py         Window arithmetic and load idempotency
.github/workflows/ci.yml       pytest on Python 3.10, 3.11 and 3.12
```

Tests cover the window arithmetic and the idempotency of the load, because
that is where the bugs are. Nothing hits the network.
