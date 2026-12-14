# Step 29: live pipeline

The live runner is deliberately separate from the existing batch commands. It
does not edit `config/config.yaml`, reset simulator state, or truncate existing
raw event files. New Silver fact partitions are written under
`data/silver/_incremental/`; existing Silver history remains in place. Gold
and downstream readers merge those partitions and deduplicate by `event_id`.
The simulator rejects `--reset` in live mode.

## PowerShell (Windows)

From the project root:

```powershell
.\venv\Scripts\Activate.ps1
python -m live.run_live --dry-run
python -m live.run_live --cycles 1 --seconds-per-day 600
python -m live.report
```

`--cycles` defaults to 1. `--seconds-per-day` defaults to 600 and governs the
simulator clock (four six-hour bands per day). `--skip-stage` accepts one or
more stage names; for example:

```powershell
python -m live.run_live --cycles 2 --skip-stage tower_ml tower_tables
```

For a bounded, no-sleep catch-up, first inspect the full plan without executing
any stages:

```powershell
python -m live.run_live --catch-up-to 2026-10-02 --dry-run
```

Catch-up is limited to 90 new calendar days by default; `--max-days` changes
that cap. It plans one simulator/replay/consumer/bronze-sync pass, one Silver
pass over the inclusive new-date range, and one pass of the scoring and UI
stages for the final date. The simulator is configured with zero wait.
To execute after reviewing the plan:

```powershell
python -m live.run_live --catch-up-to 2026-10-02
```

### Resuming an interrupted catch-up

The runner saves `mode`, `catch_up_from`, `catch_up_to`, `days`,
`target_index`, and `next_stage` in `data/live/run_state.json`. If a catch-up
stops, rerun it with the same `--catch-up-to`; use `--dry-run` first to inspect
the resume point. Stages before `next_stage` are not repeated. The
runner resumes the saved inclusive range and date-specific scoring stages.
Changing `--catch-up-to`, or having an incomplete non-catch-up cycle, remains
blocked. Older catch-up state using `since_date` and `as_of_date` is accepted
when its saved range is usable. If the start date cannot be recovered, the
runner reports a blocker instead of guessing; add the original `catch_up_from`
(or legacy `since_date`) and rerun the same target.

In incremental mode, `customer_events` and `profile_events` are rebuilt from
all Bronze history through the inclusive `--max-event-date`; `dim_customer` is
then rebuilt from those capped tables. Other incremental fact outputs write
only partitions in the requested date range, while derived Silver tables are
rebuilt from the combined history.

The runner checks for `data/ui/_demo_backup` and refuses to start while it
exists. `data/live/run_state.json` records the in-progress stage so a later run
can resume after a failed stage. `data/live/metrics.jsonl` is append-only.

The replay and consumer can also be run independently in follow mode:

```powershell
python -m ingestion.replay --follow --poll-seconds 1
python -m ingestion.consumer --follow --poll-seconds 2
```

These are real Kafka/S3 clients when run; this implementation task did not
start them or make any Kafka/S3 calls. `Ctrl+C` stops the loops; the replay
checkpoints completed byte ranges and the consumer commits only uploaded
batches.

## WSL (Ubuntu-22.04)

The Windows orchestrator invokes these compute stages through the existing
WSL virtual environment. For a manual compute-only run, after simulator,
replay, consumer, and bronze sync have completed, use:

```bash
source ~/venvs/churnguard/bin/activate
cd '/mnt/c/Users/HM Traders/Desktop/Netsol/Projects/churnguard'
python -m silver.run --incremental --since-date FIRST_NEW_DATE --max-event-date FINAL_DATE
python -m gold.run --scoring --scoring-date FINAL_DATE
python -m churn_model.train --score-only --scoring-date FINAL_DATE
python -m tower_alerts.run --as-of-date FINAL_DATE
python -m tower_ml.train --score-only --as-of-date FINAL_DATE
```

Do not run these manually as well as the orchestrated catch-up. The
orchestrator handles the Windows customer/tower UI tables after the WSL stages.
Catch-up scores with the existing churn model; it does not retrain for newly
available label cutoffs. To create updated training labels and retrain as a
separate, deliberate operation, run `python -m gold.run` and then
`python -m churn_model.train --scoring-date FINAL_DATE` in WSL.

Run `python -m silver.verify_incremental` in WSL to compare a temporary
five-day full fixture with a two-day base plus a three-day incremental range,
and verify an out-of-range partition survives. It starts local Spark and writes
only inside a temporary directory; it was not run as part of this task.

## Stages and outputs

Each normal orchestrator cycle runs: simulator (four live bands) -> JSONL replay ->
Kafka consumer -> Windows `bronze_sync --since-date` -> WSL Silver incremental
-> Gold scoring -> churn score-only -> WSL tower alerts and tower-ML scoring
-> Windows customer tables -> Windows tower tables -> UI output verification.
Every completed stage appends start/end timestamps, duration, event count, and
throughput to `data/live/metrics.jsonl`. Cycle timing is wall-clock based:
`latency_seconds` is the interval from simulator completion to UI-data
completion, while `total_cycle_seconds` is simulator start to UI-data
completion. Simulator generation time excludes the configured
`--seconds-per-day` wait; the intentional wait is reported separately.
`ui_data` has no meaningful event throughput and reports `n/a`. The report
continues to accept older metrics lines; old event-time-derived latency values
are not used. Use `python -m live.report` for per-stage and cycle summaries.

The historical batch commands remain their default modes. For Silver,
`--incremental --since-date YYYY-MM-DD` lists only matching Bronze `dt=`
partitions and writes changed fact partitions to the incremental sidecar;
small derived tables are rebuilt from the combined Silver facts. DQ,
imputation, orphan flags, and `event_id` deduplication are still applied.
`--max-event-date` allows live dates past the historical simulation end date
without changing config.

Gold scoring defaults to `2026-09-27`; the orchestrator supplies the cycle date.
Historical labels are created only for cutoffs with the full 60-day outcome
window in the available data. Live cycles score only: churn score-only loads
`data/models/churn_model.joblib`, does not retrain, and atomically publishes
`data/ui/churn_scores.parquet`. Rank-based zones are unchanged. Score-only mode
does not calculate ROC-AUC, and the model is not retrained in live mode.
Tower-ML score-only mode reads a 30-day feature window plus one context day
when per-tower context is complete; sparse metrics/usage fall back to the
full-history read to preserve scores.

## Blockers and limits

- Customer tables now merge the incremental Silver sidecar.
- **BLOCKER:** `ui/app.py` was not edited under the same restriction, so the
  sidebar "Last updated" caption is not wired. `ui/data.py` cache TTL is 60
  seconds.
- **BLOCKER:** `tower_ml` now saves an artifact when its existing training mode
  is explicitly run and offers score-only mode, but live scoring requires an
  existing `data/models/tower_model.joblib`. No model training was run.
- **BLOCKER:** Tower alerts and tower tables are still full-history rebuilds
  capped at the requested as-of date. Their live runtime was not measured;
  expect the existing full recalculation cost each cycle.
- **BLOCKER:** S3/Kafka connectivity, WSL/Spark interoperability, installed
  model artifacts, and the real data/UI handoff were not executed or inferred.
  Verify them in the target environment before starting the live runner.
- The multi-day Silver equality/preservation verification was not run because
  Spark execution was explicitly prohibited.

No new towers or users are introduced. Simulator-internal lifecycle logic is
unchanged. Existing internal ground-truth fields are not added as model
features; the churn model scores only its stored feature list.
