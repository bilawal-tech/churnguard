from __future__ import annotations

import argparse
import json
from datetime import date

from silver.settings import load_silver_settings
from silver.spark_session import build_spark
from silver.tables.customers import build_customers
from silver.tables.dims import build_dims
from silver.tables.facts import build_facts
from silver.tables.usage import build_usage
from silver.tables.lifecycle import build_lifecycle
from silver.tables.network import build_network


def _run_dims(spark, cfg, **_):
    return {k: {"rows_out": v, "status": "-"} for k, v in build_dims(spark, cfg).items()}


def _run_customers(spark, cfg, **kwargs):
    since_date = kwargs.get("since_date")
    return build_customers(
        spark,
        cfg,
        live_mode=since_date is not None,
        max_event_date=(
            kwargs.get("max_event_date") if since_date is not None else None
        ),
    )


def _run_usage(spark, cfg, **kwargs):
    return build_usage(spark, cfg, **kwargs)


def _run_facts(spark, cfg, **kwargs):
    return build_facts(spark, cfg, **kwargs)


def _run_lifecycle(spark, cfg, **kwargs):
    return build_lifecycle(spark, cfg, **kwargs)


def _run_network(spark, cfg, **kwargs):
    return build_network(spark, cfg, **kwargs)


def _run_dq(spark, cfg, **_):
    out = {}
    for f in sorted(cfg.dq_dir.glob("*.json")):
        d = json.loads(f.read_text(encoding="utf-8"))
        out[f.stem] = {"rows_out": d.get("rows_out", 0), "status": d.get("status", "-"), "problems": d.get("problems", "")}
    return out

TABLES = {
    "dims": _run_dims,
    "customers": _run_customers,
    "usage": _run_usage,
    "facts": _run_facts,
    "lifecycle": _run_lifecycle,
    "network": _run_network,
    "dq": _run_dq,
}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--table", default="all", help="all | " + " | ".join(TABLES))
    ap.add_argument("--config", default="config/config.yaml")
    ap.add_argument("--incremental", action="store_true")
    ap.add_argument("--since-date")
    ap.add_argument("--max-event-date")
    args = ap.parse_args()
    if args.incremental and not args.since_date:
        ap.error("--incremental requires --since-date")
    if args.since_date and not args.incremental:
        ap.error("--since-date requires --incremental")
    if args.since_date:
        try:
            args.since_date = date.fromisoformat(args.since_date).isoformat()
            if args.max_event_date:
                args.max_event_date = date.fromisoformat(
                    args.max_event_date
                ).isoformat()
        except ValueError as exc:
            ap.error(str(exc))
        if args.max_event_date and args.max_event_date < args.since_date:
            ap.error("--max-event-date must be on or after --since-date")
    cfg = load_silver_settings(config_path=args.config)
    names = list(TABLES) if args.table == "all" else [args.table]
    spark = build_spark("ChurnGuard-Silver", cfg)
    try:
        for name in names:
            for tbl, dq in TABLES[name](
                spark,
                cfg,
                since_date=args.since_date if args.incremental else None,
                max_event_date=args.max_event_date,
            ).items():
                print(f"{tbl:18s} rows_out={dq['rows_out']:>8,d} status={dq['status']} {dq.get('problems', '')}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()