from __future__ import annotations

import argparse
import shutil
from pathlib import Path

from sqlalchemy import delete
from sqlalchemy import inspect as inspect_database

from backend.db import create_database_engine, create_session_factory
from backend.models import AlertAudit, AlertState
from backend.settings import Settings
from demo.common import backup_dir, read_state, restore_backups


def cleanup(data_dir: Path = Path("data/ui")) -> None:
    data_dir = Path(data_dir)
    backup = backup_dir(data_dir)
    if not backup.exists():
        print("nothing to clean up")
        return

    state = read_state(data_dir)
    alert_ids = set(state.get("alert_ids", []))
    if state.get("alert_id"):
        alert_ids.add(state["alert_id"])
    alert_ids.update(
        item["alert_id"]
        for item in state.get("towers", [])
        if item.get("alert_id")
    )

    restore_backups(data_dir)
    if alert_ids:
        settings = Settings()
        engine = create_database_engine(settings)
        try:
            existing_tables = set(inspect_database(engine).get_table_names())
            models = (
                (AlertAudit, "alert_audit"),
                (AlertState, "alert_state"),
            )
            deletions = [
                delete(model).where(model.alert_id.in_(alert_ids))
                for model, table_name in models
                if table_name in existing_tables
            ]
            if deletions:
                session_factory = create_session_factory(engine)
                with session_factory() as session:
                    for statement in deletions:
                        session.execute(statement)
                    session.commit()
        finally:
            engine.dispose()
    shutil.rmtree(backup)
    print("Demo parquet files restored and demo alert database rows removed.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Restore original demo data and remove demo alert state.")
    parser.add_argument("--data-dir", type=Path, default=Path("data/ui"))
    args = parser.parse_args()
    cleanup(args.data_dir)


if __name__ == "__main__":
    main()
