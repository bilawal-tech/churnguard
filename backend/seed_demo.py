from __future__ import annotations

import os

import pyarrow as pa
import pyarrow.dataset as ds
from sqlalchemy import select

from backend.db import create_database_engine, create_session_factory
from backend.models import Base, User
from backend.security import hash_password
from backend.settings import Settings


def main() -> None:
    # Demo accounts only; do not use these accounts in production.
    settings = Settings()
    password = os.environ.get("DEMO_PASSWORD")
    if not password:
        raise RuntimeError("Set DEMO_PASSWORD before creating demo accounts")

    team_dataset_path = settings.SILVER_DIR / settings.DIM_FIELD_TEAM_DATASET
    if not team_dataset_path.exists():
        raise RuntimeError(f"Field-team dataset not found: {team_dataset_path}")
    try:
        dataset = ds.dataset(str(team_dataset_path), format="parquet")
        if "team_id" not in dataset.schema.names:
            raise RuntimeError("Field-team dataset is missing its team_id column")
        field_teams = dataset.to_table(columns=["team_id"]).column("team_id").to_pylist()
    except (OSError, pa.ArrowException, ValueError):
        raise RuntimeError("Could not read the field-team dataset") from None
    if "FT0101" not in field_teams:
        raise RuntimeError("FT0101 is not present in the field-team dataset")

    accounts = [
        ("FT0101", "Demo Field Team", "field"),
        ("RT01", "Demo Retention Team", "retention"),
        ("MG01", "Demo Management", "management"),
    ]
    engine = create_database_engine(settings)
    try:
        Base.metadata.create_all(engine)
        session_factory = create_session_factory(engine)
        with session_factory() as session:
            existing_ids = set(
                session.scalars(
                    select(User.team_id).where(User.team_id.in_([item[0] for item in accounts]))
                ).all()
            )
            if existing_ids:
                raise RuntimeError(
                    "Demo accounts already exist: " + ", ".join(sorted(existing_ids))
                )
            password_hash = hash_password(password)
            session.add_all(
                [
                    User(
                        team_id=team_id,
                        name=name,
                        role=role,
                        password_hash=password_hash,
                    )
                    for team_id, name, role in accounts
                ]
            )
            session.commit()
    finally:
        engine.dispose()
    print("Demo accounts created: FT0101, RT01, MG01")


if __name__ == "__main__":
    main()
