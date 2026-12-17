from __future__ import annotations

import uuid

import pyarrow as pa
import pyarrow.parquet as pq
from sqlalchemy import select

from backend import seed_demo
from backend.db import create_database_engine, create_session_factory
from backend.models import Base, User
from backend.security import hash_password, verify_password
from backend.settings import Settings


def test_seed_demo_updates_existing_accounts_without_creating_accounts(
    tmp_path, monkeypatch, capsys
):
    silver_dir = tmp_path / "silver"
    field_team_dir = silver_dir / "dim_field_team"
    field_team_dir.mkdir(parents=True)
    pq.write_table(
        pa.Table.from_pylist([{"team_id": "FT0101"}]),
        field_team_dir / "part-0.parquet",
    )
    db_path = tmp_path / "demo.sqlite"
    settings = Settings(
        _env_file=None,
        DATABASE_URL=f"sqlite:///{db_path.as_posix()}",
        JWT_SECRET="test-only-jwt-secret-long-enough-for-32-bytes",
        SILVER_DIR=silver_dir,
    )
    monkeypatch.setattr(seed_demo, "Settings", lambda: settings)
    new_password = f"Updated-{uuid.uuid4().hex}8Z"
    old_password = f"Before-{uuid.uuid4().hex}2B"
    monkeypatch.setenv("DEMO_PASSWORD", new_password)

    engine = create_database_engine(settings)
    try:
        Base.metadata.create_all(engine)
        factory = create_session_factory(engine)
        with factory() as session:
            session.add_all(
                [
                    User(
                        team_id=team_id,
                        name=name,
                        role=role,
                        password_hash=hash_password(old_password),
                    )
                    for team_id, name, role in (
                        ("FT0101", "Demo Field Team", "field"),
                        ("RT01", "Demo Retention Team", "retention"),
                        ("MG01", "Demo Management", "management"),
                    )
                ]
            )
            session.commit()
    finally:
        engine.dispose()

    seed_demo.main()

    engine = create_database_engine(settings)
    try:
        factory = create_session_factory(engine)
        with factory() as session:
            users = session.scalars(select(User).order_by(User.team_id)).all()
            assert [user.team_id for user in users] == ["FT0101", "MG01", "RT01"]
            assert all(verify_password(new_password, user.password_hash) for user in users)
            assert all(not verify_password(old_password, user.password_hash) for user in users)
    finally:
        engine.dispose()

    output = capsys.readouterr().out
    assert "Demo account passwords updated" in output
    assert new_password not in output
    assert old_password not in output
