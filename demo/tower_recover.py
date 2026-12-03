from __future__ import annotations

import argparse
from pathlib import Path

from demo.common import read_parquet, restore_dtypes, write_parquet


def tower_recover(tower: str, data_dir: Path = Path("data/ui")) -> None:
    data_dir = Path(data_dir)
    original = read_parquet(data_dir, "tower_status.parquet")
    if "tower_id" not in original.columns:
        raise ValueError("tower_status must contain tower_id")
    matches = original["tower_id"].eq(tower)
    if not matches.any():
        raise ValueError(f"Tower not found in tower_status: {tower}")
    for column, value in (("status", "WORKING"), ("health", "HEALTHY")):
        if column in original.columns:
            original.loc[matches, column] = value
    write_parquet(restore_dtypes(original, read_parquet(data_dir, "tower_status.parquet")), data_dir / "tower_status.parquet")
    print(f"Tower {tower} status set to WORKING (health HEALTHY). Alert unchanged; team must resolve it.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Restore tower status without changing its alert.")
    parser.add_argument("--tower", required=True, help="Tower ID to mark WORKING")
    parser.add_argument("--data-dir", type=Path, default=Path("data/ui"))
    args = parser.parse_args()
    tower_recover(args.tower, args.data_dir)


if __name__ == "__main__":
    main()
