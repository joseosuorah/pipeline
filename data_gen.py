import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from dataclasses import dataclass
from pathlib import Path
import duckdb


@dataclass
class DataGenConfig:
    output_dir: Path
    num_files: int
    rows_per_row_group: int
    row_groups_per_file: int
    base_timestamp: int = 1700000000  # epoch seconds
    seed: int = 42
    job_id: int = 0  # raw ingest job


def make_table(start_event_id: int, nrows: int, cfg: DataGenConfig, rng: np.random.Generator) -> pa.Table:
    event_id = np.arange(start_event_id, start_event_id + nrows, dtype=np.int64)
    device_id = rng.integers(0, 10_000, size=nrows, dtype=np.int32)

    # convert to numpy datetime64[s]
    ts = (cfg.base_timestamp + event_id).astype("datetime64[s]")

    sensor1 = rng.normal(loc=0.0, scale=1.0, size=nrows).astype("float32")
    sensor2 = rng.normal(loc=10.0, scale=5.0, size=nrows).astype("float32")
    tag = np.array(["raw"] * nrows, dtype=object)

    return pa.table({
        "event_id": event_id,
        "device_id": device_id,
        "ts": pa.array(ts),
        "sensor1": sensor1,
        "sensor2": sensor2,
        "tag": pa.array(tag),
    })


def generate_dataset(cfg: DataGenConfig):
    cfg.output_dir.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(cfg.seed)

    rows_per_file = cfg.rows_per_row_group * cfg.row_groups_per_file
    next_event_id = 0
    row_group_meta = []
    global_rg_id = 0

    for fno in range(cfg.num_files):
        table = make_table(next_event_id, rows_per_file, cfg, rng)
        file_path = cfg.output_dir / f"part_{fno:05d}.parquet"

        # Write with controlled row-group size
        pq.write_table(table, file_path, row_group_size=cfg.rows_per_row_group)

        # Record row-group metadata
        for rg_idx in range(cfg.row_groups_per_file):
            start = next_event_id + rg_idx * cfg.rows_per_row_group
            end = start + cfg.rows_per_row_group - 1
            row_group_meta.append((
                int(global_rg_id),
                int(cfg.job_id),
                str(file_path),
                int(rg_idx),
                int(start),
                int(end),
                int(cfg.rows_per_row_group),
            ))
            global_rg_id += 1

        next_event_id += rows_per_file

    # Create DuckDB catalog
    db_path = cfg.output_dir / "lineage.duckdb"
    con = duckdb.connect(str(db_path))
    con.execute("DROP TABLE IF EXISTS row_groups")
    con.execute("""
        CREATE TABLE row_groups (
            rg_id BIGINT,
            job_id INTEGER,
            file_path TEXT,
            row_group_index INTEGER,
            start_event_id BIGINT,
            end_event_id BIGINT,
            num_rows INTEGER
        )
    """)
    # use executemany for list of tuples
    con.executemany(
        "INSERT INTO row_groups VALUES (?, ?, ?, ?, ?, ?, ?)",
        row_group_meta
    )

    print(con.execute("SELECT COUNT(*) AS n_row_groups FROM row_groups").fetchdf())
    con.close()


if __name__ == "__main__":
    # For now, start with a modest dataset so your laptop doesn't die.
    cfg = DataGenConfig(
        output_dir=Path("data/raw"),
        num_files=50,              # increase later
        rows_per_row_group=5000,   # rows per RG
        row_groups_per_file=4      # RGs per file
    )
    generate_dataset(cfg)
    print("Dataset generation complete.")
