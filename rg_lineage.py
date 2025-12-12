from dataclasses import dataclass
from pathlib import Path
import duckdb


@dataclass
class RgLineageConfig:
    db_path: Path
    parent_job_id: int = 0   # raw ingest
    child_job_id: int = 1    # first transform job


def create_rowgroup_lineage(cfg: RgLineageConfig):
    con = duckdb.connect(str(cfg.db_path))

    # 1) Sanity: show existing jobs and row_groups summary
    print("Existing jobs:")
    print(con.execute("SELECT * FROM jobs ORDER BY job_id").fetchdf())

    print("\nRow-groups per job:")
    print(con.execute("""
        SELECT job_id, COUNT(*) AS n_row_groups
        FROM row_groups
        GROUP BY job_id
        ORDER BY job_id
    """).fetchdf())

    # 2) Fetch all parent row-groups for parent_job_id
    parents = con.execute("""
        SELECT rg_id,
               file_path,
               row_group_index,
               start_event_id,
               end_event_id,
               num_rows
        FROM row_groups
        WHERE job_id = ?
        ORDER BY rg_id
    """, [cfg.parent_job_id]).fetchall()

    if not parents:
        raise RuntimeError(f"No row-groups found for parent_job_id={cfg.parent_job_id}")

    # 3) Find the next available rg_id
    max_rg_id = con.execute("SELECT COALESCE(MAX(rg_id), -1) FROM row_groups").fetchone()[0]
    next_rg_id = max_rg_id + 1

    print(f"\nMax existing rg_id = {max_rg_id}, starting new child rg_id from {next_rg_id}")

    # 4) Prepare new child row-groups (one child per parent, simple 1:1 lineage)
    new_rowgroups = []
    lineage_edges = []

    for (parent_rg_id,
         parent_file_path,
         parent_rg_index,
         start_event_id,
         end_event_id,
         num_rows) in parents:

        child_rg_id = next_rg_id

        # Simulated file path for child job's logical row-group
        child_file_path = f"job_{cfg.child_job_id}_rg_{child_rg_id}.parquet"

        # For now, we keep the same row_group_index=0 for all child groups
        child_rg_index = 0

        new_rowgroups.append((
            int(child_rg_id),
            int(cfg.child_job_id),
            child_file_path,
            int(child_rg_index),
            int(start_event_id),
            int(end_event_id),
            int(num_rows),
        ))

        lineage_edges.append((
            int(parent_rg_id),
            int(child_rg_id),
            int(cfg.parent_job_id),
            int(cfg.child_job_id),
        ))

        next_rg_id += 1

    # 5) Insert new child row-groups into row_groups table (USE executemany)
    con.executemany("""
        INSERT INTO row_groups (
            rg_id,
            job_id,
            file_path,
            row_group_index,
            start_event_id,
            end_event_id,
            num_rows
        )
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """, new_rowgroups)

    # 6) Create lineage_edges table (drop if exists to avoid duplicates on re-run)
    con.execute("DROP TABLE IF EXISTS lineage_edges")
    con.execute("""
        CREATE TABLE lineage_edges (
            parent_rg_id BIGINT,
            child_rg_id BIGINT,
            parent_job_id INTEGER,
            child_job_id INTEGER
        )
    """)

    # 7) Insert lineage edges (USE executemany)
    con.executemany("""
        INSERT INTO lineage_edges (
            parent_rg_id,
            child_rg_id,
            parent_job_id,
            child_job_id
        )
        VALUES (?, ?, ?, ?)
    """, lineage_edges)

    # 8) Show summary after insertion
    print("\nAfter creating child row-groups and lineage:")

    print("\nRow-groups per job:")
    print(con.execute("""
        SELECT job_id, COUNT(*) AS n_row_groups
        FROM row_groups
        GROUP BY job_id
        ORDER BY job_id
    """).fetchdf())

    print("\nSample lineage edges (first 10):")
    print(con.execute("""
        SELECT *
        FROM lineage_edges
        ORDER BY parent_rg_id
        LIMIT 10
    """).fetchdf())

    con.close()


if __name__ == "__main__":
    cfg = RgLineageConfig(
        db_path=Path("data/raw/lineage.duckdb")
    )
    create_rowgroup_lineage(cfg)
    print("\nRow-group lineage setup complete.")
