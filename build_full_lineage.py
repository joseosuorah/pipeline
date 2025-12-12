from dataclasses import dataclass
from pathlib import Path
import duckdb


@dataclass
class FullLineageConfig:
    db_path: Path


def propagate_once(con, parent_job_id: int, child_job_id: int):
    """
    Take all row-groups from parent_job_id and create corresponding
    child row-groups for child_job_id, with 1:1 lineage edges.
    """
    # Fetch parent row-groups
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
    """, [parent_job_id]).fetchall()

    if not parents:
        raise RuntimeError(f"No parent row-groups for job {parent_job_id}")

    # Next global rg_id
    max_rg_id = con.execute("SELECT COALESCE(MAX(rg_id), -1) FROM row_groups").fetchone()[0]
    next_rg_id = max_rg_id + 1

    new_rowgroups = []
    lineage_edges = []

    for (parent_rg_id,
         parent_file_path,
         parent_rg_index,
         start_event_id,
         end_event_id,
         num_rows) in parents:

        child_rg_id = next_rg_id
        child_file_path = f"job_{child_job_id}_rg_{child_rg_id}.parquet"
        child_rg_index = 0  # simplified

        new_rowgroups.append((
            int(child_rg_id),
            int(child_job_id),
            child_file_path,
            int(child_rg_index),
            int(start_event_id),
            int(end_event_id),
            int(num_rows),
        ))

        lineage_edges.append((
            int(parent_rg_id),
            int(child_rg_id),
            int(parent_job_id),
            int(child_job_id),
        ))

        next_rg_id += 1

    # Insert new row-groups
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

    # Insert lineage edges
    con.executemany("""
        INSERT INTO lineage_edges (
            parent_rg_id,
            child_rg_id,
            parent_job_id,
            child_job_id
        )
        VALUES (?, ?, ?, ?)
    """, lineage_edges)

    print(f"Propagated {len(parents)} row-groups: job {parent_job_id} → job {child_job_id}")


def build_full_chain(cfg: FullLineageConfig):
    con = duckdb.connect(str(cfg.db_path))

    # Make sure lineage_edges exists (don't drop it, just create if needed)
    con.execute("""
        CREATE TABLE IF NOT EXISTS lineage_edges (
            parent_rg_id BIGINT,
            child_rg_id BIGINT,
            parent_job_id INTEGER,
            child_job_id INTEGER
        )
    """)

    # See available jobs
    jobs = con.execute("SELECT job_id FROM jobs ORDER BY job_id").fetchall()
    job_ids = [j[0] for j in jobs]
    print("Jobs in DAG:", job_ids)

    # Chain through all consecutive pairs: 0->1, 1->2, 2->3,...
    for i in range(len(job_ids) - 1):
        parent_job_id = job_ids[i]
        child_job_id = job_ids[i + 1]
        propagate_once(con, parent_job_id, child_job_id)

    # Summary
    print("\nRow-groups per job after full propagation:")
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
        ORDER BY parent_rg_id, child_rg_id
        LIMIT 10
    """).fetchdf())

    con.close()


if __name__ == "__main__":
    cfg = FullLineageConfig(
        db_path=Path("data/raw/lineage.duckdb")
    )
    build_full_chain(cfg)
    print("\nFull multi-job lineage build complete.")
