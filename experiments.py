from dataclasses import dataclass
from pathlib import Path
import duckdb
import random
import time


@dataclass
class ExperimentConfig:
    db_path: Path
    num_rca_queries: int = 20


def get_all_ancestors(con, start_child_rg_id: int):
    """
    Same logic as in rca.py, copied here for convenience.
    """
    visited = set()
    frontier = [start_child_rg_id]
    ancestors = []

    while frontier:
        next_frontier = []
        for child_rg_id in frontier:
            parents = con.execute("""
                SELECT parent_rg_id, parent_job_id
                FROM lineage_edges
                WHERE child_rg_id = ?
            """, [child_rg_id]).fetchall()

            for parent_rg_id, parent_job_id in parents:
                if parent_rg_id not in visited:
                    visited.add(parent_rg_id)
                    ancestors.append((parent_rg_id, parent_job_id))
                    next_frontier.append(parent_rg_id)

        frontier = next_frontier

    return ancestors


def run_experiments(cfg: ExperimentConfig):
    con = duckdb.connect(str(cfg.db_path))

    print("=== Basic Size Stats ===")
    n_row_groups = con.execute("SELECT COUNT(*) FROM row_groups").fetchone()[0]
    n_edges = con.execute("SELECT COUNT(*) FROM lineage_edges").fetchone()[0]
    n_intervals = con.execute("SELECT COUNT(*) FROM compressed_intervals").fetchone()[0]
    n_templates = con.execute("SELECT COUNT(*) FROM templates").fetchone()[0]
    n_instances = con.execute("SELECT COUNT(*) FROM template_instances").fetchone()[0]

    print(f"Row-groups: {n_row_groups}")
    print(f"Lineage edges: {n_edges}")
    print(f"Compressed intervals: {n_intervals}")
    print(f"Templates: {n_templates}")
    print(f"Template instances: {n_instances}")

    if n_intervals > 0:
        print(f"Edges / intervals: {n_edges / n_intervals:.2f}x")
    if n_templates > 0:
        print(f"Instances / template: {n_instances / n_templates:.2f}x")

    print("\nRow-groups per job:")
    print(con.execute("""
        SELECT job_id, COUNT(*) AS n
        FROM row_groups
        GROUP BY job_id
        ORDER BY job_id
    """).fetchdf())

    print("\n=== RCA Latency Experiments ===")

    # pick some child rg_ids from the last job
    last_job = con.execute("SELECT MAX(job_id) FROM row_groups").fetchone()[0]
    children = con.execute("""
        SELECT rg_id
        FROM row_groups
        WHERE job_id = ?
        ORDER BY rg_id
    """, [last_job]).fetchall()
    children = [r[0] for r in children]

    if not children:
        print("No row-groups in last job, cannot run RCA tests.")
        con.close()
        return

    sample_ids = random.sample(children, min(cfg.num_rca_queries, len(children)))

    timings = []
    for rg_id in sample_ids:
        t0 = time.perf_counter()
        ancestors = get_all_ancestors(con, rg_id)
        t1 = time.perf_counter()
        timings.append(t1 - t0)
        print(f"RCA for child_rg_id={rg_id}: {len(ancestors)} ancestors, { (t1 - t0)*1000:.3f} ms")

    avg = sum(timings) / len(timings)
    print(f"\nAverage RCA latency over {len(timings)} queries: {avg*1000:.3f} ms")

    con.close()


if __name__ == "__main__":
    cfg = ExperimentConfig(
        db_path=Path("data/raw/lineage.duckdb"),
        num_rca_queries=20
    )
    run_experiments(cfg)
    print("\nExperiments complete.")
