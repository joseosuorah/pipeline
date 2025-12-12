from dataclasses import dataclass
from pathlib import Path
import duckdb


@dataclass
class RcaConfig:
    db_path: Path


def get_direct_parents(con, child_rg_id: int):
    """
    Return all direct parents of a given child row-group.
    """
    rows = con.execute("""
        SELECT
            le.parent_rg_id,
            le.child_rg_id,
            le.parent_job_id,
            le.child_job_id
        FROM lineage_edges AS le
        WHERE le.child_rg_id = ?
    """, [child_rg_id]).fetchall()

    return rows


def get_all_ancestors(con, start_child_rg_id: int):
    """
    Walk backwards through lineage_edges to find all ancestor row-groups.
    Returns a list of (ancestor_rg_id, ancestor_job_id).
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


def demo_rca(cfg: RcaConfig):
    con = duckdb.connect(str(cfg.db_path))

    # 1) Look at some lineage edges to pick a sample child_rg_id
    print("Sample lineage edges (first 5):")
    sample_edges = con.execute("""
        SELECT parent_rg_id, child_rg_id, parent_job_id, child_job_id
        FROM lineage_edges
        ORDER BY parent_rg_id
        LIMIT 5
    """).fetchall()
    for row in sample_edges:
        print(row)

    if not sample_edges:
        print("No lineage_edges found. Did you run rg_lineage.py?")
        return

    # Take the first child_rg_id from the sample
    sample_child_rg_id = sample_edges[0][1]
    print(f"\nRunning RCA for child_rg_id = {sample_child_rg_id}\n")

    # 2) Direct parents
    direct_parents = get_direct_parents(con, sample_child_rg_id)
    print("Direct parents:")
    for parent_rg_id, child_rg_id, parent_job_id, child_job_id in direct_parents:
        print(f"  child_rg_id={child_rg_id} (job {child_job_id}) <- parent_rg_id={parent_rg_id} (job {parent_job_id})")

    # 3) All ancestors (multi-hop)
    ancestors = get_all_ancestors(con, sample_child_rg_id)
    print("\nAll ancestors (walking back until sources):")
    if not ancestors:
        print("  (No ancestors found; this node is a source.)")
    else:
        for ancestor_rg_id, ancestor_job_id in ancestors:
            print(f"  ancestor_rg_id={ancestor_rg_id} (job {ancestor_job_id})")

    con.close()


if __name__ == "__main__":
    cfg = RcaConfig(
        db_path=Path("data/raw/lineage.duckdb")
    )
    demo_rca(cfg)
    print("\nRCA demo complete.")
