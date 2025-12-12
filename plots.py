from dataclasses import dataclass
from pathlib import Path
import duckdb
import random
import time
import matplotlib.pyplot as plt


@dataclass
class PlotConfig:
    db_path: Path
    num_rca_queries: int = 50
    out_dir: Path = Path("figures")


def get_all_ancestors(con, start_child_rg_id: int):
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


def make_plots(cfg: PlotConfig):
    cfg.out_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(cfg.db_path))

    # Basic counts
    n_row_groups = con.execute("SELECT COUNT(*) FROM row_groups").fetchone()[0]
    n_edges = con.execute("SELECT COUNT(*) FROM lineage_edges").fetchone()[0]
    n_intervals = con.execute("SELECT COUNT(*) FROM compressed_intervals").fetchone()[0]
    n_templates = con.execute("SELECT COUNT(*) FROM templates").fetchone()[0]
    n_instances = con.execute("SELECT COUNT(*) FROM template_instances").fetchone()[0]

    # 1) Bar chart: counts of objects
    labels = ["RowGroups", "Edges", "Intervals", "Templates", "Instances"]
    values = [n_row_groups, n_edges, n_intervals, n_templates, n_instances]

    plt.figure()
    plt.bar(labels, values)
    plt.ylabel("Count")
    plt.title("System Objects: Size Overview")
    plt.xticks(rotation=30)
    plt.tight_layout()
    plt.savefig(cfg.out_dir / "size_overview.png")
    plt.close()

    # 2) Bar chart: compression ratios
    comp_labels = []
    comp_values = []

    if n_intervals > 0:
        comp_labels.append("Edges / Intervals")
        comp_values.append(n_edges / n_intervals)
    if n_templates > 0:
        comp_labels.append("Instances / Template")
        comp_values.append(n_instances / n_templates)

    if comp_labels:
        plt.figure()
        plt.bar(comp_labels, comp_values)
        plt.ylabel("Ratio (x)")
        plt.title("Compression Ratios")
        plt.tight_layout()
        plt.savefig(cfg.out_dir / "compression_ratios.png")
        plt.close()

    # 3) RCA latency distribution (ms) for last job’s row-groups
    last_job = con.execute("SELECT MAX(job_id) FROM row_groups").fetchone()[0]
    children = con.execute("""
        SELECT rg_id
        FROM row_groups
        WHERE job_id = ?
        ORDER BY rg_id
    """, [last_job]).fetchall()
    children = [r[0] for r in children]

    if children:
        sample_ids = random.sample(children, min(cfg.num_rca_queries, len(children)))
        timings_ms = []
        for rg_id in sample_ids:
            t0 = time.perf_counter()
            _ = get_all_ancestors(con, rg_id)
            t1 = time.perf_counter()
            timings_ms.append((t1 - t0) * 1000.0)

        # Histogram of RCA latencies
        plt.figure()
        plt.hist(timings_ms, bins=10)
        plt.xlabel("RCA latency (ms)")
        plt.ylabel("Frequency")
        plt.title("RCA Latency Distribution")
        plt.tight_layout()
        plt.savefig(cfg.out_dir / "rca_latency_hist.png")
        plt.close()

    con.close()
    print(f"Plots written to: {cfg.out_dir}")


if __name__ == "__main__":
    cfg = PlotConfig(
        db_path=Path("data/raw/lineage.duckdb")
    )
    make_plots(cfg)
    print("\nPlot generation complete.")
