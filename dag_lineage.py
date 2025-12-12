from dataclasses import dataclass
from pathlib import Path
import duckdb


@dataclass
class JobDagConfig:
    db_path: Path
    num_jobs: int = 6   # including job 0 (raw ingest)


def init_jobs_and_edges(cfg: JobDagConfig):
    # Connect to existing DuckDB created in Step 1
    con = duckdb.connect(str(cfg.db_path))

    # 1) Create jobs table
    con.execute("DROP TABLE IF EXISTS jobs")
    con.execute("""
        CREATE TABLE jobs (
            job_id INTEGER,
            job_name TEXT,
            job_type TEXT
        )
    """)

    # Define simple names/types for demonstration
    job_rows = []
    for job_id in range(cfg.num_jobs):
        if job_id == 0:
            name = "raw_ingest"
            jtype = "source"
        elif job_id == cfg.num_jobs - 1:
            name = f"job_{job_id}_export"
            jtype = "sink"
        else:
            name = f"job_{job_id}"
            jtype = "transform"

        job_rows.append((job_id, name, jtype))

    con.executemany("INSERT INTO jobs VALUES (?, ?, ?)", job_rows)

    # 2) Create job_edges table (DAG edges)
    con.execute("DROP TABLE IF EXISTS job_edges")
    con.execute("""
        CREATE TABLE job_edges (
            parent_job_id INTEGER,
            child_job_id INTEGER
        )
    """)

    edge_rows = []
    # For now, a simple chain: 0 -> 1 -> 2 -> ... -> (num_jobs - 1)
    for job_id in range(cfg.num_jobs - 1):
        edge_rows.append((job_id, job_id + 1))

    con.executemany("INSERT INTO job_edges VALUES (?, ?)", edge_rows)

    # 3) Quick sanity checks
    print("Jobs:")
    print(con.execute("SELECT * FROM jobs ORDER BY job_id").fetchdf())

    print("\nJob edges (DAG):")
    print(con.execute("SELECT * FROM job_edges ORDER BY parent_job_id").fetchdf())

    con.close()


if __name__ == "__main__":
    cfg = JobDagConfig(
        db_path=Path("data/raw/lineage.duckdb")
    )
    init_jobs_and_edges(cfg)
    print("\nJob DAG setup complete.")
