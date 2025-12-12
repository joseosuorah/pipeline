from dataclasses import dataclass
from pathlib import Path
import duckdb


@dataclass
class FactoringConfig:
    db_path: Path


def build_templates_and_instances(cfg: FactoringConfig):
    con = duckdb.connect(str(cfg.db_path))

    # 1) Make sure compressed_intervals is present
    has_ci = con.execute("""
        SELECT COUNT(*) 
        FROM information_schema.tables 
        WHERE table_name = 'compressed_intervals'
    """).fetchone()[0]

    if has_ci == 0:
        raise RuntimeError("compressed_intervals table not found. Run compress_intervals.py first.")

    # 2) Create / reset templates and template_instances tables
    con.execute("DROP TABLE IF EXISTS templates")
    con.execute("DROP TABLE IF EXISTS template_instances")

    con.execute("""
        CREATE TABLE templates (
            template_id INTEGER,
            pattern_type TEXT,
            pattern_length BIGINT
        )
    """)

    con.execute("""
        CREATE TABLE template_instances (
            instance_id INTEGER,
            template_id INTEGER,
            parent_job_id INTEGER,
            child_job_id INTEGER,
            parent_start_rg_id BIGINT,
            child_start_rg_id BIGINT,
            num_edges BIGINT
        )
    """)

    # 3) Load all compressed intervals
    rows = con.execute("""
        SELECT parent_job_id,
               child_job_id,
               parent_start_rg_id,
               parent_end_rg_id,
               child_start_rg_id,
               child_end_rg_id
        FROM compressed_intervals
        ORDER BY parent_job_id, child_job_id, parent_start_rg_id
    """).fetchall()

    if not rows:
        print("No compressed intervals found.")
        con.close()
        return

    # 4) Build templates keyed by (pattern_type, length)
    # For now, all are 'one_to_one_consecutive'; length = number of edges in interval.
    pattern_type = "one_to_one_consecutive"
    template_index = {}
    templates = []
    instances = []

    next_template_id = 0
    next_instance_id = 0

    for (parent_job_id,
         child_job_id,
         parent_start,
         parent_end,
         child_start,
         child_end) in rows:

        # length of interval (number of edges)
        length_parent = parent_end - parent_start + 1
        length_child = child_end - child_start + 1

        if length_parent != length_child:
            raise RuntimeError("Mismatched interval lengths between parent and child.")

        length = int(length_parent)

        key = (pattern_type, length)
        if key not in template_index:
            template_id = next_template_id
            template_index[key] = template_id
            templates.append((template_id, pattern_type, length))
            next_template_id += 1
        else:
            template_id = template_index[key]

        # Record an instance of this template
        instances.append((
            next_instance_id,
            template_id,
            int(parent_job_id),
            int(child_job_id),
            int(parent_start),
            int(child_start),
            length,
        ))
        next_instance_id += 1

    # 5) Insert templates and instances into DuckDB
    con.executemany("""
        INSERT INTO templates (
            template_id,
            pattern_type,
            pattern_length
        )
        VALUES (?, ?, ?)
    """, templates)

    con.executemany("""
        INSERT INTO template_instances (
            instance_id,
            template_id,
            parent_job_id,
            child_job_id,
            parent_start_rg_id,
            child_start_rg_id,
            num_edges
        )
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """, instances)

    # 6) Summary
    print("=== Bipartite Factoring Summary ===")
    n_ci = con.execute("SELECT COUNT(*) FROM compressed_intervals").fetchone()[0]
    n_templates = con.execute("SELECT COUNT(*) FROM templates").fetchone()[0]
    n_instances = con.execute("SELECT COUNT(*) FROM template_instances").fetchone()[0]

    print(f"Compressed intervals: {n_ci}")
    print(f"Templates: {n_templates}")
    print(f"Template instances: {n_instances}")

    if n_templates > 0:
        print(f"Average instances per template: {n_instances / n_templates:.2f}")

    print("\nTemplates:")
    print(con.execute("SELECT * FROM templates ORDER BY template_id").fetchdf())

    print("\nTemplate instances (first 10):")
    print(con.execute("""
        SELECT * FROM template_instances
        ORDER BY instance_id
        LIMIT 10
    """).fetchdf())

    con.close()


if __name__ == "__main__":
    cfg = FactoringConfig(
        db_path=Path("data/raw/lineage.duckdb")
    )
    build_templates_and_instances(cfg)
    print("\nBipartite factoring complete.")
