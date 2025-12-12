from dataclasses import dataclass
from pathlib import Path
import duckdb


@dataclass
class IntervalCompressConfig:
    db_path: Path


def compress_job_pair(con, parent_job_id: int, child_job_id: int):
    """
    Compress lineage_edges for a given (parent_job_id, child_job_id)
    into intervals.
    """
    rows = con.execute("""
        SELECT parent_rg_id, child_rg_id
        FROM lineage_edges
        WHERE parent_job_id = ? AND child_job_id = ?
        ORDER BY parent_rg_id, child_rg_id
    """, [parent_job_id, child_job_id]).fetchall()

    if not rows:
        return 0, 0  # no edges for this pair

    intervals = []
    # Start first interval
    cur_parent_start, cur_child_start = rows[0]
    cur_parent_end, cur_child_end = rows[0]

    for (p, c) in rows[1:]:
        # We extend the interval if both parent and child IDs are consecutive
        if p == cur_parent_end + 1 and c == cur_child_end + 1:
            cur_parent_end = p
            cur_child_end = c
        else:
            # close current interval and start a new one
            intervals.append((
                parent_job_id,
                child_job_id,
                cur_parent_start,
                cur_parent_end,
                cur_child_start,
                cur_child_end,
            ))
            cur_parent_start = cur_parent_end = p
            cur_child_start = cur_child_end = c

    # Append the last interval
    intervals.append((
        parent_job_id,
        child_job_id,
        cur_parent_start,
        cur_parent_end,
        cur_child_start,
        cur_child_end,
    ))

    # Insert into compressed_intervals table
    con.executemany("""
        INSERT INTO compressed_intervals (
            parent_job_id,
            child_job_id,
            parent_start_rg_id,
            parent_end_rg_id,
            child_start_rg_id,
            child_end_rg_id
        )
        VALUES (?, ?, ?, ?, ?, ?)
    """, intervals)

    return len(rows), len(intervals)


def compress_all_pairs(cfg: IntervalCompressConfig):
    con = duckdb.connect(str(cfg.db_path))

    # Create / reset compressed_intervals table
    con.execute("DROP TABLE IF EXISTS compressed_intervals")
    con.execute("""
        CREATE TABLE compressed_intervals (
            parent_job_id INTEGER,
            child_job_id INTEGER,
            parent_start_rg_id BIGINT,
            parent_end_rg_id BIGINT,
            child_start_rg_id BIGINT,
            child_end_rg_id BIGINT
        )
    """)

    # Find all distinct job pairs that appear in lineage_edges
    job_pairs = con.execute("""
        SELECT DISTINCT parent_job_id, child_job_id
        FROM lineage_edges
        ORDER BY parent_job_id, child_job_id
    """).fetchall()

    total_edges = 0
    total_intervals = 0

    for (p_jid, c_jid) in job_pairs:
        n_edges, n_intervals = compress_job_pair(con, p_jid, c_jid)
        total_edges += n_edges
        total_intervals += n_intervals
        print(f"Compressed job pair ({p_jid} -> {c_jid}): "
              f"{n_edges} edges → {n_intervals} intervals")

    print("\n=== Compression Summary ===")
    print(f"Total edges: {total_edges}")
    print(f"Total intervals: {total_intervals}")
    if total_intervals > 0:
        ratio = total_edges / total_intervals
        print(f"Compression ratio (edges / intervals): {ratio:.2f}x")
    else:
        print("No intervals produced (no lineage_edges?)")

    print("\nSample compressed_intervals:")
    print(con.execute("""
        SELECT *
        FROM compressed_intervals
        ORDER BY parent_job_id, child_job_id, parent_start_rg_id
        LIMIT 10
    """).fetchdf())

    con.close()


if __name__ == "__main__":
    cfg = IntervalCompressConfig(
        db_path=Path("data/raw/lineage.duckdb")
    )
    compress_all_pairs(cfg)
    print("\nInterval compression complete.")
