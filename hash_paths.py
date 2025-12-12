from dataclasses import dataclass
from pathlib import Path
import duckdb
import xxhash


@dataclass
class HashConfig:
    db_path: Path


def make_local_hash(job_id: int,
                    rg_id: int,
                    start_event_id: int,
                    end_event_id: int,
                    num_rows: int) -> str:
    """
    Compute a local hash for a row-group based on its own metadata only.
    """
    h = xxhash.xxh64()
    h.update(str(job_id).encode())
    h.update(str(rg_id).encode())
    h.update(str(start_event_id).encode())
    h.update(str(end_event_id).encode())
    h.update(str(num_rows).encode())
    return h.hexdigest()


def build_hashes(cfg: HashConfig):
    con = duckdb.connect(str(cfg.db_path))

    # 1) Create / reset rg_hashes table
    con.execute("DROP TABLE IF EXISTS rg_hashes")
    con.execute("""
        CREATE TABLE rg_hashes (
            rg_id BIGINT,
            job_id INTEGER,
            local_hash TEXT,
            path_hash TEXT
        )
    """)

    # 2) Load all row_groups ordered by job_id (so parents come before children)
    rows = con.execute("""
        SELECT rg_id,
               job_id,
               start_event_id,
               end_event_id,
               num_rows
        FROM row_groups
        ORDER BY job_id, rg_id
    """).fetchall()

    if not rows:
        print("No row_groups found. Did you run data_gen and build_full_lineage?")
        con.close()
        return

    # For quick parent lookup: child_rg_id -> [parent_rg_id,...]
    lineage_map = {}
    lineage_rows = con.execute("""
        SELECT parent_rg_id, child_rg_id
        FROM lineage_edges
    """).fetchall()
    for parent_rg_id, child_rg_id in lineage_rows:
        lineage_map.setdefault(child_rg_id, []).append(parent_rg_id)

    # 3) Compute hashes job by job
    path_hashes = {}  # rg_id -> path_hash
    inserts = []

    for rg_id, job_id, start_event_id, end_event_id, num_rows in rows:
        local = make_local_hash(job_id, rg_id, start_event_id, end_event_id, num_rows)

        parents = lineage_map.get(rg_id, [])
        if not parents:
            # Source node: path_hash = local_hash
            path = local
        else:
            # Combine local hash with all parent path hashes (sorted for determinism)
            h = xxhash.xxh64()
            h.update(local.encode())
            parent_hashes = [path_hashes[p] for p in sorted(parents)]
            for ph in parent_hashes:
                h.update(ph.encode())
            path = h.hexdigest()

        path_hashes[rg_id] = path
        inserts.append((int(rg_id), int(job_id), local, path))

    con.executemany("""
        INSERT INTO rg_hashes (
            rg_id,
            job_id,
            local_hash,
            path_hash
        )
        VALUES (?, ?, ?, ?)
    """, inserts)

    # 4) Show summary
    print("=== Hashing Summary ===")
    print(con.execute("""
        SELECT job_id, COUNT(*) AS n
        FROM rg_hashes
        GROUP BY job_id
        ORDER BY job_id
    """).fetchdf())

    print("\nSample hashes (first 10):")
    print(con.execute("""
        SELECT *
        FROM rg_hashes
        ORDER BY job_id, rg_id
        LIMIT 10
    """).fetchdf())

    con.close()


if __name__ == "__main__":
    cfg = HashConfig(
        db_path=Path("data/raw/lineage.duckdb")
    )
    build_hashes(cfg)
    print("\nMerkle-style path hashing complete.")
