"""Transactional version history, data checks and checkpointing."""
from importlib.resources import files
import json
import time
import duckdb
from .archive import read, digest
from .normalize import normalize

def connect(root):
    root.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(root/"catalog.duckdb"))
    con.execute("SET TimeZone='UTC'")
    con.execute("SET threads=4")
    con.execute(files("quakepipe").joinpath("sql/schema.sql").read_text())
    return con

def state(con):
    return con.execute("SELECT scope_start,scope_end,watermark FROM checkpoint").fetchone()

def apply(root, con, manifest_path, advance=False, fail=False):
    start = time.perf_counter()
    raw_manifest = manifest_path.read_bytes()
    m = json.loads(raw_manifest)
    batch = m["batch_id"]
    sha = digest(raw_manifest)
    previous = con.execute("SELECT manifest_sha FROM batches WHERE batch_id=?", [batch]).fetchone()
    if previous:
        if previous[0] != sha: raise ValueError("Batch ID reused with different manifest")
        return {"batch_id":batch,"already_applied":True}
    scope = (m["scope_start"],m["scope_end"])
    current = state(con)
    if current and tuple(current[:2]) != scope:
        raise ValueError("Scope mismatch; use a separate workspace")
    rows, errors = [], []
    received = 0
    for i,f in enumerate(read(root,manifest_path)):
        received += 1
        row, error = normalize(f)
        if row: rows.append(row)
        else: errors.append((batch,i,*error))
    if received != sum(p["source_count"] for p in m["pages"]):
        raise ValueError("Batch count mismatch")
    con.execute("BEGIN")
    try:
        before = con.execute("SELECT count(*) FROM versions").fetchone()[0]
        # Bulk append using DuckDB's JSON reader, avoiding per-row insert overhead.
        if rows:
            import tempfile
            from pathlib import Path
            columns = [x[0] for x in con.execute("DESCRIBE versions").fetchall()]
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp)/"stage.jsonl"
                with path.open("w") as out:
                    for row in rows: out.write(json.dumps(dict(zip(columns,row)))+"\n")
                con.execute("INSERT INTO versions BY NAME SELECT * FROM read_json(?, format='newline_delimited', columns={event_id:'VARCHAR',updated_ms:'BIGINT',payload_hash:'VARCHAR',origin_ms:'BIGINT',magnitude:'DOUBLE',longitude:'DOUBLE',latitude:'DOUBLE',depth_km:'DOUBLE',source_status:'VARCHAR',event_type:'VARCHAR',network:'VARCHAR',aliases:'VARCHAR',place:'VARCHAR',disposition:'VARCHAR',quality_reasons:'VARCHAR',payload:'VARCHAR'}) ON CONFLICT DO NOTHING",[str(path)])
        if errors:
            con.executemany("INSERT INTO rejects VALUES (?,?,?,?)",errors)
        after = con.execute("SELECT count(*) FROM versions").fetchone()[0]
        new = after-before
        if not 0<=new<=len(rows) or received!=len(rows)+len(errors):
            raise ValueError("Target reconciliation failure")
        if fail:
            raise RuntimeError("Injected failure before commit")
        if advance:
            watermark = max(m["started_at"],current[2]) if current and current[2] else m["started_at"]
            con.execute("INSERT OR REPLACE INTO checkpoint VALUES (1,?,?,?)",[*scope,watermark])
        elif current is None:
            # Preserve replay scope without pretending an incremental cursor exists.
            con.execute("INSERT INTO checkpoint VALUES (1,?,?,NULL)",list(scope))
        elapsed=time.perf_counter()-start
        con.execute("INSERT INTO batches(batch_id,manifest_sha,received,standardized,rejected,new_versions,elapsed_seconds) VALUES (?,?,?,?,?,?,?)",[batch,sha,received,len(rows),len(errors),new,elapsed])
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise
    return dict(batch_id=batch,received=received,standardized=len(rows),rejected=len(errors),new_versions=new,elapsed_seconds=round(elapsed,3))
