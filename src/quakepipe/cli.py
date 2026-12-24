"""Single-writer command-line orchestrator."""
import argparse
from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
from uuid import uuid4
from . import source, archive, store

def run(root, start=None, end=None, incremental=False, get=source.request):
    with store.connect(root) as con:
        current=store.state(con)
        if incremental:
            if not current or not current[2]: raise ValueError("Run a live backfill first")
            start,end=current[:2]
            cutoff=source.parse(current[2])-timedelta(hours=24)
        else:
            cutoff=None
        start,end=source.iso(source.parse(start)),source.iso(source.parse(end))
        if current and tuple(current[:2])!=(start,end): raise ValueError("Scope mismatch")
        started=source.iso(datetime.now(timezone.utc))
        batch=uuid4().hex
        m=archive.capture(root,batch,source.fetch(source.parse(start),source.parse(end),cutoff,get=get),
                          dict(scope_start=start,scope_end=end,started_at=started,mode="incremental" if incremental else "backfill"))
        logging.info("Archived manifest: %s",m)
        return store.apply(root,con,m,advance=True)

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--root",type=Path,default=Path("work"))
    sub=p.add_subparsers(dest="cmd",required=True)
    b=sub.add_parser("backfill");b.add_argument("--start",required=True);b.add_argument("--end",required=True,help="Inclusive UTC bound")
    sub.add_parser("sync")
    r=sub.add_parser("replay");r.add_argument("manifest",type=Path)
    sub.add_parser("report")
    a=p.parse_args()
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
    if a.cmd in ("backfill","sync"):
        print(json.dumps(run(a.root,getattr(a,"start",None),getattr(a,"end",None),a.cmd=="sync"),indent=2))
    else:
        with store.connect(a.root) as con:
            if a.cmd=="replay": print(json.dumps(store.apply(a.root,con,a.manifest),indent=2))
            else:
                for name in ("batches","quality_summary","daily_activity","version_conflicts"):
                    print(name); print(con.execute(f"SELECT * FROM {name}").fetchall())

if __name__=="__main__":
    main()
