"""Independent raw-to-warehouse oracle; no imports from pipeline transforms."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import math
import duckdb

def valid_int(x):
    return type(x) is int and 0 <= x < 253402300800000

def finite(x):
    return type(x) in (int,float) and math.isfinite(x)

def main():
    p=argparse.ArgumentParser()
    p.add_argument("--root",type=Path,default=Path("work"))
    p.add_argument("--output",type=Path)
    args=p.parse_args()
    root=args.root
    db=duckdb.connect(str(root/"catalog.duckdb"),read_only=True)
    batches=db.execute("SELECT batch_id,manifest_sha,received,standardized,rejected,new_versions,elapsed_seconds FROM batches ORDER BY completed_at,batch_id").fetchall()
    versions={}
    rejects=0
    batch_results=[]
    for batch,manifest_sha,received,valid,rejected,new,seconds in batches:
        manifest=(root/"manifests"/(batch+".json")).read_bytes()
        assert hashlib.sha256(manifest).hexdigest()==manifest_sha
        meta=json.loads(manifest)
        raw_count=good=bad=0
        prior=len(versions)
        for page in meta["pages"]:
            raw=(root/"raw"/(page["sha256"]+".json")).read_bytes()
            assert hashlib.sha256(raw).hexdigest()==page["sha256"]
            d=json.loads(raw)
            assert len(d["features"])==d["metadata"]["count"]==page["source_count"]
            for f in d["features"]:
                raw_count+=1
                k=f.get("id"); v=f.get("properties") or {}
                u=v.get("updated")
                if not isinstance(k,str) or not k.strip() or not valid_int(u):
                    bad+=1;continue
                good+=1
                payload=json.dumps(f,sort_keys=True,separators=(",",":"),ensure_ascii=False)
                h=hashlib.sha256(payload.encode()).hexdigest()
                versions[(k,u,h)]=f
        assert (raw_count,good,bad,len(versions)-prior)==(received,valid,rejected,new)
        rejects+=bad
        batch_results.append(dict(batch_id=batch,mode=meta["mode"],started_at=meta["started_at"],received=received,standardized=valid,rejected=rejected,new_versions=new,warehouse_seconds=round(seconds,4),pages=meta["pages"]))
    actual=set(db.execute("SELECT event_id,updated_ms,payload_hash FROM versions").fetchall())
    assert actual==set(versions)
    assert db.execute("SELECT count(*) FROM rejects").fetchone()[0]==rejects
    grouped=defaultdict(list)
    for key,f in versions.items():grouped[key[0]].append((key,f))
    expected_latest={k:max(v,key=lambda x:x[0][1:]) for k,v in grouped.items()}
    assert set(db.execute("SELECT event_id,updated_ms,payload_hash FROM latest").fetchall())=={key for key,_ in expected_latest.values()}
    daily=Counter();quality=Counter();expected_active={}
    for event_id,(key,f) in expected_latest.items():
        v=f["properties"]; s=v.get("status")
        coords=(f.get("geometry") or {}).get("coordinates") or []
        t=v.get("time"); m=v.get("mag")
        ok=(s in ("automatic","reviewed") and valid_int(t) and len(coords)>=3 and all(finite(n) for n in coords[:3]) and -180<=coords[0]<=180 and -90<=coords[1]<=90 and finite(m) and isinstance(v.get("type"),str))
        disposition="deleted" if s=="deleted" else "active" if ok else "invalid"
        quality[disposition]+=1
        conflict=sum(x[0][1]==key[1] for x in grouped[event_id])>1
        if disposition=="active" and v["type"]=="earthquake" and not conflict:
            day=datetime.fromtimestamp(t/1000,timezone.utc).date()
            daily[str(day)]+=1
            expected_active[event_id]=(t,m,*coords[:3])
    actual_active={k:(t,m,lon,lat,depth) for k,t,m,lon,lat,depth in db.execute("SELECT event_id,epoch_ms(origin_utc),magnitude,longitude,latitude,depth_km FROM active_events").fetchall()}
    assert actual_active==expected_active
    assert dict(db.execute("SELECT disposition,event_count FROM quality_summary").fetchall())==dict(quality)
    assert {str(d):n for d,n in db.execute("SELECT event_day,earthquake_count FROM daily_activity").fetchall()}==dict(daily)
    print("Independent reconciliation passed: raw checksums, all version keys, latest keys, rejects, active values and daily counts.")
    report=dict(batches=batch_results,distinct_versions=len(versions),latest_events=len(grouped),rejected_deliveries=rejects,quality=dict(quality),active_earthquakes=len(expected_active),daily_counts=dict(sorted(daily.items())),db_bytes=(root/"catalog.duckdb").stat().st_size)
    print(json.dumps(report,indent=2))
    if args.output:args.output.write_text(json.dumps(report,indent=2)+"\n")
if __name__=="__main__":main()
