from datetime import timedelta
import json
from pathlib import Path
import pytest
from quakepipe import archive, source, store, normalize
from quakepipe.cli import run

START="2025-01-01T00:00:00.000Z"
END="2025-01-02T00:00:00.000Z"
ORIGIN=1735689600000
def event(key="a", updated=ORIGIN+1000, mag=4.2, status="reviewed", origin=ORIGIN):
    return {"id":key,"type":"Feature","properties":{"time":origin,"updated":updated,"mag":mag,"status":status,"type":"earthquake","net":"test"},"geometry":{"type":"Point","coordinates":[5,10,12]}}
def response(features):
    return json.dumps({"type":"FeatureCollection","metadata":{"count":len(features)},"features":features}).encode()
def fake(features):
    def get(method, params):
        return json.dumps({"count":len(features)}).encode() if method=="count" else response(features)
    return get
def capture(root,batch,features,stamp=START):
    return archive.capture(root,batch,[({},len(features),response(features))],dict(scope_start=START,scope_end=END,started_at=stamp,mode="test"))
def scalar(con,sql):
    return con.execute(sql).fetchone()[0]

def test_normalization():
    f=event(); f["properties"]["unknown_field"]={"new":1}
    row,error=normalize.normalize(f)
    assert not error and row[13]=="active" and "unknown_field" in row[-1]
    assert normalize.normalize(event(key=None))[0] is None
    assert normalize.normalize(event(mag=None))[0][13]=="invalid"
    assert normalize.normalize(event(status="deleted",origin=None,mag=None))[0][13]=="deleted"

def test_revision_late_arrival_duplicate_and_replay(tmp_path):
    a=event(); rev=event(updated=ORIGIN+5000,mag=5)
    late=event("b",updated=ORIGIN+9000)
    deleted=event("a",updated=ORIGIN+10000,status="deleted")
    m1=capture(tmp_path,"one",[a,a]);m2=capture(tmp_path,"two",[rev,late,a]);m3=capture(tmp_path,"three",[deleted])
    with store.connect(tmp_path) as c:
        assert store.apply(tmp_path,c,m1)["new_versions"]==1
        assert store.apply(tmp_path,c,m2)["new_versions"]==2
        assert c.execute("SELECT magnitude FROM latest WHERE event_id='a'").fetchone()[0]==5
        assert store.apply(tmp_path,c,m3)["new_versions"]==1
        assert store.apply(tmp_path,c,m2)["already_applied"]
        assert scalar(c,"SELECT count(*) FROM versions")==4
        assert scalar(c,"SELECT count(*) FROM active_events")==1
        assert scalar(c,"SELECT count(*) FROM latest")==2
    # A clean replay in reverse order must converge to the same latest records.
    target=tmp_path/"second";target.mkdir()
    import shutil
    shutil.copytree(tmp_path/"raw",target/"raw")
    with store.connect(target) as c:
        for m in (m3,m2,m1): store.apply(target,c,m)
        assert c.execute("SELECT event_id,disposition FROM latest ORDER BY 1").fetchall()==[("a","deleted"),("b","active")]

def test_failure_rolls_back_checkpoint_and_versions(tmp_path):
    m=capture(tmp_path,"one",[event()])
    with store.connect(tmp_path) as c:
        with pytest.raises(RuntimeError):
            store.apply(tmp_path,c,m,advance=True,fail=True)
        assert store.state(c) is None and scalar(c,"SELECT count(*) FROM versions")==0
        assert scalar(c,"SELECT count(*) FROM batches")==0
        assert store.apply(tmp_path,c,m,advance=True)["new_versions"]==1
        assert store.state(c)==(START,END,START)
        m2=capture(tmp_path,"two",[event(updated=ORIGIN+2000)],END)
        with pytest.raises(RuntimeError):store.apply(tmp_path,c,m2,advance=True,fail=True)
        assert scalar(c,"SELECT count(*) FROM versions")==1 and store.state(c)[2]==START

def test_invalid_and_conflicting_versions(tmp_path):
    m=capture(tmp_path,"one",[event("a"),event("a",mag=5),event("b",mag=None),event(None),event("c",mag=-0.5)])
    with store.connect(tmp_path) as c:
        stats=store.apply(tmp_path,c,m)
        assert stats["received"]==5 and stats["standardized"]==4 and stats["rejected"]==1
        assert scalar(c,"SELECT count(*) FROM version_conflicts")==1
        assert scalar(c,"SELECT count(*) FROM latest WHERE disposition='invalid'")==1
        assert c.execute("SELECT event_id FROM active_events").fetchall()==[("c",)]
        assert scalar(c,"SELECT count(*) FROM rejects")==1

def test_checksum_failure(tmp_path):
    m=capture(tmp_path,"one",[event()])
    next((tmp_path/"raw").glob("*.json")).write_text("{}")
    with store.connect(tmp_path) as c:
        with pytest.raises(ValueError,match="checksum"):store.apply(tmp_path,c,m)
        assert scalar(c,"SELECT count(*) FROM batches")==0

def test_incremental_cursor_and_scope(tmp_path):
    first=run(tmp_path,START,END,get=fake([event()]))
    calls=[]
    def get(method,params):
        calls.append(params)
        return fake([event(updated=ORIGIN+9000)])(method,params)
    with store.connect(tmp_path) as c: checkpoint=store.state(c)[2]
    second=run(tmp_path,incremental=True,get=get)
    assert all(x["updatedafter"]==source.iso(source.parse(checkpoint)-timedelta(hours=24)) for x in calls)
    assert first["new_versions"]==second["new_versions"]==1
    with pytest.raises(ValueError,match="Scope"):run(tmp_path,START,"2025-02-01",get=get)

def test_bad_source_count_does_not_checkpoint(tmp_path):
    def get(method,params):
        return b'{"count":2}' if method=="count" else response([event()])
    with pytest.raises(ValueError,match="reconciliation"):run(tmp_path,START,END,get=get)
    with store.connect(tmp_path) as c: assert store.state(c) is None
    assert not list((tmp_path/"manifests").glob("*.json"))

def test_window_splitting_and_no_boundary_overlap():
    def get(method,p):
        a,b=source.parse(p["starttime"]),source.parse(p["endtime"])
        count=2 if b-a>=timedelta(milliseconds=2) else 1
        return json.dumps({"count":count}).encode() if method=="count" else response([event()])
    a=source.parse(START);b=a+timedelta(milliseconds=3)
    pages=list(source.fetch(a,b,get=get,max_count=2))
    assert len(pages)==2
    assert source.parse(pages[0][0]["endtime"])+timedelta(milliseconds=1)==source.parse(pages[1][0]["starttime"])

def test_http_retry(monkeypatch):
    from urllib.error import URLError
    import io
    calls=[]
    def opener(*args,**kw):
        calls.append(1)
        if len(calls)<3:raise URLError("temporary")
        return io.BytesIO(b"ok")
    monkeypatch.setattr(source,"urlopen",opener)
    monkeypatch.setattr(source.time,"sleep",lambda _:None)
    assert source.request("count",{})==b"ok" and len(calls)==3

def test_incremental_matches_current_full_snapshot(tmp_path):
    original=event("a",mag=3)
    revised=event("a",updated=ORIGIN+4000,mag=5)
    late=event("b",updated=ORIGIN+5000)
    removed=event("c",updated=ORIGIN+6000,status="deleted")
    incremental=tmp_path/"incremental"
    full=tmp_path/"full"
    with store.connect(incremental) as c:
        store.apply(incremental,c,capture(incremental,"first",[original,event("c")]))
        store.apply(incremental,c,capture(incremental,"delta",[revised,late,removed,original]))
        actual=c.execute("SELECT event_id,updated_ms,payload_hash FROM latest ORDER BY event_id").fetchall()
        actual_gold=c.execute("SELECT * FROM daily_activity ORDER BY 1").fetchall()
    with store.connect(full) as c:
        store.apply(full,c,capture(full,"full",[revised,late,removed]))
        assert c.execute("SELECT event_id,updated_ms,payload_hash FROM latest ORDER BY event_id").fetchall()==actual
        assert c.execute("SELECT * FROM daily_activity ORDER BY 1").fetchall()==actual_gold

def test_incomplete_multiwindow_capture_never_publishes_manifest(tmp_path):
    def pages():
        yield {},1,response([event()])
        raise OSError("network down in later window")
    with pytest.raises(OSError):
        archive.capture(tmp_path,"failed",pages(),{})
    assert len(list((tmp_path/"raw").glob("*.json")))==1
    assert not (tmp_path/"manifests"/"failed.json").exists()

def test_same_batch_id_different_manifest_fails(tmp_path):
    with store.connect(tmp_path) as c:
        p=capture(tmp_path,"one",[event()])
        store.apply(tmp_path,c,p)
        with pytest.raises(ValueError,match="Manifest ID"):capture(tmp_path,"one",[event("b")])
        p.write_text(p.read_text()+" ")
        with pytest.raises(ValueError,match="Batch ID"):store.apply(tmp_path,c,p)
        assert scalar(c,"SELECT count(*) FROM versions")==1


def test_cli_report_and_independent_verifier_with_timestamp_ledger(tmp_path):
    """Exercise Python materialization of the TIMESTAMPTZ batch ledger."""
    import subprocess
    import sys
    run(tmp_path, START, END, get=fake([event()]))
    report = subprocess.run(
        [sys.executable, "-m", "quakepipe.cli", "--root", str(tmp_path), "report"],
        check=True, capture_output=True, text=True,
    )
    for name in ("batches", "quality_summary", "daily_activity", "version_conflicts"):
        assert name in report.stdout
    verify = Path(__file__).resolve().parents[1] / "scripts" / "verify.py"
    audit = subprocess.run(
        [sys.executable, str(verify), "--root", str(tmp_path)],
        check=True, capture_output=True, text=True,
    )
    assert "Independent reconciliation passed" in audit.stdout
