"""Standardize without losing invalid raw records; distinguish deleted/invalid."""
import hashlib
import json
import math

def number(x):
    return isinstance(x, (int,float)) and not isinstance(x,bool) and math.isfinite(x)

def integer(x):
    return isinstance(x,int) and not isinstance(x,bool) and 0 <= x < 253402300800000

def normalize(f):
    p = f.get("properties")
    p = p if isinstance(p,dict) else {}
    key, updated = f.get("id"), p.get("updated")
    payload = json.dumps(f, sort_keys=True, separators=(",",":"), ensure_ascii=False)
    if not isinstance(key,str) or not key.strip() or not integer(updated):
        return None, ("missing_identity_or_update", payload)
    geo = f.get("geometry") or {}
    coords = geo.get("coordinates",[]) if isinstance(geo,dict) else []
    lon, lat, depth = coords[:3] if isinstance(coords,list) and len(coords)>=3 else (None,None,None)
    t, mag, status = p.get("time"), p.get("mag"), p.get("status")
    reasons = []
    if status != "deleted":
        if status not in ("automatic","reviewed"): reasons.append("unknown_status")
        if not integer(t): reasons.append("invalid_origin")
        if not (number(lon) and -180<=lon<=180 and number(lat) and -90<=lat<=90 and number(depth)): reasons.append("invalid_geometry")
        if not number(mag): reasons.append("missing_magnitude")
        if not isinstance(p.get("type"),str): reasons.append("missing_event_type")
    disposition = "deleted" if status=="deleted" else "invalid" if reasons else "active"
    text = lambda x: x if isinstance(x,str) else None
    return (key, updated, hashlib.sha256(payload.encode()).hexdigest(),
            t if integer(t) else None, float(mag) if number(mag) else None,
            float(lon) if number(lon) else None, float(lat) if number(lat) else None,
            float(depth) if number(depth) else None, text(status), text(p.get("type")),
            text(p.get("net")), text(p.get("ids")), text(p.get("place")),
            disposition, ";".join(reasons), payload), None
