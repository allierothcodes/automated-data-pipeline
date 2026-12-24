"""Immutable response objects and atomic manifest publication."""
import hashlib
import json
import os
from pathlib import Path
import tempfile

def digest(b):
    return hashlib.sha256(b).hexdigest()

def atomic(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        temp = Path(f.name)
        try:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
            os.replace(temp, path)
        finally:
            temp.unlink(missing_ok=True)

def capture(root, batch_id, pages, metadata):
    entries = []
    for params, count, body in pages:
        key = digest(body)
        path = root/"raw"/(key+".json")
        if path.exists() and digest(path.read_bytes()) != key:
            raise ValueError("Existing raw object failed hash check")
        if not path.exists():
            atomic(path, body)
        entries.append({"sha256": key, "params": params, "source_count": count})
    m = {**metadata, "batch_id": batch_id, "pages": entries}
    path = root/"manifests"/(batch_id+".json")
    encoded = json.dumps(m, indent=2, sort_keys=True).encode()
    if path.exists() and path.read_bytes() != encoded:
        raise ValueError("Manifest ID collision")
    if not path.exists():
        atomic(path, encoded)
    return path

def read(root, path):
    manifest = json.loads(path.read_text())
    for page in manifest["pages"]:
        key = page["sha256"]
        if len(key) != 64 or any(c not in "0123456789abcdef" for c in key):
            raise ValueError("Invalid object digest")
        body = (root/"raw"/(key+".json")).read_bytes()
        if digest(body) != key:
            raise ValueError("Raw checksum mismatch")
        data = json.loads(body)
        if len(data["features"]) != page["source_count"] or data["metadata"]["count"] != page["source_count"]:
            raise ValueError("Archived count mismatch")
        yield from data["features"]
