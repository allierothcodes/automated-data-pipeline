"""Bounded FDSN queries, retries and independent count reconciliation."""
from datetime import datetime, timedelta, timezone
import json
import logging
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

BASE = "https://earthquake.usgs.gov/fdsnws/event/1/"
LOG = logging.getLogger(__name__)

def iso(dt):
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

def parse(value):
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)

def request(method, params):
    url = BASE + method + "?" + urlencode(params)
    for attempt in range(3):
        try:
            with urlopen(Request(url, headers={"User-Agent": "quakepipe-portfolio/0.1"}), timeout=45) as response:
                return response.read()
        except (HTTPError, URLError, TimeoutError) as exc:
            if isinstance(exc, HTTPError) and exc.code not in (429, 500, 502, 503, 504):
                raise
            if attempt == 2:
                raise
            delay = 2 ** attempt
            if isinstance(exc, HTTPError):
                retry = exc.headers.get("Retry-After", "")
                if retry.isdigit():
                    delay = min(60, max(delay, int(retry)))
            LOG.warning("Transient source failure; retry in %ss: %s", delay, exc)
            time.sleep(delay)

def fetch(start, end, updated_after=None, get=request, max_count=18000):
    """Yield independently counted responses; inclusive source bounds use 1ms separation."""
    if start > end:
        raise ValueError("start must precede end")
    def window(a, b):
        params = {"starttime": iso(a), "endtime": iso(b), "includedeleted": "true"}
        if updated_after is not None:
            params["updatedafter"] = iso(updated_after)
        count = int(json.loads(get("count", {**params, "format": "geojson"}))["count"])
        if count < 0:
            raise ValueError("Negative source count")
        if count >= max_count:
            if b-a < timedelta(milliseconds=2):
                raise ValueError("Source count exceeds safe limit at minimum interval")
            mid = a + timedelta(milliseconds=int((b-a).total_seconds()*1000)//2)
            yield from window(a, mid)
            yield from window(mid+timedelta(milliseconds=1), b)
            return
        body = get("query", {**params, "format": "geojson", "orderby": "time-asc"})
        d = json.loads(body)
        if d.get("type") != "FeatureCollection" or not isinstance(d.get("features"), list):
            raise ValueError("Unexpected source response")
        actual = len(d["features"])
        if d["metadata"]["count"] != actual or count != actual:
            raise ValueError(f"Source reconciliation failed: count={count}, query={actual}")
        LOG.info("Window %s to %s: %s records", iso(a), iso(b), actual)
        yield params, count, body
    while start <= end:
        stop = min(end, start+timedelta(days=7)-timedelta(milliseconds=1))
        yield from window(start, stop)
        start = stop+timedelta(milliseconds=1)
