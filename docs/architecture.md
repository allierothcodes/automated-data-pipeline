# Design record and operational limits

## Dataset decision

| Candidate | Engineering strengths | Trade-off |
|---|---|---|
| USGS Earthquake Catalog | Update timestamp, event ID, deletion status, independent count, backfill window | Mutable catalog, aliases and event merges, no durable CDC stream |
| SEC EDGAR | Amendments, multiple endpoints, real-time releases, nightly bulk snapshots | Filing semantics, XBRL units and restatement identity substantially increase scope |
| NYC TLC trip records | Monthly Parquet partitions, lookup joins, schema/file changes, scalability | No stable row-level change cursor in monthly exports; weaker revision demonstration |

Sources: [USGS query contract](https://earthquake.usgs.gov/fdsnws/event/1/), [SEC API](https://www.sec.gov/search-filings/edgar-application-programming-interfaces), [NYC TLC trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). Selected USGS for natural engineering complexity under a five-hour target.

## Data contract
- Fixed inclusive UTC origin-time interval; unspecified magnitude/type filters are intentionally avoided (an event can change magnitude/type).
- Query includes deleted events; independent count must use GeoJSON format for this parameter. Seven-day windows are recursively bisected above a conservative 18,000 count threshold (API max 20,000). Request windows do not overlap at millisecond precision. Count and query are not a snapshot transaction.
- Source update time is distinct from origin time. Incremental query uses previous successful *run start* minus 24 hours to reduce race/latency risk. Cursor moves only with fully committed data. Replay does not advance it.
- Archive each raw response by SHA-256 and publish a manifest only when every window reconciles; manifests are immutable for a batch ID. Partial raw objects may remain unreferenced after failure.
- JSON objects use a canonical serialization hash, preserving all observed fields. Added source fields are retained; missing required fields are surfaced. ID/update failures are rejected, but identifiable invalid/deleted versions remain in history.
- Status quality buckets: active (valid known status, origin, geometry, magnitude, event type), invalid, deleted. Negative magnitudes and negative depth are not automatically invalid. Missing values are not imputed. Active earthquake mart further filters type and excludes conflicting latest payloads. Alias strings are retained but not resolved.
- Primary key: event ID, source update milliseconds, payload hash. Same ID/time with differing payloads is flagged; deterministic hash tie-break gives a visible latest row but ambiguous rows are excluded from analytics until a newer revision resolves them. Identical versions are ignored. SQL aggregation is a view, so revisions/deletions are reflected without stale materialized partitions.
- Daily count and magnitude summary use UTC date. Magnitude averages are descriptive, not a physical measure of aggregate seismic energy.

## Reliability and observability
- HTTP bounded timeout, retry on transport/429/selected 5xx with backoff, fail immediately on invalid request. Count mismatch is a failed batch, not a successful partial load.
- DuckDB transaction covers versions, rejects, ledger, cursor. Fault injection verifies rollback before commit; raw archive permits offline replay.
- Ledger tracks received, standardized (including invalid and deleted), rejected, new versions and apply time. Raw page counts and SHA are in manifest. Logging records per-window counts, retry messages and archived manifest location; unhandled failure exits nonzero.
- Independent verification parses archived source payloads separately, verifies file hashes, batch accounting, all version/latest keys, valid active values, disposition totals and daily counts. Unit/integration tests cover controlled cases including full-vs-incremental current-state convergence.
- No scheduler is installed automatically. Persistent single-writer local execution is sufficient; add external alerting, durable object storage and checkpoint backups only for production.

## Why not Spark, dbt, Airflow or Parquet?
A few thousand events fit easily in a local analytical database. DuckDB supports transactional SQL transformations and version persistence without separate warehouse compute. Spark would add JVM/distributed complexity with no demonstrated benefit. dbt could formalize modeling in a larger team; here three SQL views and checks are readily inspectable. Parquet exports may be useful later for sharing analytical snapshots; raw JSON preserves the source schema and DuckDB retains state. An external scheduler is not needed for deterministic job orchestration.

## Important limitations
This is observed-version history, not a historical reconstruction. USGS query responses expose preferred/current state, not every intermediate revision. Fixed bounds can miss events whose revised origin moves outside the interval; changed canonical IDs/merges and disappearance from later responses are not resolved automatically. Missing rows are not treated as deletions. True production reconciliation would compare recurring snapshot membership, resolve aliases and check missing IDs individually; source consistency and retention policies would need review. A 24h overlap protects only bounded lag and is not an exactly-once source guarantee. Reject observations repeat on new deliveries by design. Replay is idempotent by manifest identity, except elapsed times in a rebuilt ledger differ. No multi-writer coordination, external alerting, throughput SLA, HA, partition-scale benchmark or production deployment is claimed.
