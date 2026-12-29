# Automated Data Pipeline

A revision-aware, recoverable batch data pipeline for the USGS Earthquake Catalog. The engineering problem is maintaining an auditable analytical dataset when a source can revise, delete, duplicate or deliver records after their event dates.

**Python · DuckDB · SQL · GeoJSON · pytest · GitHub Actions**

## Architecture
```mermaid
flowchart LR
    S[USGS count and query API] --> I[Bounded ingestion + count reconciliation]
    I --> R[SHA-256 raw responses + manifests]
    R --> N[Normalize and validate]
    N --> V[(DuckDB version history)]
    N --> Q[(Rejected deliveries)]
    V --> L[Latest-event view]
    L --> A[Active earthquakes and daily activity]
    V --> C[Transactional batch ledger and cursor]
    C -. 24h overlap .-> I
    R -. offline replay .-> N
```

The raw layer retains exact response bytes; the standardized layer stores immutable event versions and unusable deliveries; SQL views expose current records, quality status, conflicts and daily activity. Versions are keyed by event ID, source update time and canonical payload hash. The cursor, ingestion ledger and version writes commit together. An old revision cannot overwrite a newer revision; the latest deleted or invalid record is not silently replaced by an older valid record.

## Verified results

Live requests made December 24, 2026 for the worldwide catalog, origin window January 1–7, 2025 UTC, including deleted records and all event types. The source is mutable; future counts may differ.

| Check | Observed result |
|---|---:|
| Initial source count / response count | 2,995 / 2,995 |
| Distinct stored versions / latest event IDs | 2,994 / 2,994 |
| Rejected delivery (unusable ID/update field) | 1 |
| Latest explicit deletions | 73 |
| Latest quality-invalid records | 24 |
| Latest quality-active records (all event types) | 2,897 |
| Active earthquake records eligible for analytics | 2,850 |
| Live incremental sync | 0 returned; 0 new versions |
| Repeated full-window ingest | 2,995 returned; 0 new versions |
| Nonempty historical update-filter audit | 1,064 usable pairs, 0 missing / extra |
| Independent raw-to-target reconciliation | Passed |

The historical update-filter audit compared the source's current response for updates after February 1, 2025 with the current full snapshot. It does **not** simulate a point-in-time historical catalog. Real record changes, out-of-order arrivals and rollback are explicitly tested with controlled data; the live sync was empty.

![Verified daily earthquake counts](results/daily_activity.svg)

Warehouse apply times in one environment were 0.689 s for initial backfill, 0.333 s for empty sync, 0.507 s for duplicate backfill and 0.408 s for historical update-filter ingestion. These exclude network time and are not a performance benchmark. See [verification evidence](results/live_verification.json) and [cutoff audit](results/cutoff_audit.json).

## Get started
Python 3.11 or 3.12 recommended; no cloud account, API token or database service needed. DuckDB and its Python time-zone conversion dependency (`pytz`) are installed by the package.
```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[test]'
python -m pytest -q
quakepipe --root work backfill --start 2025-01-01 --end 2025-01-07T23:59:59.999Z
quakepipe --root work sync
quakepipe --root work report
python scripts/verify.py --root work
```
Choose a fixed UTC origin-time scope per working directory. The end is inclusive; use a millisecond before the next day to avoid overlap. A fresh backfill is necessary before sync. The source may change between the count and query; the job fails closed on disagreement. Re-run after a transient mismatch. Repeating a completed backfill is safe for version data but records a new batch and rejected-delivery observations.

### Replay and recovery
```bash
# Use the exact manifest path printed during ingestion.
quakepipe --root work replay work/manifests/BATCH_ID.json

# Rebuild into a new directory from retained raw evidence (no API calls).
mkdir -p rebuilt
cp -R work/raw work/manifests rebuilt/
for manifest in rebuilt/manifests/*.json; do
  quakepipe --root rebuilt replay "$manifest"
done
python scripts/verify.py --root rebuilt
```
Replay never advances a live cursor. After rebuilding, run a live backfill using the same scope before resuming sync. Archive and database must be backed up together for normal restoration. See [architecture and operations](docs/architecture.md).

### Automated execution
The CLI is the orchestrator; use a persistent local scheduler such as cron for sync (adjust absolute paths):
```cron
15 3 * * * /path/to/repo/.venv/bin/quakepipe --root /path/to/repo/work sync >> /path/to/repo/pipeline.log 2>&1
```
One writer per directory. Monitor process exit status and the batch ledger; cron is an example, not an installed service. GitHub Actions runs network-independent unit/integration tests on Python 3.11 and 3.12. Hosted runners are not used as a durable production warehouse.

## Repository layout
- `src/quakepipe/`: ingestion, archival, normalization, orchestration and transactional storage
- `src/quakepipe/sql/`: version table, audit ledger and analytical views
- `tests/`: deterministic unit and integration failure scenarios
- `scripts/verify.py`: independent source-to-target reconciliation
- `results/`: observed result summaries and figure
- `docs/`: dataset selection, architecture, limitations and portfolio case study

## Provenance and limitations
Data: U.S. Geological Survey, [FDSN Catalog API](https://earthquake.usgs.gov/fdsnws/event/1/) and [GeoJSON format](https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php). USGS-produced information is generally public domain; acknowledge USGS and respect separately marked third-party material ([policy](https://www.usgs.gov/information-policies-and-instructions/copyrights-and-credits)). Source/network identifiers are retained in local archives. The repository distributes only aggregate findings and verification metadata, not raw API responses or the DuckDB warehouse. Generated `work/` and `rebuilt/` directories are ignored. This is not a real-time earthquake warning system or seismological study.

## Copyright & usage

Copyright © 2026 Allie Roth. All rights reserved in original material to the extent those rights are held.

This repository is prepared for professional portfolio and technical evaluation purposes. Research, design and implementation were developed with AI assistance. No open-source license is granted. Except as permitted by applicable law, GitHub's Terms of Service, or applicable third-party licenses, reproduction, redistribution, modification and commercial use of the original material require prior written permission.

Third-party software and data remain subject to their respective licenses and terms. Dependencies are installed separately and not distributed with the repository. This notice does not claim exclusive rights in USGS catalog data or AI-generated material.
