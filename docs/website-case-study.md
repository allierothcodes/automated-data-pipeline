# Portfolio

**Title:** Automated Data Pipeline  
**Category:** Data Engineering & Analytics (align with actual site taxonomy before publishing)  
**Status:** Development complete; local review and publication pending  
**Year:** 2026  
**Cover:** results/daily_activity.svg, a verified chart of analytical output; alternate architecture graphic in README  
**Technology tags:** Python, SQL, DuckDB, Data Engineering, REST API, Data Quality, GitHub Actions

## Short collection description
A revision-aware data engineering pipeline for public earthquake catalog data, designed to support incremental ingestion, historical backfills, reliable data transformation, validation and reproducible recovery.

## Detailed case study
Public event data is not static. Observations may be updated, deleted or delivered after the underlying event, making a conventional append-only ingestion workflow unreliable for downstream analysis. This project explores how a lightweight analytical data architecture can maintain an auditable, consistent view of changing source records without requiring distributed infrastructure.

The pipeline retrieves public earthquake event data from the United States Geological Survey through its catalog API, using bounded historical queries and update timestamps to support historical backfills and incremental ingestion. Original source responses are preserved in a content-addressed raw layer alongside ingestion manifests. A transactional DuckDB warehouse standardizes event attributes, retains observed record versions and rejected deliveries, and uses SQL to produce current-event and daily earthquake activity datasets.

Reliability is a central design objective. The workflow reconciles independent source counts with returned records, identifies duplicates and ambiguous versions, prevents older revisions from replacing newer records, excludes deleted or invalid records from analytical outputs, and preserves recoverable raw inputs. Batch execution and incremental cursor updates are committed together to prevent partial loads. Automated tests exercise revision handling, late arrivals, duplicate delivery, malformed data, source failures, checksum corruption and failure recovery.

The initial live verification processed 2,995 records across a seven-day historical window. Independently reconciled outputs contained 2,994 event versions, including 73 explicit deletions and 24 quality-invalid latest records. The resulting analytical dataset contained 2,850 eligible earthquake events. Repeating the full ingestion produced no additional versions; a separate nonempty historical update-filter audit matched all 1,064 usable identity/update pairs expected from the current full snapshot.

This project demonstrates the application of software engineering, relational modeling, incremental processing and quantitative verification to reliable data infrastructure. Python and DuckDB were chosen to match the actual data volume and architectural needs rather than introduce distributed systems unnecessarily. The project is a reproducible research implementation, not a deployed production service or a complete historical catalog reconstruction. Development was AI-assisted.
