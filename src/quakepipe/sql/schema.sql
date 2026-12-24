CREATE TABLE IF NOT EXISTS versions (
  event_id VARCHAR NOT NULL, updated_ms BIGINT NOT NULL, payload_hash VARCHAR NOT NULL,
  origin_ms BIGINT, magnitude DOUBLE, longitude DOUBLE, latitude DOUBLE, depth_km DOUBLE,
  source_status VARCHAR, event_type VARCHAR, network VARCHAR, aliases VARCHAR, place VARCHAR,
  disposition VARCHAR NOT NULL, quality_reasons VARCHAR, payload JSON NOT NULL,
  PRIMARY KEY(event_id, updated_ms, payload_hash)
);
CREATE TABLE IF NOT EXISTS rejects (
  batch_id VARCHAR, ordinal BIGINT, reason VARCHAR, payload JSON,
  PRIMARY KEY(batch_id, ordinal)
);
CREATE TABLE IF NOT EXISTS batches (
  batch_id VARCHAR PRIMARY KEY, manifest_sha VARCHAR NOT NULL, received BIGINT,
  standardized BIGINT, rejected BIGINT, new_versions BIGINT, elapsed_seconds DOUBLE,
  completed_at TIMESTAMPTZ DEFAULT current_timestamp
);
CREATE TABLE IF NOT EXISTS checkpoint (
  singleton INTEGER PRIMARY KEY CHECK(singleton=1),
  scope_start VARCHAR, scope_end VARCHAR, watermark VARCHAR
);
CREATE OR REPLACE VIEW latest AS
SELECT * EXCLUDE(rn) FROM (
  SELECT *, row_number() OVER(PARTITION BY event_id ORDER BY updated_ms DESC, payload_hash DESC) rn
  FROM versions
) WHERE rn=1;
CREATE OR REPLACE VIEW active_events AS
SELECT event_id, make_timestamp_ms(origin_ms) AS origin_utc,
       make_timestamp_ms(updated_ms) AS updated_utc,
       magnitude, longitude, latitude, depth_km, network, place
FROM latest
WHERE disposition='active' AND event_type='earthquake'
 AND NOT EXISTS (SELECT 1 FROM versions v WHERE v.event_id=latest.event_id AND v.updated_ms=latest.updated_ms AND v.payload_hash<>latest.payload_hash);
CREATE OR REPLACE VIEW daily_activity AS
SELECT CAST(origin_utc AS DATE) AS event_day, count(*) AS earthquake_count,
       count(*) FILTER (WHERE magnitude >= 4) AS magnitude_4_plus,
       round(avg(magnitude), 3) AS mean_magnitude, max(magnitude) AS max_magnitude
FROM active_events GROUP BY 1;
CREATE OR REPLACE VIEW quality_summary AS
SELECT disposition, count(*) AS event_count FROM latest GROUP BY 1;
CREATE OR REPLACE VIEW version_conflicts AS
SELECT event_id, updated_ms, count(*) AS variants FROM versions GROUP BY 1,2 HAVING count(*)>1;
