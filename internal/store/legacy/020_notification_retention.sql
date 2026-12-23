-- Each row belongs to one independently qualified purge cohort, never an upsert.
CREATE TABLE notification_qualified_aggregates (
 id INTEGER PRIMARY KEY,
 cohort_id TEXT NOT NULL,
 period TEXT NOT NULL,
 metric TEXT NOT NULL,
 region_id TEXT NOT NULL,
 operator_id TEXT NOT NULL,
 queue_key TEXT NOT NULL,
 count INTEGER NOT NULL CHECK(count>=anonymity_floor),
 anonymity_floor INTEGER NOT NULL CHECK(anonymity_floor>=2),
 aggregation_version INTEGER NOT NULL CHECK(aggregation_version=1),
 expires_at TEXT NOT NULL,
 UNIQUE(cohort_id,period,metric,region_id,operator_id,queue_key)
);
CREATE INDEX notification_qualified_expiry ON notification_qualified_aggregates(expires_at,id);
CREATE INDEX notification_retention_roots ON intents(updated_at,id);
