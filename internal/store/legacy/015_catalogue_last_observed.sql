ALTER TABLE snapshot_observations ADD COLUMN last_observed_at TEXT;
UPDATE snapshot_observations SET last_observed_at = first_observed_at;
