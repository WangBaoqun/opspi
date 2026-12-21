-- OpsPi Migration 002: Add structured usage & latency metrics column on incidents
ALTER TABLE incidents
    ADD COLUMN IF NOT EXISTS metrics_json JSONB NOT NULL DEFAULT '{}'::jsonb;
