-- +goose Up
-- Durable LRU timestamps for the local job-output cache. Rows are keyed by
-- content digest; a missing row only means the content was never served, and
-- eviction removes the row together with the bytes it tracked.
CREATE TABLE artifact_cache_access (
    sha256 TEXT PRIMARY KEY,
    last_access INTEGER NOT NULL
);
-- Candidate selection and registered-residency accounting never enumerate
-- numbered directories. These indexes also serve shared-content lookups.
CREATE INDEX artifact_cache_resident_path ON artifacts(stored_path, size_bytes)
    WHERE stored_path <> '';
CREATE INDEX artifact_cache_candidate_hash ON artifacts(sha256, stored_path, size_bytes)
    WHERE sha256 <> '' AND stored_path <> '';

-- +goose Down
DROP INDEX artifact_cache_candidate_hash;
DROP INDEX artifact_cache_resident_path;
DROP TABLE artifact_cache_access;
