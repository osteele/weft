-- Durable controller-owned admission policy for inventory hosts. generation
-- is strictly increasing per host and changes only when the native cordon
-- setter flips the policy (or when a fresh receiver observation proves the
-- receiver already holds a generation this ledger never issued); it is the
-- fence a queue runner persists with its command cursor. Published and
-- acknowledged generations are separate facts: appending a host_admission
-- command is not application, and only a fresh runner state carrying the exact
-- generation and policy sets acknowledged_generation. observation records the
-- latest attempt to read the receiver; 'unknown' and 'unsupported' never prove
-- drain. Existing inventory cordons migrate as generation 1 so they are
-- delivered like any later flip.
-- +goose Up
CREATE TABLE IF NOT EXISTS inventory_host_admission (
    host TEXT PRIMARY KEY,
    generation INTEGER NOT NULL CHECK (generation > 0),
    cordoned INTEGER NOT NULL CHECK (cordoned IN (0, 1)),
    changed_at INTEGER NOT NULL,
    published_generation INTEGER NOT NULL DEFAULT 0 CHECK (published_generation >= 0),
    published_at INTEGER,
    acknowledged_generation INTEGER NOT NULL DEFAULT 0 CHECK (acknowledged_generation >= 0),
    acknowledged_at INTEGER,
    observed_generation INTEGER NOT NULL DEFAULT 0 CHECK (observed_generation >= 0),
    observed_cordoned INTEGER CHECK (observed_cordoned IS NULL OR observed_cordoned IN (0, 1)),
    observed_at INTEGER,
    observation TEXT NOT NULL DEFAULT 'none' CHECK (observation IN ('none', 'observed', 'unknown', 'unsupported')),
    observation_detail TEXT NOT NULL DEFAULT ''
);

INSERT OR IGNORE INTO inventory_host_admission (host, generation, cordoned, changed_at)
SELECT host, 1, 1, COALESCE(cordoned_at, updated_at)
  FROM execution_targets
 WHERE kind = 'inventory_host' AND cordoned = 1 AND host != '';

-- +goose Down
DROP TABLE IF EXISTS inventory_host_admission;
