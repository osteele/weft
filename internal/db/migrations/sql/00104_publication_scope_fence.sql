-- +goose Up
-- Durable scoped publication fence (weft.fence/v2, migration 00104).
--
-- Goose statement delimiters keep each trigger/view one atomic SQL statement.
-- The schema guard fingerprints whitespace-normalized SQLite definitions;
-- prose outside those statements describes the admission invariants.
--
-- publication_fences is the ledger of user-authorized project/file-scoped
-- execution-admission fences. While a fence row is 'held' or 'ready', new
-- matching admission is refused atomically at INSERT time by the scope
-- triggers below, existing positively accepted pre-cutoff work drains
-- naturally, and readiness (state='ready') is only ever derived from
-- observations taken inside the same serialized write transaction that
-- registered or refreshed the fence. Fence records are never expired and
-- never terminalize a job; only an explicit release with the exact token and
-- generation moves a row to 'released'.
--
-- cutoff is the admission-sequence watermark (below) captured when the fence
-- registered: a nonnegative opaque integer. "Accepted pre-cutoff" is defined
-- by durable admission ordering against this watermark, never by
-- second-resolution created_at, so same-second accepted work drains and
-- backdated created_at values cannot game the boundary.
--
-- publication_use_leases is the durable registry of admitted scoped file use
-- (read or capture). Each lease is paired with a kernel-owned lock file
-- acquired BEFORE its row is inserted and retained until completion. The
-- durable row IS the custody observation: only an explicit Close completes a
-- read or capture. A crash, EOF, or a freed lock is unknown custody — never
-- treated as an explicit Close, and never silently removed during
-- observation.
--
-- publication_capture_seals is the durable registry of sealed original-origin
-- proofs. (*db.PublicationUseLease).SealCapture positively completes a
-- capture and retains its canonical original root and file scope here under
-- an opaque token; the proof survives capture completion (and the lease's
-- Close) and is the only thing later admission can present as origin
-- evidence. Closing an unsealed capture withdraws its ticket durably
-- (state='withdrawn'); withdrawn tokens refuse at admission.
--
-- publication_capture_admissions is the canonical origin mapping written in
-- the same SQLite transaction that admits a job: each presented sealed token
-- is validated (sealed, current authority, not withdrawn, current origin
-- generation) and bound to the admitting job with the sealed canonical root,
-- so a packet cannot become unrelated by being submitted from a private tmp
-- or worktree. The mapping rows die with their job (below), never with a
-- metadata write: canonical origin custody is durable.
--
-- publication_admission_sequence is the monotonic admission counter, and
-- publication_job_admissions records one immutable sequence per admitted job
-- row. Both are written only by the jobs triggers, so every writer — current
-- binary, legacy binary, raw SQL import — receives the same ordering under
-- the single serialized SQLite writer. Deleting a job row deletes its
-- admission record with it: a deleted job's identity no longer exists, so a
-- later reinsert of that ID is new work and can never inherit the former
-- row's drain permission.
--
-- publication_scope_history is the monotonic durable publication history of
-- successful TARGET releases: one row per changed canonical root/file,
-- ordered by the id the single serialized writer assigns, never by
-- wall-clock seconds. A capture's origin generation is bound at Begin —
-- before its first original read (publication_lease_generations) — retained
-- by Seal (publication_capture_generations), and validated inside the actual
-- admitting transaction and again by the pure-SQL boundary below, so a
-- sealed token cannot admit stale original bytes after its scope was
-- published. Positively nonmatching paths and BASE releases never advance
-- the history and never invalidate a token.
--
-- publication_fence_settings persists the fence authority identity across
-- process restarts. Receipts and capture seals embed the authority identity
-- they were issued under, so original handles stay stable and
-- wrong-authority tokens refuse.
CREATE TABLE IF NOT EXISTS publication_fence_settings (
    key TEXT NOT NULL PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS publication_fences (
    id INTEGER PRIMARY KEY,
    fence_key TEXT NOT NULL UNIQUE,
    project TEXT NOT NULL,
    project_root TEXT NOT NULL,
    paths TEXT NOT NULL,
    change_document TEXT NOT NULL,
    token TEXT NOT NULL UNIQUE,
    generation INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL DEFAULT 'held',
    authority_id TEXT NOT NULL,
    holder TEXT NOT NULL,
    owner TEXT NOT NULL,
    authorized_by TEXT NOT NULL,
    lease_path TEXT NOT NULL,
    cutoff INTEGER NOT NULL,
    receipt TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    release_outcome TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    CHECK (generation >= 0),
    CHECK (cutoff >= 0),
    CHECK (state IN ('held', 'ready', 'released')),
    CHECK (release_outcome IS NULL OR release_outcome IN ('base', 'target'))
);

-- A closed lease is deleted while its seal survives. Never reuse its identity:
-- SealCapture's idempotent lookup must not return a different reader's proof.
CREATE TABLE IF NOT EXISTS publication_use_leases (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    project TEXT NOT NULL DEFAULT '',
    project_root TEXT NOT NULL DEFAULT '',
    kind TEXT NOT NULL,
    paths TEXT NOT NULL,
    job_id INTEGER NOT NULL DEFAULT 0,
    lease_path TEXT NOT NULL UNIQUE,
    created_at INTEGER NOT NULL,
    CHECK (kind IN ('read', 'capture')),
    CHECK (job_id >= 0)
);

CREATE TABLE IF NOT EXISTS publication_capture_seals (
    id INTEGER PRIMARY KEY,
    token TEXT NOT NULL UNIQUE,
    lease_id INTEGER,
    project TEXT NOT NULL DEFAULT '',
    project_root TEXT NOT NULL,
    paths TEXT NOT NULL,
    kind TEXT NOT NULL,
    origin_host TEXT NOT NULL DEFAULT '',
    source_digest TEXT NOT NULL DEFAULT '',
    authority_id TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'sealed',
    sealed_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    CHECK (kind IN ('read', 'capture', 'foreign_capture')),
    CHECK (state IN ('sealed', 'withdrawn')),
    CHECK (project_root != ''),
    CHECK (sealed_at >= 0),
    CHECK ((kind = 'foreign_capture' AND lease_id IS NULL AND origin_host != '' AND source_digest != '')
        OR (kind != 'foreign_capture' AND lease_id IS NOT NULL AND origin_host = '' AND source_digest = ''))
);

-- Only one live origin proof per capture lease: sealing is idempotent and
-- always returns the same token.
CREATE UNIQUE INDEX IF NOT EXISTS idx_publication_capture_seals_lease_sealed
    ON publication_capture_seals(lease_id) WHERE state = 'sealed';
CREATE INDEX IF NOT EXISTS idx_publication_capture_seals_root
    ON publication_capture_seals(project_root, state);

CREATE TABLE IF NOT EXISTS publication_capture_admissions (
    id INTEGER PRIMARY KEY,
    capture_token TEXT NOT NULL,
    job_id INTEGER NOT NULL,
    project_root TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    UNIQUE (capture_token, job_id),
    CHECK (job_id > 0)
);
CREATE INDEX IF NOT EXISTS idx_publication_capture_admissions_job
    ON publication_capture_admissions(job_id);

-- The monotonic durable publication history of successful TARGET releases.
-- id is the ordering watermark (assigned by the single serialized writer);
-- generation counts the releases of that exact canonical root/file.
CREATE TABLE IF NOT EXISTS publication_scope_history (
    id INTEGER PRIMARY KEY,
    project_root TEXT NOT NULL,
    path TEXT NOT NULL,
    generation INTEGER NOT NULL,
    released_at INTEGER NOT NULL,
    UNIQUE (project_root, path, generation),
    CHECK (generation >= 1)
);
CREATE INDEX IF NOT EXISTS idx_publication_scope_history_root
    ON publication_scope_history(project_root, path, id);

-- The origin generation a capture lease was bound to at Begin, before its
-- first original read. path = '' is the whole-root unknown scope.
CREATE TABLE IF NOT EXISTS publication_lease_generations (
    lease_id INTEGER NOT NULL,
    path TEXT NOT NULL DEFAULT '',
    watermark INTEGER NOT NULL,
    PRIMARY KEY (lease_id, path),
    CHECK (watermark >= 0)
);

-- The same binding retained by the seal (copied at Seal, surviving Close).
CREATE TABLE IF NOT EXISTS publication_capture_generations (
    token TEXT NOT NULL,
    path TEXT NOT NULL DEFAULT '',
    watermark INTEGER NOT NULL,
    PRIMARY KEY (token, path),
    CHECK (watermark >= 0)
);

CREATE TABLE IF NOT EXISTS publication_admission_sequence (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    value INTEGER NOT NULL,
    CHECK (value >= 0)
);

CREATE TABLE IF NOT EXISTS publication_job_admissions (
    job_id INTEGER PRIMARY KEY,
    admission_seq INTEGER NOT NULL UNIQUE,
    created_at INTEGER NOT NULL
);

-- Admission-ordering backfill under migration ownership: every job row that
-- already exists receives a durable sequence, oldest recorded admission
-- first, and the counter is advanced past all of them. Rows inserted later —
-- by any writer — are sequenced by the trigger below.
-- +goose StatementBegin
INSERT INTO publication_admission_sequence (id, value)
SELECT 1, 0
WHERE NOT EXISTS (SELECT 1 FROM publication_admission_sequence WHERE id = 1);

INSERT INTO publication_job_admissions (job_id, admission_seq, created_at)
SELECT ordered.id, ordered.rn, COALESCE(ordered.created_at, 0)
FROM (
    SELECT j.id AS id, ROW_NUMBER() OVER (ORDER BY COALESCE(j.created_at, 0), j.id) AS rn,
           j.created_at AS created_at
    FROM jobs j
    WHERE j.id NOT IN (SELECT a.job_id FROM publication_job_admissions a)
) ordered;

UPDATE publication_admission_sequence
   SET value = (SELECT COALESCE(MAX(admission_seq), 0) FROM publication_job_admissions)
 WHERE id = 1;
-- +goose StatementEnd

CREATE INDEX IF NOT EXISTS idx_publication_fences_project_root ON publication_fences(project_root, state);
CREATE INDEX IF NOT EXISTS idx_publication_fences_project ON publication_fences(project, state);
CREATE INDEX IF NOT EXISTS idx_publication_fences_state ON publication_fences(state);
CREATE INDEX IF NOT EXISTS idx_publication_use_leases_project_root ON publication_use_leases(project_root, kind);

-- Physical scope rows preserve a whole-root NULL separately from exact files.
-- Shared intersections align ancestor roots once for every raw writer; literal
-- substring comparisons keep '%' and '_' from acquiring wildcard semantics.
-- +goose StatementBegin
CREATE VIEW publication_held_fence_scopes AS
SELECT f.id AS fence_id, f.cutoff, f.project, f.project_root,
       CASE WHEN path.type = 'text' AND path.value != ''
            THEN rtrim(f.project_root, '/') || '/' || path.value END AS file_path
FROM publication_fences f
LEFT JOIN json_each(CASE WHEN json_valid(f.paths) THEN CASE WHEN json_type(f.paths) = 'array' THEN f.paths ELSE '[]' END ELSE '[]' END) path ON TRUE
WHERE f.state IN ('held', 'ready');
-- +goose StatementEnd

-- +goose StatementBegin
CREATE VIEW publication_fence_capture_intersections AS
WITH capture_scopes AS (
    SELECT s.token, s.project_root,
           CASE WHEN path.type = 'text' AND path.value != ''
                THEN rtrim(s.project_root, '/') || '/' || path.value END AS file_path
    FROM publication_capture_seals s
    LEFT JOIN json_each(CASE WHEN json_valid(s.paths) THEN CASE WHEN json_type(s.paths) = 'array' THEN s.paths ELSE '[]' END ELSE '[]' END) path ON TRUE
)
SELECT f.fence_id, f.cutoff, s.token AS capture_token,
       CASE WHEN f.file_path IS NULL AND s.file_path IS NULL
            THEN CASE WHEN (f.project_root = s.project_root OR substr(f.project_root, 1, length(rtrim(s.project_root, '/')) + 1) = rtrim(s.project_root, '/') || '/')
                      THEN f.project_root ELSE s.project_root END END AS whole_root,
       CASE WHEN f.file_path IS NOT NULL THEN f.file_path ELSE s.file_path END AS file_path
FROM publication_held_fence_scopes f
JOIN capture_scopes s ON
       (f.file_path IS NOT NULL AND s.file_path IS NOT NULL AND f.file_path = s.file_path)
    OR (f.file_path IS NULL AND s.file_path IS NOT NULL AND substr(s.file_path, 1, length(rtrim(f.project_root, '/')) + 1) = rtrim(f.project_root, '/') || '/')
    OR (s.file_path IS NULL AND f.file_path IS NOT NULL AND substr(f.file_path, 1, length(rtrim(s.project_root, '/')) + 1) = rtrim(s.project_root, '/') || '/')
    OR (f.file_path IS NULL AND s.file_path IS NULL AND
        ((f.project_root = s.project_root OR substr(f.project_root, 1, length(rtrim(s.project_root, '/')) + 1) = rtrim(s.project_root, '/') || '/') OR (s.project_root = f.project_root OR substr(s.project_root, 1, length(rtrim(f.project_root, '/')) + 1) = rtrim(f.project_root, '/') || '/')));
-- +goose StatementEnd

-- Current proof validity is shared by fresh admission and new metadata proof.
-- A retained same-ID origin may preserve its earlier generation; an actual new
-- INSERT (including REPLACE) may not inherit that exception.
-- +goose StatementBegin
CREATE VIEW publication_current_capture_proofs AS
SELECT s.token
FROM publication_capture_seals s
WHERE s.state = 'sealed'
  AND s.authority_id = (SELECT value FROM publication_fence_settings WHERE key = 'authority_id')
  AND json_valid(s.paths)
  AND json_type(CASE WHEN json_valid(s.paths) THEN s.paths ELSE 'null' END) = 'array'
  AND EXISTS (SELECT 1 FROM publication_capture_generations generation WHERE generation.token = s.token)
  AND NOT EXISTS (
      SELECT 1 FROM publication_capture_generations generation
      JOIN publication_scope_history history ON history.id > generation.watermark
      WHERE generation.token = s.token
        AND ((generation.path = '' AND substr(rtrim(history.project_root, '/') || '/' || history.path, 1, length(rtrim(s.project_root, '/')) + 1) = rtrim(s.project_root, '/') || '/')
             OR (generation.path != '' AND rtrim(history.project_root, '/') || '/' || history.path = rtrim(s.project_root, '/') || '/' || generation.path))
  )
  AND NOT EXISTS (
      SELECT 1 FROM json_each(CASE WHEN json_valid(s.paths) THEN CASE WHEN json_type(s.paths) = 'array' THEN s.paths ELSE '[]' END ELSE '[]' END) scope_path
      WHERE scope_path.type != 'text' OR scope_path.value = ''
         OR NOT EXISTS (SELECT 1 FROM publication_capture_generations generation
                        WHERE generation.token = s.token AND generation.path = scope_path.value)
  )
  AND NOT EXISTS (
      SELECT 1 FROM publication_capture_generations generation
      WHERE generation.token = s.token
        AND ((generation.path = '' AND json_array_length(CASE WHEN json_valid(s.paths) THEN CASE WHEN json_type(s.paths) = 'array' THEN s.paths ELSE '[]' END ELSE '[]' END) != 0)
             OR (generation.path != '' AND NOT EXISTS (
                 SELECT 1 FROM json_each(CASE WHEN json_valid(s.paths) THEN CASE WHEN json_type(s.paths) = 'array' THEN s.paths ELSE '[]' END ELSE '[]' END) scope_path WHERE scope_path.value = generation.path)))
  );
-- +goose StatementEnd

-- ---------------------------------------------------------------------------
-- Durable admission ordering.
--
-- Every actual jobs INSERT gets a fresh monotonic admission sequence and
-- atomically validates and binds its original custody. REPLACE creates a new
-- row and cannot inherit the deleted row's admission or origin map. An
-- ON CONFLICT ... DO UPDATE does not fire AFTER INSERT: retained same-ID
-- work keeps its existing admission and canonical history. All decisions
-- live in pure SQLite so legacy and native writers have the same boundary.
-- External-executor observations and ledger-before-submit records do not
-- consume local originals. Their backend owns execution; a native SkyPilot
-- launch registers its actual local upload as a separate scoped reader.
-- Explicit capture evidence still crosses the ordinary proof boundary.
-- +goose StatementBegin
CREATE TRIGGER jobs_publication_admission_record AFTER INSERT ON jobs FOR EACH ROW
BEGIN
    UPDATE publication_admission_sequence SET value = value + 1 WHERE id = 1;
    INSERT INTO publication_job_admissions (job_id, admission_seq, created_at)
    VALUES (NEW.id, (SELECT value FROM publication_admission_sequence WHERE id = 1), COALESCE(NEW.created_at, 0))
    ON CONFLICT(job_id) DO UPDATE SET admission_seq = excluded.admission_seq, created_at = excluded.created_at;
SELECT RAISE(ABORT, 'weft: publication capture evidence is not a valid sealed origin proof')
WHERE (json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') IS NOT NULL
       AND json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') != 'array')
   OR EXISTS (
       SELECT 1 FROM json_each(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') ref
       WHERE NOT EXISTS (
           SELECT 1 FROM publication_capture_seals seal
           WHERE ref.type = 'object' AND seal.token = CASE WHEN ref.type = 'object' THEN json_extract(ref.value, '$.token') END
             AND seal.state = 'sealed'
             AND seal.authority_id = (SELECT value FROM publication_fence_settings WHERE key = 'authority_id')
             AND (EXISTS (SELECT 1 FROM publication_current_capture_proofs proof WHERE proof.token = seal.token))
       )
   );
    SELECT RAISE(ABORT, 'weft: publication fence cannot admit unknown original scope')
    WHERE (COALESCE(NEW.backend, '') != 'skypilot' OR json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication') IS NOT NULL)
      AND EXISTS (SELECT 1 FROM publication_fences WHERE state IN ('held', 'ready'))
      AND (COALESCE(json_extract(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.origins_known'), 0) != 1
           OR COALESCE(json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures'), '') != 'array'
           OR COALESCE(json_array_length(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures'), 0) = 0);
    SELECT RAISE(ABORT, 'weft: publication fence holds this project scope')
    WHERE ((COALESCE(NEW.backend, '') != 'skypilot' OR json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication') IS NOT NULL)
      AND EXISTS (SELECT 1 FROM publication_held_fence_scopes scope
                  WHERE ((COALESCE(NEW.project_root, '') != '' AND
              ((scope.file_path IS NOT NULL AND substr(scope.file_path, 1, length(rtrim(NEW.project_root, '/')) + 1) = rtrim(NEW.project_root, '/') || '/')
               OR (scope.file_path IS NULL AND ((scope.project_root = NEW.project_root OR substr(scope.project_root, 1, length(rtrim(NEW.project_root, '/')) + 1) = rtrim(NEW.project_root, '/') || '/') OR (NEW.project_root = scope.project_root OR substr(NEW.project_root, 1, length(rtrim(scope.project_root, '/')) + 1) = rtrim(scope.project_root, '/') || '/')))))
             OR (COALESCE(NEW.project_root, '') = '' AND COALESCE(NEW.project, '') != '' AND scope.project = NEW.project))))
       OR EXISTS (SELECT 1 FROM publication_fence_capture_intersections overlap
                  JOIN json_each(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') ref ON overlap.capture_token = CASE WHEN ref.type = 'object' THEN json_extract(ref.value, '$.token') END);
    DELETE FROM publication_capture_admissions WHERE job_id = NEW.id;
    INSERT INTO publication_capture_admissions (capture_token, job_id, project_root, created_at)
    SELECT seal.token, NEW.id, seal.project_root, unixepoch()
    FROM json_each(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') ref
    JOIN publication_capture_seals seal ON seal.token = CASE WHEN ref.type = 'object' THEN json_extract(ref.value, '$.token') END
    WHERE seal.state = 'sealed'
    ON CONFLICT(capture_token, job_id) DO NOTHING;
END;
-- +goose StatementEnd

-- A deleted job row takes its admission record and its canonical origin
-- bindings with it. Custody of a sealed capture itself survives (the seal
-- rows are independent); what dies is the dead job's claim on them, so a
-- later reinsert of a borrowed or recycled pre-cutoff ID is new work and
-- cannot acquire the former row's drain permission.
-- +goose StatementBegin
CREATE TRIGGER jobs_publication_custody_forget AFTER DELETE ON jobs FOR EACH ROW BEGIN DELETE FROM publication_job_admissions WHERE job_id = OLD.id; DELETE FROM publication_capture_admissions WHERE job_id = OLD.id; END
-- +goose StatementEnd

-- ---------------------------------------------------------------------------
-- The admission boundary is the jobs INSERT itself — shared by direct,
-- socket, edge, batch, retry, and legacy writers — plus the project and
-- project_root UPDATE columns, so no row can be renamed into, out of, or
-- across a held scope, and neither a check-before-insert race nor a basename
-- match is ever trusted on its own.
--
-- Both triggers are pure built-in SQLite: no process-registered SQL function
-- is consulted, so an old or functionless writer cannot fail to load the
-- boundary (statement compilation never depends on this process), cannot
-- bypass a held scope, and cannot break ordinary accepted status
-- reconciliation — the trigger's decision is evaluated identically for every
-- writer.
--
-- The INSERT trigger makes two decisions, in order.
--
-- 1. Presented capture evidence is validated inside the database itself:
--    every token a row carries must exist in publication_capture_seals, be
--    'sealed' under the current authority, and carry a current origin
--    generation for its sealed scope — unless it is already durably bound to
--    this same job id, in which case the row keeps its genuine prior custody
--    (a retained same-ID retry never re-ages its origins, and no other job's
--    binding can admit new stale work). Unknown, withdrawn,
--    wrong-authority, stale-generation, and malformed evidence refuses the
--    INSERT for every writer, raw SQL included. A seal with whole-root
--    binding (path '') is stale once any later history row exists for its
--    root; a path-bound seal is stale once the history of any bound path
--    passes its watermark; a seal with missing bindings, or with a sealed
--    path that carries no binding, is invalid by construction.
--
-- 2. A held or ready fence positively matches a row only by overlapping
--    scope: its canonical project_root, its claimed project name when
--    identity is unproven, or the sealed original-origin root and positively
--    overlapping file scope of any capture token the row itself presents (so
--    a packet sealed against an original root cannot become unrelated by
--    later submission from a private tmp or worktree, while a genuinely
--    nonmatching capture of the same root stays admissible). An empty fence
--    path list or an empty capture path list is the unknown scope and covers
--    the whole project — never "no files". A row whose own metadata declares
--    its origin closure incomplete (publication.origins_known = false) is
--    unknown work: with any fence held it cannot slip through merely because
--    its primary packet cwd or display name is unrelated. Everything
--    positively nonmatching is never gated by this boundary: complete,
--    valid, unrelated origins stay admissible — this is not a global
--    admission pause.
--
-- The decision refuses every gated statement that is not positively accepted
-- pre-cutoff work: a gated row must already carry a durable admission
-- sequence strictly below the matched fences' earliest cutoff. New work,
-- unknown ordering, and post-cutoff rows refuse; accepted pre-cutoff work
-- drains. For UPDATE, a row additionally may not reauthorize itself: a
-- proven root cannot be shed or moved, and a claimed project cannot be
-- renamed away from the recorded one, while a fence matches either scope.
-- +goose StatementBegin
CREATE TRIGGER jobs_publication_scope_admission_insert BEFORE INSERT ON jobs FOR EACH ROW
WHEN json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication') IS NOT NULL
BEGIN
SELECT RAISE(ABORT, 'weft: publication capture evidence is not a valid sealed origin proof')
WHERE (json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') IS NOT NULL
       AND json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') != 'array')
   OR EXISTS (
       SELECT 1 FROM json_each(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') ref
       WHERE NOT EXISTS (
           SELECT 1 FROM publication_capture_seals seal
           WHERE ref.type = 'object' AND seal.token = CASE WHEN ref.type = 'object' THEN json_extract(ref.value, '$.token') END
             AND seal.state = 'sealed'
             AND seal.authority_id = (SELECT value FROM publication_fence_settings WHERE key = 'authority_id')
             AND (EXISTS (SELECT 1 FROM publication_capture_admissions binding
                          JOIN jobs original ON original.id = binding.job_id
                          WHERE binding.capture_token = seal.token AND original.id = NEW.id) OR EXISTS (SELECT 1 FROM publication_current_capture_proofs proof WHERE proof.token = seal.token))
       )
   );
SELECT RAISE(ABORT, 'weft: publication fence holds this project scope')
WHERE EXISTS (
    WITH old_origins AS (
        SELECT seal.project_root, seal.paths
        FROM publication_capture_admissions binding
        JOIN publication_capture_seals seal ON seal.token = binding.capture_token
        WHERE binding.job_id = NEW.id AND seal.state = 'sealed'
          AND json_valid(seal.paths)
          AND json_type(CASE WHEN json_valid(seal.paths) THEN seal.paths ELSE 'null' END) = 'array' 
        UNION ALL
        SELECT original.project_root, '[]'
        FROM jobs original
        WHERE original.id = NEW.id AND COALESCE(original.project_root, '') != ''
          AND NOT EXISTS (SELECT 1 FROM publication_capture_admissions binding WHERE binding.job_id = original.id)
    ), affected AS (
        SELECT overlap.cutoff, overlap.whole_root, overlap.file_path
        FROM publication_fence_capture_intersections overlap
        JOIN json_each(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') ref ON overlap.capture_token = CASE WHEN ref.type = 'object' THEN json_extract(ref.value, '$.token') END
    )
    SELECT 1 FROM affected
    WHERE NOT EXISTS (
        SELECT 1 FROM jobs original
        JOIN publication_job_admissions admission ON admission.job_id = original.id
        WHERE original.id = NEW.id AND admission.admission_seq < affected.cutoff
          AND EXISTS (SELECT 1 FROM old_origins prior WHERE ((affected.whole_root IS NOT NULL AND json_array_length(prior.paths) = 0
                     AND (affected.whole_root = prior.project_root OR substr(affected.whole_root, 1, length(rtrim(prior.project_root, '/')) + 1) = rtrim(prior.project_root, '/') || '/'))
                 OR (affected.file_path IS NOT NULL AND
                     ((json_array_length(prior.paths) = 0 AND substr(affected.file_path, 1, length(rtrim(prior.project_root, '/')) + 1) = rtrim(prior.project_root, '/') || '/')
                      OR EXISTS (SELECT 1 FROM json_each(prior.paths) owned_path
                                 WHERE owned_path.type = 'text' AND rtrim(prior.project_root, '/') || '/' || owned_path.value = affected.file_path)))))
    )
);
END;
-- +goose StatementEnd

-- The UPDATE decision, in order: a row with a proven root may not move
-- itself into a different canonical root, nor shed the root, and a claimed
-- project may not be renamed away from the recorded one, while a fence
-- matches either scope (attaching a root to an identity-unproven row stays
-- possible for accepted work); and only positively accepted pre-cutoff work
-- passes — unknown ordering and post-cutoff rows refuse. Capture-scope
-- matching uses the same positively overlapping file scopes as the INSERT
-- boundary; metadata-only updates never fire this trigger, so ordinary
-- accepted status reconciliation and custody-preserving metadata writes stay
-- usable.
-- +goose StatementBegin
CREATE TRIGGER jobs_publication_scope_admission_update
BEFORE UPDATE OF project, project_root ON jobs FOR EACH ROW
WHEN COALESCE(NEW.backend, '') != 'skypilot' OR json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication') IS NOT NULL
BEGIN
SELECT RAISE(ABORT, 'weft: publication fence holds this project scope')
WHERE EXISTS (
    WITH old_origins AS (
        SELECT seal.project_root, seal.paths
        FROM publication_capture_admissions binding
        JOIN publication_capture_seals seal ON seal.token = binding.capture_token
        WHERE binding.job_id = OLD.id AND seal.state = 'sealed'
          AND json_valid(seal.paths)
          AND json_type(CASE WHEN json_valid(seal.paths) THEN seal.paths ELSE 'null' END) = 'array' 
    ), matched AS (
        SELECT scope.* FROM publication_held_fence_scopes scope
        WHERE ((COALESCE(NEW.project_root, '') != '' AND
              ((scope.file_path IS NOT NULL AND substr(scope.file_path, 1, length(rtrim(NEW.project_root, '/')) + 1) = rtrim(NEW.project_root, '/') || '/')
               OR (scope.file_path IS NULL AND ((scope.project_root = NEW.project_root OR substr(scope.project_root, 1, length(rtrim(NEW.project_root, '/')) + 1) = rtrim(NEW.project_root, '/') || '/') OR (NEW.project_root = scope.project_root OR substr(NEW.project_root, 1, length(rtrim(scope.project_root, '/')) + 1) = rtrim(scope.project_root, '/') || '/')))))
             OR (COALESCE(NEW.project_root, '') = '' AND COALESCE(NEW.project, '') != '' AND scope.project = NEW.project))
           OR ((COALESCE(OLD.project_root, '') != '' AND
              ((scope.file_path IS NOT NULL AND substr(scope.file_path, 1, length(rtrim(OLD.project_root, '/')) + 1) = rtrim(OLD.project_root, '/') || '/')
               OR (scope.file_path IS NULL AND ((scope.project_root = OLD.project_root OR substr(scope.project_root, 1, length(rtrim(OLD.project_root, '/')) + 1) = rtrim(OLD.project_root, '/') || '/') OR (OLD.project_root = scope.project_root OR substr(OLD.project_root, 1, length(rtrim(scope.project_root, '/')) + 1) = rtrim(scope.project_root, '/') || '/')))))
             OR (COALESCE(OLD.project_root, '') = '' AND COALESCE(OLD.project, '') != '' AND scope.project = OLD.project))
           OR EXISTS (SELECT 1 FROM publication_fence_capture_intersections overlap
                      JOIN publication_capture_admissions binding ON binding.capture_token = overlap.capture_token
                      WHERE binding.job_id = OLD.id AND overlap.fence_id = scope.fence_id)
           OR EXISTS (SELECT 1 FROM publication_fence_capture_intersections overlap
                      JOIN json_each(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') ref ON overlap.capture_token = CASE WHEN ref.type = 'object' THEN json_extract(ref.value, '$.token') END
                      WHERE overlap.fence_id = scope.fence_id)
    ), attachment AS (
        SELECT scope.cutoff,
               CASE WHEN scope.file_path IS NULL
                    THEN CASE WHEN (scope.project_root = NEW.project_root OR substr(scope.project_root, 1, length(rtrim(NEW.project_root, '/')) + 1) = rtrim(NEW.project_root, '/') || '/')
                              THEN scope.project_root ELSE NEW.project_root END END AS whole_root,
               scope.file_path
        FROM matched scope
        WHERE COALESCE(OLD.project_root, '') = '' AND COALESCE(NEW.project_root, '') != ''
          AND ((COALESCE(NEW.project_root, '') != '' AND
              ((scope.file_path IS NOT NULL AND substr(scope.file_path, 1, length(rtrim(NEW.project_root, '/')) + 1) = rtrim(NEW.project_root, '/') || '/')
               OR (scope.file_path IS NULL AND ((scope.project_root = NEW.project_root OR substr(scope.project_root, 1, length(rtrim(NEW.project_root, '/')) + 1) = rtrim(NEW.project_root, '/') || '/') OR (NEW.project_root = scope.project_root OR substr(NEW.project_root, 1, length(rtrim(scope.project_root, '/')) + 1) = rtrim(scope.project_root, '/') || '/')))))
             OR (COALESCE(NEW.project_root, '') = '' AND COALESCE(NEW.project, '') != '' AND scope.project = NEW.project))
    )
    SELECT 1 FROM matched
    WHERE (COALESCE(OLD.project_root, '') != '' AND COALESCE(NEW.project_root, '') != OLD.project_root)
       OR (COALESCE(NEW.project, '') != '' AND COALESCE(OLD.project, '') != '' AND NEW.project != OLD.project)
       OR NOT EXISTS (SELECT 1 FROM publication_job_admissions admission
                      WHERE admission.job_id = OLD.id AND admission.admission_seq < matched.cutoff)
       OR EXISTS (SELECT 1 FROM attachment affected
                  WHERE affected.cutoff = matched.cutoff
                    AND NOT EXISTS (SELECT 1 FROM old_origins prior WHERE ((affected.whole_root IS NOT NULL AND json_array_length(prior.paths) = 0
                     AND (affected.whole_root = prior.project_root OR substr(affected.whole_root, 1, length(rtrim(prior.project_root, '/')) + 1) = rtrim(prior.project_root, '/') || '/'))
                 OR (affected.file_path IS NOT NULL AND
                     ((json_array_length(prior.paths) = 0 AND substr(affected.file_path, 1, length(rtrim(prior.project_root, '/')) + 1) = rtrim(prior.project_root, '/') || '/')
                      OR EXISTS (SELECT 1 FROM json_each(prior.paths) owned_path
                                 WHERE owned_path.type = 'text' AND rtrim(prior.project_root, '/') || '/' || owned_path.value = affected.file_path))))))
);
END;
-- +goose StatementEnd

-- Missing evidence is unknown, not an empty complete origin set. Legacy and
-- raw writers cannot evade a held fence by omitting the publication member,
-- claiming completeness without any proof, or using an unrelated packet cwd.
-- Existing actual rows retain their admission identity; deleted IDs do not.
-- +goose StatementBegin
CREATE TRIGGER jobs_publication_origin_completeness_insert
BEFORE INSERT ON jobs
FOR EACH ROW
WHEN (COALESCE(NEW.backend, '') != 'skypilot' OR json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication') IS NOT NULL)
 AND EXISTS (SELECT 1 FROM publication_fences WHERE state IN ('held', 'ready'))
 AND NOT EXISTS (SELECT 1 FROM jobs WHERE id = NEW.id)
 AND (
   COALESCE(json_extract(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.origins_known'), 0) != 1
   OR COALESCE(json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures'), '') != 'array'
   OR COALESCE(json_array_length(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures'), 0) = 0
 )
BEGIN
 SELECT RAISE(ABORT, 'weft: publication fence cannot admit unknown original scope');
END;
-- +goose StatementEnd

-- Capture custody is appended at the canonical SQL write, including raw and
-- legacy job/attempt writers. Metadata cannot borrow another admitted scope.

-- +goose StatementBegin
CREATE TRIGGER jobs_publication_capture_validate_update BEFORE UPDATE OF job_metadata ON jobs FOR EACH ROW
WHEN json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication') IS NOT NULL AND json_extract(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication') IS NOT json_extract(CASE WHEN json_valid(COALESCE(OLD.job_metadata, '')) THEN OLD.job_metadata ELSE '{}' END, '$.publication')
BEGIN
SELECT RAISE(ABORT, 'weft: publication capture evidence is not a valid sealed origin proof')
WHERE (json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') IS NOT NULL
       AND json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') != 'array')
   OR EXISTS (
       SELECT 1 FROM json_each(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') ref
       WHERE NOT EXISTS (
           SELECT 1 FROM publication_capture_seals seal
           WHERE ref.type = 'object' AND seal.token = CASE WHEN ref.type = 'object' THEN json_extract(ref.value, '$.token') END
             AND seal.state = 'sealed'
             AND seal.authority_id = (SELECT value FROM publication_fence_settings WHERE key = 'authority_id')
             AND (EXISTS (SELECT 1 FROM publication_capture_admissions binding
                          JOIN jobs original ON original.id = binding.job_id
                          WHERE binding.capture_token = seal.token AND original.id = NEW.id) OR EXISTS (SELECT 1 FROM publication_current_capture_proofs proof WHERE proof.token = seal.token))
       )
   );
SELECT RAISE(ABORT, 'weft: publication fence holds this project scope')
WHERE EXISTS (
    WITH old_origins AS (
        SELECT seal.project_root, seal.paths
        FROM publication_capture_admissions binding
        JOIN publication_capture_seals seal ON seal.token = binding.capture_token
        WHERE binding.job_id = NEW.id AND seal.state = 'sealed'
          AND json_valid(seal.paths)
          AND json_type(CASE WHEN json_valid(seal.paths) THEN seal.paths ELSE 'null' END) = 'array' 
        UNION ALL
        SELECT original.project_root, '[]'
        FROM jobs original
        WHERE original.id = NEW.id AND COALESCE(original.project_root, '') != ''
          AND NOT EXISTS (SELECT 1 FROM publication_capture_admissions binding WHERE binding.job_id = original.id)
    ), affected AS (
        SELECT overlap.cutoff, overlap.whole_root, overlap.file_path
        FROM publication_fence_capture_intersections overlap
        JOIN json_each(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') ref ON overlap.capture_token = CASE WHEN ref.type = 'object' THEN json_extract(ref.value, '$.token') END
    )
    SELECT 1 FROM affected
    WHERE NOT EXISTS (
        SELECT 1 FROM jobs original
        JOIN publication_job_admissions admission ON admission.job_id = original.id
        WHERE original.id = NEW.id AND admission.admission_seq < affected.cutoff
          AND EXISTS (SELECT 1 FROM old_origins prior WHERE ((affected.whole_root IS NOT NULL AND json_array_length(prior.paths) = 0
                     AND (affected.whole_root = prior.project_root OR substr(affected.whole_root, 1, length(rtrim(prior.project_root, '/')) + 1) = rtrim(prior.project_root, '/') || '/'))
                 OR (affected.file_path IS NOT NULL AND
                     ((json_array_length(prior.paths) = 0 AND substr(affected.file_path, 1, length(rtrim(prior.project_root, '/')) + 1) = rtrim(prior.project_root, '/') || '/')
                      OR EXISTS (SELECT 1 FROM json_each(prior.paths) owned_path
                                 WHERE owned_path.type = 'text' AND rtrim(prior.project_root, '/') || '/' || owned_path.value = affected.file_path)))))
    )
);
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER jobs_publication_capture_bind_update AFTER UPDATE OF job_metadata ON jobs FOR EACH ROW
WHEN json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') = 'array'
 AND json_extract(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication')
     IS NOT json_extract(CASE WHEN json_valid(COALESCE(OLD.job_metadata, '')) THEN OLD.job_metadata ELSE '{}' END, '$.publication')
BEGIN
    INSERT INTO publication_capture_admissions (capture_token, job_id, project_root, created_at)
    SELECT seal.token, NEW.id, seal.project_root, unixepoch()
    FROM json_each(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') ref
    JOIN publication_capture_seals seal ON seal.token = json_extract(ref.value, '$.token')
    WHERE seal.state = 'sealed'
    ON CONFLICT(capture_token, job_id) DO NOTHING;
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER attempts_publication_capture_validate_insert BEFORE INSERT ON job_attempts FOR EACH ROW
WHEN json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication') IS NOT NULL
BEGIN
SELECT RAISE(ABORT, 'weft: publication capture evidence is not a valid sealed origin proof')
WHERE (json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') IS NOT NULL
       AND json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') != 'array')
   OR EXISTS (
       SELECT 1 FROM json_each(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') ref
       WHERE NOT EXISTS (
           SELECT 1 FROM publication_capture_seals seal
           WHERE ref.type = 'object' AND seal.token = CASE WHEN ref.type = 'object' THEN json_extract(ref.value, '$.token') END
             AND seal.state = 'sealed'
             AND seal.authority_id = (SELECT value FROM publication_fence_settings WHERE key = 'authority_id')
             AND (EXISTS (SELECT 1 FROM publication_capture_admissions binding
                          JOIN jobs original ON original.id = binding.job_id
                          WHERE binding.capture_token = seal.token AND original.id = NEW.job_id) OR EXISTS (SELECT 1 FROM publication_current_capture_proofs proof WHERE proof.token = seal.token))
       )
   );
SELECT RAISE(ABORT, 'weft: publication fence holds this project scope')
WHERE EXISTS (
    WITH old_origins AS (
        SELECT seal.project_root, seal.paths
        FROM publication_capture_admissions binding
        JOIN publication_capture_seals seal ON seal.token = binding.capture_token
        WHERE binding.job_id = NEW.job_id AND seal.state = 'sealed'
          AND json_valid(seal.paths)
          AND json_type(CASE WHEN json_valid(seal.paths) THEN seal.paths ELSE 'null' END) = 'array' 
        UNION ALL
        SELECT original.project_root, '[]'
        FROM jobs original
        WHERE original.id = NEW.job_id AND COALESCE(original.project_root, '') != ''
          AND NOT EXISTS (SELECT 1 FROM publication_capture_admissions binding WHERE binding.job_id = original.id)
    ), affected AS (
        SELECT overlap.cutoff, overlap.whole_root, overlap.file_path
        FROM publication_fence_capture_intersections overlap
        JOIN json_each(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') ref ON overlap.capture_token = CASE WHEN ref.type = 'object' THEN json_extract(ref.value, '$.token') END
    )
    SELECT 1 FROM affected
    WHERE NOT EXISTS (
        SELECT 1 FROM jobs original
        JOIN publication_job_admissions admission ON admission.job_id = original.id
        WHERE original.id = NEW.job_id AND admission.admission_seq < affected.cutoff
          AND EXISTS (SELECT 1 FROM old_origins prior WHERE ((affected.whole_root IS NOT NULL AND json_array_length(prior.paths) = 0
                     AND (affected.whole_root = prior.project_root OR substr(affected.whole_root, 1, length(rtrim(prior.project_root, '/')) + 1) = rtrim(prior.project_root, '/') || '/'))
                 OR (affected.file_path IS NOT NULL AND
                     ((json_array_length(prior.paths) = 0 AND substr(affected.file_path, 1, length(rtrim(prior.project_root, '/')) + 1) = rtrim(prior.project_root, '/') || '/')
                      OR EXISTS (SELECT 1 FROM json_each(prior.paths) owned_path
                                 WHERE owned_path.type = 'text' AND rtrim(prior.project_root, '/') || '/' || owned_path.value = affected.file_path)))))
    )
);
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER attempts_publication_capture_bind_insert AFTER INSERT ON job_attempts FOR EACH ROW
WHEN json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') = 'array'
BEGIN
    INSERT INTO publication_capture_admissions (capture_token, job_id, project_root, created_at)
    SELECT seal.token, NEW.job_id, seal.project_root, unixepoch()
    FROM json_each(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') ref
    JOIN publication_capture_seals seal ON seal.token = json_extract(ref.value, '$.token')
    WHERE seal.state = 'sealed'
    ON CONFLICT(capture_token, job_id) DO NOTHING;
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER attempts_publication_capture_validate_update BEFORE UPDATE OF job_metadata ON job_attempts FOR EACH ROW
WHEN json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication') IS NOT NULL AND json_extract(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication') IS NOT json_extract(CASE WHEN json_valid(COALESCE(OLD.job_metadata, '')) THEN OLD.job_metadata ELSE '{}' END, '$.publication')
BEGIN
SELECT RAISE(ABORT, 'weft: publication capture evidence is not a valid sealed origin proof')
WHERE (json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') IS NOT NULL
       AND json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') != 'array')
   OR EXISTS (
       SELECT 1 FROM json_each(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') ref
       WHERE NOT EXISTS (
           SELECT 1 FROM publication_capture_seals seal
           WHERE ref.type = 'object' AND seal.token = CASE WHEN ref.type = 'object' THEN json_extract(ref.value, '$.token') END
             AND seal.state = 'sealed'
             AND seal.authority_id = (SELECT value FROM publication_fence_settings WHERE key = 'authority_id')
             AND (EXISTS (SELECT 1 FROM publication_capture_admissions binding
                          JOIN jobs original ON original.id = binding.job_id
                          WHERE binding.capture_token = seal.token AND original.id = NEW.job_id) OR EXISTS (SELECT 1 FROM publication_current_capture_proofs proof WHERE proof.token = seal.token))
       )
   );
SELECT RAISE(ABORT, 'weft: publication fence holds this project scope')
WHERE EXISTS (
    WITH old_origins AS (
        SELECT seal.project_root, seal.paths
        FROM publication_capture_admissions binding
        JOIN publication_capture_seals seal ON seal.token = binding.capture_token
        WHERE binding.job_id = NEW.job_id AND seal.state = 'sealed'
          AND json_valid(seal.paths)
          AND json_type(CASE WHEN json_valid(seal.paths) THEN seal.paths ELSE 'null' END) = 'array' 
        UNION ALL
        SELECT original.project_root, '[]'
        FROM jobs original
        WHERE original.id = NEW.job_id AND COALESCE(original.project_root, '') != ''
          AND NOT EXISTS (SELECT 1 FROM publication_capture_admissions binding WHERE binding.job_id = original.id)
    ), affected AS (
        SELECT overlap.cutoff, overlap.whole_root, overlap.file_path
        FROM publication_fence_capture_intersections overlap
        JOIN json_each(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') ref ON overlap.capture_token = CASE WHEN ref.type = 'object' THEN json_extract(ref.value, '$.token') END
    )
    SELECT 1 FROM affected
    WHERE NOT EXISTS (
        SELECT 1 FROM jobs original
        JOIN publication_job_admissions admission ON admission.job_id = original.id
        WHERE original.id = NEW.job_id AND admission.admission_seq < affected.cutoff
          AND EXISTS (SELECT 1 FROM old_origins prior WHERE ((affected.whole_root IS NOT NULL AND json_array_length(prior.paths) = 0
                     AND (affected.whole_root = prior.project_root OR substr(affected.whole_root, 1, length(rtrim(prior.project_root, '/')) + 1) = rtrim(prior.project_root, '/') || '/'))
                 OR (affected.file_path IS NOT NULL AND
                     ((json_array_length(prior.paths) = 0 AND substr(affected.file_path, 1, length(rtrim(prior.project_root, '/')) + 1) = rtrim(prior.project_root, '/') || '/')
                      OR EXISTS (SELECT 1 FROM json_each(prior.paths) owned_path
                                 WHERE owned_path.type = 'text' AND rtrim(prior.project_root, '/') || '/' || owned_path.value = affected.file_path)))))
    )
);
END;
-- +goose StatementEnd

-- +goose StatementBegin
CREATE TRIGGER attempts_publication_capture_bind_update AFTER UPDATE OF job_metadata ON job_attempts FOR EACH ROW
WHEN json_type(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') = 'array'
 AND json_extract(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication')
     IS NOT json_extract(CASE WHEN json_valid(COALESCE(OLD.job_metadata, '')) THEN OLD.job_metadata ELSE '{}' END, '$.publication')
BEGIN
    INSERT INTO publication_capture_admissions (capture_token, job_id, project_root, created_at)
    SELECT seal.token, NEW.job_id, seal.project_root, unixepoch()
    FROM json_each(CASE WHEN json_valid(COALESCE(NEW.job_metadata, '')) THEN NEW.job_metadata ELSE '{}' END, '$.publication.captures') ref
    JOIN publication_capture_seals seal ON seal.token = json_extract(ref.value, '$.token')
    WHERE seal.state = 'sealed'
    ON CONFLICT(capture_token, job_id) DO NOTHING;
END;
-- +goose StatementEnd

-- +goose Down
DROP TRIGGER IF EXISTS jobs_publication_capture_validate_update;
DROP TRIGGER IF EXISTS jobs_publication_capture_bind_update;
DROP TRIGGER IF EXISTS attempts_publication_capture_validate_insert;
DROP TRIGGER IF EXISTS attempts_publication_capture_bind_insert;
DROP TRIGGER IF EXISTS attempts_publication_capture_validate_update;
DROP TRIGGER IF EXISTS attempts_publication_capture_bind_update;
DROP TRIGGER IF EXISTS jobs_publication_origin_completeness_insert;
DROP TRIGGER IF EXISTS jobs_publication_scope_admission_update;
DROP TRIGGER IF EXISTS jobs_publication_scope_admission_insert;
DROP TRIGGER IF EXISTS jobs_publication_custody_forget;
DROP TRIGGER IF EXISTS jobs_publication_admission_record;
DROP VIEW IF EXISTS publication_current_capture_proofs;
DROP VIEW IF EXISTS publication_fence_capture_intersections;
DROP VIEW IF EXISTS publication_held_fence_scopes;
DROP INDEX IF EXISTS idx_publication_scope_history_root;
DROP INDEX IF EXISTS idx_publication_capture_admissions_job;
DROP TABLE IF EXISTS publication_capture_generations;
DROP TABLE IF EXISTS publication_lease_generations;
DROP TABLE IF EXISTS publication_scope_history;
DROP TABLE IF EXISTS publication_capture_admissions;
DROP TABLE IF EXISTS publication_job_admissions;
DROP TABLE IF EXISTS publication_admission_sequence;
DROP INDEX IF EXISTS idx_publication_fences_state;
DROP INDEX IF EXISTS idx_publication_capture_seals_lease_sealed;
DROP INDEX IF EXISTS idx_publication_capture_seals_root;
DROP TABLE IF EXISTS publication_capture_seals;
DROP INDEX IF EXISTS idx_publication_use_leases_project_root;
DROP INDEX IF EXISTS idx_publication_fences_project;
DROP INDEX IF EXISTS idx_publication_fences_project_root;
DROP TABLE IF EXISTS publication_use_leases;
DROP TABLE IF EXISTS publication_fences;
DROP TABLE IF EXISTS publication_fence_settings;
