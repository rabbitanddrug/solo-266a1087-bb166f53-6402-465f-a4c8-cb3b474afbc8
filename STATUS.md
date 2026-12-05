# Status

## Implemented

- **FastAPI service** with endpoints:
  - `POST /sessions/{session_id}/domains/{domain_id}/primary/submissions`
  - `POST /sessions/{session_id}/domains/{domain_id}/backup/submissions`
  - `POST /sessions/{session_id}/domains/{domain_id}/backfill`
  - `GET  /sessions/{session_id}/domains/{domain_id}/query`
  - `POST /path-verifications` — path verification (路径核查)
  - `GET  /health`
- **Path verification** (`app/topology.py`, `Reconciler.verify_paths`):
  - Input: five-tuple, closed UTC-ms investigation window, DAG topology
    of observation points (each `(export session, observation domain)`),
    ingress and egress nodes.
  - Topology validation rejects duplicate nodes/edges, unknown edge
    endpoints, self loops and directed cycles (`422 invalid_topology`).
  - DAG path enumeration from ingress to egress in deterministic order,
    with an enumeration safety bound and truncation flag.
  - Per-hop evidence = clean archived records with the identical
    five-tuple and `window_start_ms`/`window_end_ms` closed interval
    intersecting the investigation window; conflicted positions are
    excluded; missing/malformed time fields are skipped.
  - Per-hop output: chosen record with window start sequence number,
    window position, seq, source and UTC-ms window, plus alternatives.
  - Path-level overlap of all hop windows and the investigation window;
    `null` when the hops share no common instant.
  - `no_complete_evidence` / `single_candidate` /
    `multiple_candidates`, dedup by observation-point sequence, at most
    two paths returned with `results_truncated`, plus
    `nodes_without_evidence`.
  - **Committed-state snapshots**: every submission/backfill bumps a
    monotonic `commit_seq` (new `meta` table); each verification reads
    one SQLite read transaction and reports its `commit_seq`, so
    concurrent 补交 cannot change an in-flight answer and re-verification
    picks up backfilled evidence and newly conflicted records.
- **Per export-session and observation-domain state** in SQLite
  (persistent; WAL mode; survives restart).
- **32-bit wrap-safe window positions**: a record's slot is
  `(seq - start_seq) mod 2**32`, valid because `expected_records < 2**31`.
  Re-deliveries across the wrap land on the same position.
- **Source lifecycles**: primary archives immediately; backup is stored as
  pending observations and only enters the archive on NMS-initiated
  backfill.
- **Backfill rule**: fills only positions absent from the archive whose
  observations are unambiguous, writing the original content once. Retries
  add no records but still report packets/records actually scanned.
- **Conflict rule**: >1 distinct canonical content at a position is a
  conflict regardless of source and regardless of prior archival. Conflicts
  are excluded from the clean archived set; the archive is never rewritten.
- **Query**: clean archived records (with source), conflicts (all variants
  and sources), and remaining gap intervals. Archived/conflict/gap
  partition each window.
- **Canonical record comparison** via sorted-key JSON; key order is not a
  conflict; `NaN`/`Infinity` rejected.
- **Docker Compose** (`Dockerfile` + `docker-compose.yml`), persistent
  volume, healthcheck.
- **Executable example** (`examples/demo.py`, stdlib only).

## Verified

- `python3 -m pytest -q` → **85 passed** (46 pre-existing + 39 new:
  12 topology/DAG unit tests, 18 engine-level verification tests,
  9 HTTP-level verification tests).
- New tests cover: diamond single/multiple/no-evidence classification;
  closed-window endpoint touching and non-intersection; five-tuple
  mismatch exclusion; conflicted archived positions excluded and later
  conflicts dropping a branch on re-verification; backfilled records
  becoming evidence; multiple matching records per hop with
  deterministic choice and alternatives; two-path cap and truncation;
  null path overlap when hop windows are pairwise disjoint; commit-seq
  progression and snapshot consistency under a concurrent submission
  thread; session/domain isolation; DAG cycle/self-loop/duplicate/
  unknown-node rejection; reversed time windows and bad tuples → 422.
- Unit tests over window arithmetic including wrap at `2**32`, round-trip
  `position <-> seq`, boundary exclusion, and the wrap-aware end.
- Engine tests for: direct primary archive; backup held then backfilled;
  backfill skipping primary-present positions; backfill retry
  non-increment; duplicate primary submission idempotence; late primary
  conflict after archive; backup conflict preventing backfill; wrap-around
  dedup across the 32-bit boundary; packet partially outside window
  rejection; window mismatch rejection; gap interval partitioning (incl.
  gap spanning the wrap); domain/session isolation; canonical key-order
  equality; conflicts in both source directions.
- HTTP tests through `TestClient` for every endpoint, `409`/`422`/`404`
  paths, wrap-around query, re-delivery dedup, and per-domain isolation.
- Both demo scripts run against a live `uvicorn` process with exit 0:
  `examples/demo.py` (wrap-around, backup→backfill, idempotent retry,
  late conflict) and `examples/path_demo.py` (single→multiple candidates
  via supplementary submission, per-hop alternatives, backup
  re-delivery/backfill, conflict removing one branch).
- Persistence check: verification result and `commit_seq` survive a full
  `Reconciler` close/reopen against the same SQLite file; the `meta`
  table is created idempotently on existing databases.
- OpenAPI schema, `/docs`, bodyless backfill POST, and healthcheck all
  respond `200`; `POST /path-verifications` appears in the schema.
- Pinned `requirements.txt` resolves from PyPI (no new dependencies
  added; the feature uses stdlib only); `python:3.11-slim` base tag
  exists; compose YAML parses.
- `compileall` clean.

## Not done / limitations

- **Not built with Docker here**: this environment has no Docker binary.
  The image build and `docker compose up` were therefore not executed; the
  Dockerfile, compose file and pinned requirements were validated only
  statically (base tag lookup, wheel resolution, YAML parse). The service
  and both demos were instead verified against a local `uvicorn`.
- **No authentication / authorization** and no TLS termination; the API
  assumes it runs behind the NMS's trusted boundary.
- **Backfill scans all stored backup packets** for the domain (or one
  window). There is no pagination or incremental cursor for very large
  domains; observations and archive rows are individual records.
- **No record retention/compaction**: stored backup packets are kept
  indefinitely; there is no TTL or purge endpoint.
- **Canonical equality is exact JSON equality** of the decoded record; it
  does not normalise semantically equal but structurally different encodings
  (e.g. `1` vs `1.0`, or timestamp formatting differences).
- **Single-process SQLite**: correctness relies on the in-process lock and
  SQLite serialisation; it is not designed for multiple API replicas
  sharing one database over a network filesystem.
- **Error granularity**: a submission with any out-of-window record is
  rejected atomically with `422`; partially valid packets are not split.
- **Path verification conventions**: flow records must carry the
  five-tuple fields (`src_ip`, `dst_ip`, `src_port`, `dst_port`,
  `protocol`) and `window_start_ms`/`window_end_ms` inline; records
  without them are silently skipped as non-evidence. Tuple equality is
  exact (e.g. `"6"` and `6` differ). There is no query pagination for
  topologies with huge evidence sets, and DAG enumeration is hard-capped
  at 10 000 sequences. `verification_id` identifies one response for
  logging; re-verification is stateless (no stored job to resume).
- **Snapshot granularity**: the read snapshot is per HTTP request; there
  is no long-lived pinned historical version, so a re-check always reads
  the latest committed state rather than an earlier `commit_seq`.
