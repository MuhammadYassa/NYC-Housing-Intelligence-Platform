# HPD violations ingestion

Implemented: initialization from local/downloaded CSV and incremental Socrata API
ingestion for Housing Maintenance Code Violations (`wvxf-dwi5`). Both use the
existing HPD staging and silver tables. Complaints, scheduling, deletion
reconciliation, and status-transition history are not implemented.

## Run commands

Use an already migrated PostgreSQL 17 database. These commands do not run
migrations.

From the repository root in PowerShell:

```powershell
# The initial multi-million-row COPY/merge may exceed the default 30-minute
# database statement timeout. Adjust for the machine and available resources.
$env:DATABASE_STATEMENT_TIMEOUT_SECONDS = '21600'

# Replace this timestamp with a conservative UTC instant BEFORE the original
# download began. Do not use the CSV modification time or ingestion finish time.
.venv\Scripts\python.exe -m housing_intelligence.pipeline.hpd_violations.job bulk --csv 'C:\data\Housing_Maintenance_Code_Violations.csv' --watermark '2026-12-01T12:00:00Z'

# Subsequent updates, with an automatically chosen fixed upper boundary:
.venv\Scripts\python.exe -m housing_intelligence.pipeline.hpd_violations.job incremental

# Alternative initialization: capture a boundary, then download the official CSV.
.venv\Scripts\python.exe -m housing_intelligence.pipeline.hpd_violations.job download --work-root data/working/hpd_violations
```

After installing the updated package, the equivalent console commands are
`hpd-violations bulk --csv PATH --watermark UTC_TIMESTAMP`,
`hpd-violations incremental`, and `hpd-violations download`.
CLI success prints JSON with run ID, inserted/updated/unchanged counts, and
watermark. Failure returns exit code 1; invalid CLI arguments return 2.
Bulk commands refuse an already initialized dataset or existing HPD silver rows.
There is no force/rebuild switch.

## Execution and guarantees

1. One session owns advisory lock `(741203, 2)` for the entire invocation. A
   competing HPD job fails immediately. The next owner marks abandoned
   nonterminal HPD runs FAILED. MapPLUTO uses its separate existing key.
2. A STARTED run is durable before acquisition/extraction. CSV initialization
   records checksum, path, byte size, URL, and conservative boundary. API runs
   record the fixed extraction boundaries and overlap in `source_metadata`.
3. A transaction truncates staging and continuously COPYs the extractor's
   records. Extraction or COPY failure rolls that transaction back. Successful
   extraction and staging counts/statuses are then recorded durably.
4. The final transaction takes a SHARE lock on staging, analyzes it, validates
   the batch, locks silver against writers, and MERGEs. Validation, silver
   changes, row accounting, watermark, and COMPLETED commit together. Readers
   see the previous committed state until this commit.
5. Staging cleanup runs independently with short timeouts. Only after an
   acknowledged successful commit is the current job's downloaded CSV removed.
   Cleanup warnings do not change COMPLETED or turn CLI success into failure.

On extraction, validation, or merge failure, silver and the last successful
watermark remain unchanged. Failure diagnostics are recorded after rollback when
the connection remains usable. Completed downloaded CSVs are preserved on
failure. Manually supplied CSVs are never removed. Retry a failed incremental
command normally; it starts from the last successful boundary with overlap.
To retry a preserved downloaded CSV before initialization succeeds, use `bulk`
with its recorded path and `source_metadata.window_end` as the conservative
watermark. That invocation treats it as a manually supplied file and retains it.

After process/connection loss, the lock is released when PostgreSQL ends that
session. The next owner safely marks an abandoned run failed and replaces
staging; no staging contents need to survive a crash. If commit acknowledgement
was lost, inspect `etl.import_runs`: completion and silver changes are atomic,
and failure helpers cannot overwrite COMPLETED. A retry after a committed bulk
load is rejected as already initialized. The next successful incremental run
continues from the committed watermark.

## Incremental extraction

The extractor accepts explicit UTC start/end timestamps and never accesses the
database. The job chooses `[last_successful_watermark - 24 hours, now)` once.
Only selected fields, including `:updated_at`, are requested. Pages default to
10,000 rows, ordered by numeric violation ID; each next request uses
`violationid > last_returned_id`. Pagination continues until `[]`, including
after short pages. Optional absent properties become NULL; malformed responses
and invalid/non-increasing IDs fail instead of skipping records.

Each page request has three attempts total, 10-second connect and 120-second
read timeouts, and 1/2-second backoff. Transient connection/body-read errors,
timeouts, 429, and 500/502/503/504 are retried. Valid Retry-After values are used
with a 60-second cap. Invalid JSON, malformed records, and permanent HTTP errors
are not retried. There are no persistent pagination checkpoints.

Successful empty incremental windows advance the watermark. Failed attempts do
not. The completion helper prevents backward movement; the job also rejects
an incremental upper boundary that is not later than the last successful one.

## Normalization and validation

Raw staging values remain text. Shared inline SQL is used for validation and
MERGE, so CSV/API fields follow the same rules. Blank optional text becomes
NULL and surrounding spaces are removed. ZIP and order numbers remain text;
leading zeros are preserved.

Fatal conditions reject the entire batch: invalid/non-positive/out-of-bigint
violation IDs, duplicate normalized IDs (even identical duplicates), extraction
or row-shape errors, extraction/staging count mismatch, and invalid/missing or
out-of-window incremental source timestamps. Empty bulk initialization also
fails. Incremental timestamps must be timezone-bearing ISO timestamps.

Optional numeric IDs must be positive and fit their migration types; borough
is 1–5, block 1–99999, and lot 1–9999. BIN follows `[1-5][0-9]{6}`. Malformed
optional typed values become NULL. Rent-impairing Y/N, case-insensitively, maps
to true/false; missing or unrecognized values become NULL.

Dates accept exact `MM/DD/YYYY`, ISO `YYYY-MM-DD`, or ISO timestamps. CSV dates
are rearranged into ISO before safe calendar validation and casting. ISO
timestamps are checked before taking their date component. Date interpretation
does not depend on DateStyle. Invalid dates and dates outside **1800–2199**
become NULL with warnings. This broad sanity range intentionally removes known
bad years such as 0217/9999 while allowing historical dates and future deadlines.

BBL policy:

- Supplied BBLs must match `[1-5][0-9]{9}`. A supplied valid BBL is retained
  unless an individually valid borough, block, or lot component conflicts.
- A conflict leaves BBL NULL; it never substitutes a different derived BBL.
- Missing/malformed supplied BBLs are constructed from all three valid components.
- Unresolved linkage retains the violation with NULL BBL. There is no MapPLUTO
  membership requirement or deletion based on missing property linkage.

`validation_summary` separates `fatal` and `warnings`. Missing optional values,
invalid optional typed values, malformed/conflicting/unresolved BBLs, and
unexpected classification/status strings have named counts. Warning categories
can overlap and never imply rejection. Rejected-row accounting counts each
fatal row once. Batch-only failures such as count mismatch can have zero
individually rejected rows.

Unexpected class/status text is preserved, never replaced with invented labels.
The warning vocabulary is the source's inspected A/B/C/I classes, Open/Close
violation statuses, and 22 current-status labels listed in `validate.sql`.
That vocabulary is diagnostic only and may need refreshing if HPD adds labels.

## Merge accounting and lineage

PostgreSQL 17 MERGE matches `violation_id`, inserts new records, and updates
null-safely changed normalized fields or source timestamps. An incoming older
timestamp cannot replace a newer accepted record. Equal timestamps may carry
changed attributes; API records can update bulk records with NULL timestamps.

Inserts assign `ingested_at` and `updated_at`; updates retain `ingested_at` and
replace `updated_at` and `source_import_run_id`. Identical and stale matches
change nothing. Bulk records have NULL `source_updated_at`; API records retain
the validated source timestamp. Absent records are never deleted.

MERGE actions are aggregated inside PostgreSQL; Python receives only two
counts. `unchanged = valid - inserted - updated`, including stale matches.
Successful runs have no rejected rows and all counts reconcile.

## Resources and limitations

Python holds one CSV record or one API page, not the dataset. COPY is continuous
and does not create another CSV or use individual INSERTs. Checksum calculation
does make a separate streaming read of the input CSV.

SQL validation performs aggregate checks and a key-only duplicate grouping;
MERGE repeats normalization. Explicit NOT MATERIALIZED CTEs avoid a full typed
copy or a wide-row duplicate sort. PostgreSQL may spill grouping and aggregate
MERGE action results to temporary disk. Its existing memory settings are not
raised automatically.

Plan disk capacity for the approximately 6 GB source, raw staging, silver and
indexes, WAL, and temporary database files. A machine with 1 GiB RAM can stream
input but still requires adequate database memory/disk; the full historical
load's runtime and peak storage have not been measured. Adjust the existing
statement-timeout setting for the initial load. No automatic free-space
prediction, checkpoint/resume, or elaborate recovery is implemented.

Socrata is a changing dataset, not a transactional snapshot. A fixed window and
24-hour overlap reduce synchronization risks but cannot guarantee recovery of
all concurrent changes or publication delayed beyond the overlap. HTTP timeouts
bound socket waits rather than total invocation duration.

## Verification

```powershell
.venv\Scripts\python.exe -m pytest -q
.venv\Scripts\python.exe -m pytest -q --integration
.venv\Scripts\python.exe -m ruff check src tests alembic
.venv\Scripts\python.exe -m mypy src
```

Integration tests create/migrate/populate/drop only their randomly named
disposable databases. HPD tests use small fixtures and mocked external inputs;
they never download the full source or ingest production/development data.
