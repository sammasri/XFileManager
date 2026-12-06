# XFileManager

Google Drive, Shared Drive, and `rclone` file management and batch migration toolkit.

## Structure
- `xfilemanager.ipynb` — Standalone Google Colab notebook (zero external `.py` dependencies):
  - **Cell 0 (`Setups and Drive`)**: Mounts Drive, optionally uploads `migration_state.json` to resume a job, and defines shared migration helpers (`JsonMigrationState`, `split_items_into_batches`, `apply_job_options_policy`, `build_consistency_report`, verification helpers, and JSON download).
  - **Cell 1 (`Drive & Shared Drive Migration`)**: Pure Google Drive / Shared Drive (Drive API v3 + local-to-Drive) migration with `Auto_Split`, `Batch_Size_Limit`, `Verify_Mode`, `Job_Source` / `Config_Source` (see below), job state kept in the destination, and a transfer report.
  - **Cell 8 (`Rcl0ne Batch Migration`)**: Dedicated `rclone` batch migration cell separated from Drive API management, sharing the same `Auto_Split`, `Verify_Mode`, JSON checkpoint download, and resume/override controls.
- `migration/` — Python CLI and modular migration engine backed by SQLite (`migration_state.db`):
  - `migrate.py` — CLI (`plan`, `run`, `resume`, `audit`, `status`, `export-json`, `import-json`)
  - `state_db.py` — WAL-enabled SQLite persistence, auto-split batching, and SQLite ↔ JSON export/import (exports the notebook's compact schema 3)
  - `verifier.py` — `checksum` / `size` / `none` verification, crash-recovery deduplication, and deferred audit
  - `drive_engine.py` — Native Google Drive API v3 engine
  - `rclone_engine.py` — Hybrid `rclone` engine
- `tests/` — Unit tests (`python -m unittest discover -s tests -v`).

## Cell 1 operations
| Operation | What it does |
| --- | --- |
| `Plan` | Crawls the source, splits it into batches and saves the job (locally and in the destination). |
| `Plan and Start` | Plans (or continues the loaded job), then runs every batch in turn until the job is done or a batch halts. |
| `Resume Job` | Continues an existing job from its next batch through all remaining batches. `Run Next Batch`, `Run All Batches` and `Resume Next Batch` from older forms map here. Set the code-only `Max_Batches` (0 = all) to stop after a number of batches. |
| `Sync Docs & Sharing`, `Audit`, `Consistency Report`, `Status`, `Show Unverified`, `Download State JSON` | As before; `Status`, `Audit` and `Consistency Report` load the job from the destination when the runtime has no local state. |

## Cell 1 form
| Row | Fields | On a loaded job |
| --- | --- | --- |
| Operation | `Operation` | |
| Job | `Job_Source` (`Loaded job` default, `New job`), `Source`, `Destination`, `Transfer_Method`, `State_JSON` | Source, Destination and Transfer_Method define the job and are never changed; a differing `Transfer_Method` is reported as `[Job] Job N keeps Transfer_Method ...`. Destination (or `State_JSON`) is used to find the saved job. |
| Settings source | `Config_Source` (`Job file` default, `Settings below`) | `Job file` runs with the job's saved settings and lists the form values it did not apply. `Settings below` applies the settings row, saves it to the job, lists each change (`old -> new`) and re-splits pending batches. |
| Settings | `Copy_Method`, `Verify_Mode`, `Auto_Split`, `Batch_Size`, `Batch_Size_Limit`, `Copy_Workers`, `Preserve_Sharing`, `Notify_Shared_Users`, `Strict_Post_Batch` | Used only with `Settings below`. A new job always uses them. `Verify_Mode = auto` keeps the job's mode. |
| Run options | `Use_Folder_List_Audit`, `Dry_Run`, `Credentials_File` | Apply to the current run. |

With `Loaded job`, `Plan` and `Plan and Start` continue the job saved for the Destination and plan one only when none exists (`Plan` then just reports the existing job); `Resume Job` never plans. With `New job`, those three operations always plan a new job from the form first. The other operations always work on the loaded job.

## Job state in the destination
Colab runtimes lose local files, so Cell 1 also keeps the job state inside the destination folder:

```
<Destination>/.xfilemanager/
  job_state_<job uid>.json.gz      compact state (schema 3), gzip
  transfer_report_<job uid>.json   latest transfer / consistency report
```

- Saved after planning, after every batch (automatically spaced out when a save would cost more than ~10% of the run time on very large jobs), every 10 minutes inside long batches, when a batch halts, when the cell is interrupted, and at the end of the run.
- `Resume Job` and `Plan and Start` always check the hidden state in the destination; `Status`, `Audit`, `Consistency Report` and `Sync Docs & Sharing` load it when the runtime has no local job. If both a local and a destination copy exist, the one with more completed items (then more done batches, then the later save) wins; a full tie keeps the local copy.
- To resume in a fresh runtime, run Cell 0, then Cell 1 with `Resume Job` and the same `Destination` (Source is optional).
- The folder name starts with a dot, so it is hidden from mounted-drive listings (`/content/drive/...`) and Drive for desktop; the Drive web UI still lists it. Crawls skip any `.xfilemanager` folder, so a destination can later be used as a source.

## Copy and verification pipeline
- Destination folders are created in parallel, one depth level at a time, with one child listing per parent folder; folder IDs already known from earlier batches are reused.
- Destination folders created during the run are not listed again for duplicate detection; existing folders are listed in parallel and matched by name, size and MD5, so re-runs never copy a file twice.
- Files are copied largest first by a worker pool whose concurrency adapts to Drive throttling (halves on `rateLimitExceeded` / 429, grows back after successful copies, ceiling `Copy_Workers`).
- Verification uses the metadata returned by the copy call (size, MD5, name, MIME type, parent), so there is no extra request per file. `Strict_Post_Batch` re-reads the destination listing instead.
- Quota errors (`storageQuotaExceeded`, `teamDriveFileLimitExceeded`, repeated `userRateLimitExceeded` such as the ~750 GB daily copy limit) stop the batch early; affected files stay `PENDING` and are retried on the next run.
- Transient network errors and 5xx responses are retried with exponential backoff.
- Drive services use an explicit 600 s socket timeout and refresh tokens over the `requests` transport. Rate-limit warnings that the pipeline already handles (and counts as throttled requests in the report) and the httplib2 per-request timeout notice are filtered from the log; quota and other errors still show.

## Progress card
- Blue with ⏳ while a batch runs, refreshed at least every 15 s; ✅ when the batch completes.
- Orange with ⚠️ when the run stops before the job is done (halted batch, quota, `Max_Batches`, Stop button), red with ❌ on an error; the last line gives the reason.
- A running card that receives no update for 90 s turns grey with ⏸ and `Not updating`. Colab can lose a card's display link (for example after the browser reconnects); the next update then appears as a new card below it.
- Stopping the cell saves the job (locally and in the destination) and still shows the transfer report.

## Transfer report
Shown after every run (`Final Transfer Report` once the job is complete), written next to the local state as `migration_report.json`, and saved in the destination. It contains:
- Transferred size and items against the planned baseline, remaining size, batch progress.
- Run ended: why the run stopped (all batches done, halted at a batch with its reason and the items not done, stopped by the user, `Max_Batches` reached, nothing left to run).
- This run: bytes and files copied, elapsed time, MB/s, files/s, throttled requests.
- Job throughput across all runs (`throughput`) and a per-batch `run_log` stored in the job.
- Origin of completed files: copied by the job, already at the destination, or not recorded (completed under schema 2).
- Checks passed by method (MD5, size, metadata for native Google files, not verified) with sizes; failed checks grouped by reason (MD5 mismatch, size mismatch, metadata mismatch, missing at destination, rate limit / quota, not found, permission denied, copy error); items queued for retry; baseline size and item match.
- Sharing results and the first errors with their reason.

## State file versions
- Schema 3 (current): schema 2 plus a per-item transfer origin column, job `uid`, `run_log`, `totals` and `saved_at`.
- Schema 2 (previous release) is read and upgraded on the next save. Schema 1 files are no longer read; export them again with the CLI (`export-json` writes schema 3).

## Quick CLI Examples
```bash
# Plan and run batch 1 with auto-split (50 GB limit) and export checkpoint JSON
python migration/migrate.py run --source <SRC_FOLDER_ID> --dest <DST_FOLDER_ID> --verify-mode checksum --batch-size-limit "50 GB" --single-batch --export-json migration_state.json

# Resume next batch from JSON or SQLite with permanent settings update
python migration/migrate.py resume --verify-mode size --override-job-settings --update-job-settings --single-batch --export-json migration_state.json

# Deferred audit of COPIED_UNVERIFIED batches
python migration/migrate.py audit --batch-id 4 --verify-mode checksum
```
