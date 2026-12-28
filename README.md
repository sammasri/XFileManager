# XFileManager

Google Drive, Shared Drive, and `rclone` file management and batch migration toolkit.

## Structure
- `xfilemanager.ipynb` — Standalone Google Colab notebook (zero external `.py` dependencies):
  - **Cell 0 (`Setups and Drive`)**: Mounts Drive, optionally uploads `migration_state.json` to resume a job, and defines shared migration helpers (`JsonMigrationState`, `split_items_into_batches`, `apply_job_options_policy`, `build_consistency_report`, verification helpers, and JSON download).
  - **Cell 1 (`Drive & Shared Drive Migration`)**: Pure Google Drive / Shared Drive (Drive API v3 + local-to-Drive) migration with `Auto_Split`, `Batch_Size_Limit`, `Verify_Mode`, `Job_Source` / `Config_Source` (see below), job state kept in the destination, and a transfer report.
  - **Cell 2 (`Transfer Report PDF`)**: Turns a transfer report into a PDF in English or Arabic (see below).
  - **Cell 9 (`Rcl0ne Batch Migration`)**: Dedicated `rclone` batch migration cell separated from Drive API management, sharing the same `Auto_Split`, `Verify_Mode`, JSON checkpoint download, and resume/override controls.
- `migration/` — Python CLI and modular migration engine backed by SQLite (`migration_state.db`):
  - `migrate.py` — CLI (`plan`, `run`, `resume`, `audit`, `status`, `export-json`, `import-json`)
  - `state_db.py` — WAL-enabled SQLite persistence, auto-split batching, and SQLite ↔ JSON export/import (exports the notebook's compact schema 3)
  - `verifier.py` — `checksum` / `size` / `none` verification, crash-recovery deduplication, and deferred audit
  - `drive_engine.py` — Native Google Drive API v3 engine
  - `rclone_engine.py` — Hybrid `rclone` engine
- `tests/` — Unit tests (`python -m unittest discover -s tests -v`). The PDF rendering tests run only when `reportlab`, `arabic-reshaper` and `python-bidi` are installed.

## Cell 1 operations
| Operation | What it does |
| --- | --- |
| `Plan` | Crawls the source, splits it into batches and saves the job (locally and in the destination). |
| `Plan and Start` | Plans (or continues the loaded job), then runs every batch in turn until the job is done or a batch halts. |
| `Resume Job` | Continues an existing job from its next batch through all remaining batches. `Run All Batches` from older forms maps here. Set the code-only `Max_Batches` (0 = all) to stop after a number of batches. |
| `Run Next Batch` | Runs only the next pending batch of the loaded job, then stops (`Run ended: Stopped after 1 batch (Run Next Batch)`). Never plans a job. `Resume Next Batch` from older forms maps here. |
| `Sync Docs & Sharing`, `Audit`, `Consistency Report`, `Status`, `Show Unverified`, `Download State JSON` | As before; `Status`, `Audit` and `Consistency Report` load the job from the destination when the runtime has no local state. |

## Cell 1 form
| Row | Fields | On a loaded job |
| --- | --- | --- |
| Operation | `Operation` | |
| Job | `Job_Source`, `Transfer_Method` (`SourceDir -> Dest/` default), `State_JSON` (row 1); `Source` (row 2); `Destination` (row 3) | `Source` accepts paths/URLs/IDs, `SWM` expressions, and inline include/exclude filters (`-` prefix). Later inline filter overrides earlier on the same field; form params override inline filters. |
| Shared with me (top-level only) | `SWM_Owned_By`, `SWM_Shared_By`, `SWM_Shared_To`, `SWM_Type` (multi-choice textbox, `-` to exclude) | Filters only items listed directly in *Shared with me* (never files inside shared folders). Overrides inline `swm:` filters on the same field. |
| Filters (all crawled levels) | `Owned_By`, `Shared_By`, `Shared_To`, `File_Type` (multi-choice textbox, `-` to exclude) | Comma-separated values (spaces/empty entries ignored; blank = all; `me` = account email / `ownedByMe`; `-` prefix excludes). Shared Drive items have no owner so `Owned_By` keeps them and `Shared_By` won't match them. Folders are always walked. |
| Shortcuts | `Others_Files_Shortcuts_Handling` (default `Recreate shortcut (original)`), `MyDrive_Shortcut_Handling` (default `Recreate shortcut (in-plan -> new, else original)`), `Point_In_Plan_To_New_Copy` (`True` default) | `Others_Files_Shortcuts_Handling` handles shortcuts whose targets are **not** owned by you in My Drive (others' files, Shared Drives, or your files outside My Drive); `MyDrive_Shortcut_Handling` handles targets owned by you inside My Drive. Shortcuts are recreated by default (never copied as content unless opted in). |
| Settings source | `Config_Source` (`Job file` default, `Settings below`) | `Job file` runs with the job's saved settings and lists the form values it did not apply. `Settings below` applies the settings row, saves it to the job, lists each change (`old -> new`) and re-splits pending batches. |
| Settings | `Copy_Method`, `Verify_Mode`, `Auto_Split`, `Batch_Size`, `Batch_Size_Limit`, `Copy_Workers`, `Preserve_Sharing`, `Notify_Shared_Users`, `Strict_Post_Batch` | Used only with `Settings below`. A new job always uses them. `Verify_Mode = auto` keeps the job's mode. |
| Run options | `Use_Folder_List_Audit`, `Dry_Run`, `Credentials_File` | Apply to the current run. |

With `Loaded job`, `Plan` and `Plan and Start` continue the job saved for the Destination and plan one only when none exists (`Plan` then just reports the existing job); `Resume Job` never plans. With `New job`, those three operations always plan a new job from the form first. The other operations always work on the loaded job.

## Shared with me source
`Source` is a textbox accepting a **comma-separated list** (quote paths or names containing commas with `"..."` or `'...'`) combining Drive paths/URLs/IDs, local paths, and `SWM` expressions (case-insensitive; **top-level item names only, never paths** inside `<...>`):

- `swm` — all Shared with me items (folders and files)
- `swm:d` / `SWM:d<item1, item2>` — all Shared with me folders, or only those named top-level folders
- `swm:f` / `swm:f<file1, file2>` — all Shared with me files, or only those named top-level files
- `swm<item1, item2>` — only those named top-level items (folders or files)
- **Exclude items:** `swm-<item1, item2>` or `swm:d:-<item1>` (exclusions matching the wrong kind for the active scope, e.g. excluding a file under `swm:d`, are disregarded with a `SWM note`).
- **Inline filters (prefix `-` to exclude):**
  - General: `types<video, mp4, photos, pdf, gdoc, gsheet, gslides, folder, -mov>`, `owner<...>`/`ownedby<...>`, `sharedby<...>`, `to<...>`/`sharedto<...>`
  - SWM (standalone or chained): `swm:d:sharedby<a@x.com, b@x.com>:-to<c@x.com><Dir1, Dir2>`, `swm:types<folder, pdf>`, `swm:-sharedby<bob@x.com>`
- **Precedence:** later inline filter overrides earlier inline filter on the same field; form params override inline filters on the same field.
- Legacy labels (`Shared with me: folders` / `files` / `folders and files`) and the `drive.google.com/drive/shared-with-me` URL still work.

Items are copied straight from Shared with me; no shortcut in My Drive is needed.

- Each top-level shared folder becomes a folder in the destination (under `Shared with me/` with `SourceDir -> Dest/`); shared files go next to them.
- A shared folder or file that is already inside another shared folder (at any depth) is reached through that folder only, so nothing is copied twice. Items are also never listed twice within one job.
- Top-level items with the same name get ` (2)`, ` (3)`… in the order name, then Drive ID.
- `Shared with me: files` copies only files shared with you directly, all at the destination root.
- The Destination folder is never crawled, even when it sits inside a shared folder.
- Needs `Copy_Method = Drive API (Default)`; the mounted drive used by rsync does not show Shared with me.
- The job details show a `Shared with me` row: folders and files copied as top-level items, items left out because they sit inside another shared folder, and renamed items.
- Combine with `Owned_By = me` to copy only your own files out of folders others shared with you.

## Transfer report PDF (Cell 2)
| Field | Values |
| --- | --- |
| `Report_From` | `Loaded job` (the job in this runtime, or the local state file), `Destination folder` (the latest `transfer_report_<uid>.json` in the destination's `.xfilemanager`), `Report file` (a report JSON or a job state file; blank = the report next to the local state, `migration_report.json`) |
| `Destination_Folder` | For `Destination folder`: a mounted path (`/content/drive/...`), or a folder URL or ID once Cell 1 has run in the runtime |
| `Report_JSON` | For `Report file` |
| `Language` | `Arabic` (default, right to left, Modern Standard Arabic) or `English` (left to right) |
| `Save_To_Destination` | `True` (default): also saves a copy of the PDF inside `<Destination>/.xfilemanager/` (mounted path or Drive folder via Cell 1) |

- The PDF is saved next to the local state as `transfer_report_<job uid>_<job start, YYYY-MM-DD_HHMM UTC>_<ar/en>.pdf`, the name of the job's JSON report plus the job's start and the language. Reports saved before this change get the start from the job state saved next to them; without it the date is left out.

- Works for unfinished jobs too: the report shows the state saved in the JSON (`Progress report`) or `Final report` once the job is complete.
- Contents: summary card with the data consistency score and status, job figures (with the exact bytes transferred and planned), how the score is calculated with its breakdown (MD5 / size / metadata checks, copied without a check, not copied yet, failed), checks and failures by reason, files by type and by format (files, planned files, size and exact bytes; past 25 rows the rest are folded into `Other formats`), runs and speed, and the list of files with issues (failed, manual review, sharing failed) with size, status, reason, error and batch.
- Data consistency score = files copied and checked ÷ planned files × 100. Files needing manual review are not planned files and are listed separately.
- More than 100 files with issues: the cell shows a warning with `List all`, `List first 100` and `Cancel` before creating the PDF.
- Installs `reportlab`, `arabic-reshaper` and `python-bidi` on first use. Arabic uses Noto Sans Arabic (installs `fonts-noto-core` in Colab when missing) and falls back to DejaVu Sans.

## Filters and shortcuts
- **`Owned_By` (replaces `Owner_Filter`)**: comma-separated emails (`me` matches your signed-in account / `ownedByMe`; blank = everyone). Extra spaces and empty items are ignored. Setting `Owned_By = me` (with no other filters) plans only files you own; skipped count and size show as `Not owned by me` in the job details.
- **`Shared_By` / `Shared_To`**: comma-separated emails (`Shared_By` checks Drive's `sharingUser`, typically empty on My Drive items; `Shared_To` checks direct user/group/domain/`anyone` permissions without expanding groups).
- **`File_Type`**: filters non-folder items (`Video`, `Images`, `Audio`, `Documents`, `Spreadsheets`, `Presentations`, `Archives`, `Google files`, `Other`).
- **Shared Drives & folders**: folders are always walked so matching files inside non-matching folders are still found; destination folders are created only where a kept file or recreated shortcut needs them. Shared Drive items have no owner and are always kept by `Owned_By`; local sources ignore ownership/sharing filters (`File_Type` still applies).
- **Top-level `Shared with me` filters (`SWM_*`)**: filter only items listed directly in *Shared with me* before nesting/deduplication; they never filter deeper levels inside shared folders.
- **Shortcuts**: by default, shortcuts are **recreated as Drive shortcuts** pointing to the original target (or to the newly copied target when it is inside the transfer plan and `Point_In_Plan_To_New_Copy = True`). Copying target content is strictly opt-in via `Others_Files_Shortcuts_Handling` / `MyDrive_Shortcut_Handling`. Recreated in-plan shortcuts are created in the grouped post-copy pass (after cross-batch targets and empty target folders exist). Legacy `Manual review (skip & flag)` flags shortcuts as `MANUAL_REVIEW`. Broken or inaccessible targets always go to `MANUAL_REVIEW`.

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
- Exact bytes transferred and planned.
- Files by type and by format (`file_types`): files transferred, planned files and bytes for each. Types: video, images, audio, documents, spreadsheets, presentations, archives, Google files, other; the type comes from the file extension, then from the MIME type. Formats are the lower-case extension (`.mp4`), the Google file kind (Google Docs, Google Sheets, ...) or no extension; past 200 formats the rest are folded into one row. Files needing manual review are not counted.
- Run ended: why the run stopped (all batches done, halted at a batch with its reason and the items not done, stopped by the user, `Max_Batches` reached, nothing left to run).
- This run: bytes and files copied, elapsed time, MB/s, files/s, throttled requests.
- Job throughput across all runs (`throughput`) and a per-batch `run_log` stored in the job.
- Origin of completed files: copied by the job, already at the destination, or not recorded (completed under schema 2).
- Checks passed by method (MD5, size, metadata for native Google files, not verified) with sizes; failed checks grouped by reason (MD5 mismatch, size mismatch, metadata mismatch, missing at destination, rate limit / quota, not found, permission denied, copy error); items queued for retry; baseline size and item match.
- Sharing results and the first errors with their reason.

## State file versions
- Schema 4 (current): schema 3 plus optional per-item shortcut fields (`shortcut_target_id`, `shortcut_target_mime`, `shortcut_policy`) emitted only on shortcut rows.
- Schema 3 and 2 (previous releases) are read and upgraded on the next save. Schema 1 files are no longer read; export them again with the CLI (`export-json` writes schema 3).

## Quick CLI Examples
```bash
# Plan and run batch 1 with auto-split (50 GB limit) and export checkpoint JSON
python migration/migrate.py run --source <SRC_FOLDER_ID> --dest <DST_FOLDER_ID> --verify-mode checksum --batch-size-limit "50 GB" --single-batch --export-json migration_state.json

# Resume next batch from JSON or SQLite with permanent settings update
python migration/migrate.py resume --verify-mode size --override-job-settings --update-job-settings --single-batch --export-json migration_state.json

# Deferred audit of COPIED_UNVERIFIED batches
python migration/migrate.py audit --batch-id 4 --verify-mode checksum
```
