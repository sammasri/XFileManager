# XFileManager

Google Drive, Shared Drive, and `rclone` file management and batch migration toolkit.

## Structure
- `xfilemanager.ipynb` — Standalone Google Colab notebook (zero external `.py` dependencies):
  - **Cell 0 (`Setups and Drive`)**: Mounts Drive, optionally uploads `migration_state.json` to resume a job, and defines shared migration helpers (`JsonMigrationState`, `split_items_into_batches`, `apply_job_options_policy`, verification helpers, and JSON download).
  - **Cell 1 (`Drive & Shared Drive Migration`)**: Pure Google Drive / Shared Drive (Drive API v3 + local-to-Drive) migration with `Auto_Split`, `Batch_Size_Limit`, `Verify_Mode`, batch-by-batch JSON checkpoint download (`Download_After_Batch`), and `Override_Job_Settings` / `Update_Job_Settings`.
  - **Cell 8 (`Rcl0ne Batch Migration`)**: Dedicated `rclone` batch migration cell separated from Drive API management, sharing the same `Auto_Split`, `Verify_Mode`, JSON checkpoint download, and resume/override controls.
- `migration/` — Python CLI and modular migration engine backed by SQLite (`migration_state.db`):
  - `migrate.py` — CLI (`plan`, `run`, `resume`, `audit`, `status`, `export-json`, `import-json`)
  - `state_db.py` — WAL-enabled SQLite persistence, auto-split batching, and SQLite ↔ JSON export/import
  - `verifier.py` — `checksum` / `size` / `none` verification, crash-recovery deduplication, and deferred audit
  - `drive_engine.py` — Native Google Drive API v3 engine
  - `rclone_engine.py` — Hybrid `rclone` engine
- `tests/` — Unit tests (`python -m unittest discover -s tests -v`).

## Quick CLI Examples
```bash
# Plan and run batch 1 with auto-split (50 GB limit) and export checkpoint JSON
python migration/migrate.py run --source <SRC_FOLDER_ID> --dest <DST_FOLDER_ID> --verify-mode checksum --batch-size-limit "50 GB" --single-batch --export-json migration_state.json

# Resume next batch from JSON or SQLite with permanent settings update
python migration/migrate.py resume --verify-mode size --override-job-settings --update-job-settings --single-batch --export-json migration_state.json

# Deferred audit of COPIED_UNVERIFIED batches
python migration/migrate.py audit --batch-id 4 --verify-mode checksum
```
