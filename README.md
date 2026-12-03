# XFileManager

Google Drive, Shared Drive, and `rclone` file management and batch migration toolkit.

## Structure
- `xfilemanager.ipynb` — Standalone Google Colab notebook (zero external `.py` dependencies). Supports optional upload of `migration_state.json` in Cell 0 (`Setups and Drive`) and Drive/Shared Drive/`rclone` migration, resume deduplication, and deferred verification in Cell 1 (`Drive & Shared Drive Migration`).
- `migration/` — Python CLI and modular migration engine backed by SQLite (`migration_state.db`):
  - `migrate.py` — CLI (`plan`, `run`, `resume`, `audit`, `status`, `export-json`, `import-json`)
  - `state_db.py` — WAL-enabled SQLite persistence + SQLite ↔ JSON export/import
  - `verifier.py` — `checksum` / `size` / `none` verification, crash-recovery deduplication, and deferred audit
  - `drive_engine.py` — Native Google Drive API v3 engine
  - `rclone_engine.py` — Hybrid `rclone` engine
- `tests/` — Unit tests (`python -m unittest discover -s tests -v`).

## Quick CLI Examples
```bash
# Plan and run a Drive-to-Shared-Drive migration (defaults to checksum)
python migration/migrate.py run --source <SRC_FOLDER_ID> --dest <DST_FOLDER_ID> --verify-mode checksum

# Export SQLite state to JSON for Colab upload
python migration/migrate.py export-json --db migration_state.db --out migration_state.json

# Deferred audit of COPIED_UNVERIFIED batches
python migration/migrate.py audit --batch-id 4 --verify-mode checksum

# Re-import updated JSON state from Colab back into SQLite
python migration/migrate.py import-json --db migration_state.db --in migration_state.json --replace
```
