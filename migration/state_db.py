"""SQLite state persistence for Google Drive / Shared Drive migrations."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import sys
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Callable, Generator, Iterable, Optional

VERIFY_MODES = ("checksum", "size", "none")
BATCH_STATUSES = ("PLANNED", "RUNNING", "VERIFYING", "DONE", "FAILED")
ITEM_STATUSES = (
    "PENDING",
    "COPIED",
    "VERIFIED",
    "COPIED_UNVERIFIED",
    "FAILED",
    "MANUAL_REVIEW",
)
VERIFIED_METHODS = ("checksum", "size", "metadata_only", "skipped")

NATIVE_GOOGLE_MIME_PREFIX = "application/vnd.google-apps."
FOLDER_MIME_TYPE = "application/vnd.google-apps.folder"
SHORTCUT_MIME_TYPE = "application/vnd.google-apps.shortcut"
GOOGLE_WORKSPACE_DOC_MIMES = {
    "application/vnd.google-apps.document": "document",
    "application/vnd.google-apps.spreadsheet": "spreadsheet",
    "application/vnd.google-apps.presentation": "presentation",
}


def classify_google_doc(mime_type: Optional[str]) -> Optional[str]:
    """Return 'document', 'spreadsheet', 'presentation', 'other_native', or None."""
    if not is_native_google_doc(mime_type):
        return None
    return GOOGLE_WORKSPACE_DOC_MIMES.get(mime_type or "", "other_native")


def format_bytes(num_bytes: int) -> str:
    """Format byte count into human-readable string."""
    val = float(max(0, num_bytes or 0))
    for unit in ("B", "KB", "MB", "GB", "TB", "PB"):
        if val < 1024.0 or unit == "PB":
            return f"{val:.2f} {unit}"
        val /= 1024.0
    return f"{val:.2f} B"


class ThrottledProgress:
    """
    Low-overhead progress reporter throttled by `interval_sec` so large crawls/transfers
    show steady proof-of-life without output spam or API overhead.
    """

    def __init__(
        self,
        interval_sec: float = 2.0,
        stream: Any = None,
        callback: Optional[Callable[[dict[str, Any]], None]] = None,
        enabled: bool = True,
    ) -> None:
        self.interval_sec = max(0.0, float(interval_sec))
        self.stream = stream if stream is not None else sys.stderr
        self.callback = callback
        self.enabled = enabled
        self.started_at = time.monotonic()
        self._last_emit = 0.0
        self.emit_count = 0

    def update(
        self,
        phase: str,
        folders: int = 0,
        items: int = 0,
        total_bytes: int = 0,
        current: str = "",
        done: Optional[int] = None,
        total: Optional[int] = None,
        extra: str = "",
        force: bool = False,
    ) -> bool:
        if not self.enabled:
            return False
        now = time.monotonic()
        if not force and self.emit_count > 0 and (now - self._last_emit) < self.interval_sec:
            return False
        self._last_emit = now
        self.emit_count += 1
        elapsed = max(0.0, now - self.started_at)
        rate = items / elapsed if elapsed > 0.1 else 0.0
        payload = {
            "phase": phase,
            "elapsed_sec": round(elapsed, 2),
            "folders": folders,
            "items": items,
            "total_bytes": total_bytes,
            "total_size_human": format_bytes(total_bytes),
            "rate_per_sec": round(rate, 1),
            "current": current,
            "done": done,
            "total": total,
            "extra": extra,
        }
        if self.callback is not None:
            self.callback(payload)
        else:
            mins, secs = divmod(int(elapsed), 60)
            hrs, mins = divmod(mins, 60)
            t_str = f"{hrs:02d}:{mins:02d}:{secs:02d}"
            cur_short = (current[:42] + "...") if len(current) > 45 else current
            if done is not None and total is not None and total > 0:
                pct = round((done / total) * 100.0, 1)
                line = f"[{phase}] {t_str} | {done}/{total} ({pct}%) | {format_bytes(total_bytes)}"
            else:
                line = f"[{phase}] {t_str} | folders: {folders:,} | items: {items:,} | size: {format_bytes(total_bytes)} | {rate:.1f}/s"
            if extra:
                line += f" | {extra}"
            if cur_short:
                line += f" | {cur_short}"
            self.stream.write(line + "\n")
            self.stream.flush()
        return True

    def finish(self, summary: str = "") -> None:
        if self.enabled and self.callback is None and summary:
            elapsed = max(0.0, time.monotonic() - self.started_at)
            mins, secs = divmod(int(elapsed), 60)
            hrs, mins = divmod(mins, 60)
            self.stream.write(f"[Done {hrs:02d}:{mins:02d}:{secs:02d}] {summary}\n")
            self.stream.flush()


def compute_job_baseline(
    items: list[dict[str, Any]], total_batches: int = 0
) -> dict[str, Any]:
    """Compute initial source baseline (full byte size, item counts, native docs, shares) during Plan."""
    total_size = 0
    copyable = 0
    manual_review = 0
    shared = 0
    docs = sheets = slides = other_native = binary = 0
    for it in items:
        sz = int(it.get("size") or 0)
        if it.get("status") == "MANUAL_REVIEW":
            manual_review += 1
        else:
            copyable += 1
            total_size += sz
        if it.get("permissions"):
            shared += 1
        kind = classify_google_doc(it.get("mime_type"))
        if kind == "document":
            docs += 1
        elif kind == "spreadsheet":
            sheets += 1
        elif kind == "presentation":
            slides += 1
        elif kind == "other_native":
            other_native += 1
        else:
            binary += 1
    return {
        "total_items": len(items),
        "copyable_items": copyable,
        "manual_review_items": manual_review,
        "total_size_bytes": total_size,
        "total_size_human": format_bytes(total_size),
        "binary_files": binary,
        "native_docs": {
            "documents": docs,
            "spreadsheets": sheets,
            "presentations": slides,
            "other_native": other_native,
        },
        "shared_items": shared,
        "planned_batches": total_batches,
    }


def build_consistency_report(
    job: dict[str, Any],
    batches: list[dict[str, Any]],
    items: list[dict[str, Any]],
) -> dict[str, Any]:
    """
    Build live/final data consistency report comparing baseline source totals against
    transferred/verified items, plus full documentation of every file with copy or permission errors.
    """
    baseline = (job.get("options") or {}).get("baseline") or compute_job_baseline(
        items, total_batches=len(batches)
    )
    batch_num_by_id = {b["id"]: b.get("batch_number") for b in batches}

    verified_items = copied_unverified = pending_items = failed_items = manual_review = 0
    transferred_bytes = verified_bytes = 0
    share_total = share_applied = share_partial = share_failed = share_pending = 0
    error_files: list[dict[str, Any]] = []

    for it in items:
        st = it.get("status", "PENDING")
        sz = int(it.get("size") or 0)
        if st == "VERIFIED":
            verified_items += 1
            verified_bytes += sz
            transferred_bytes += sz
        elif st == "COPIED_UNVERIFIED":
            copied_unverified += 1
            transferred_bytes += sz
        elif st == "FAILED":
            failed_items += 1
        elif st == "MANUAL_REVIEW":
            manual_review += 1
        else:  # PENDING or COPIED
            pending_items += 1

        p_st = it.get("permissions_status") or "NONE"
        has_perms = bool(it.get("permissions")) or p_st != "NONE"
        if has_perms:
            share_total += 1
            if p_st == "APPLIED":
                share_applied += 1
            elif p_st == "PARTIAL":
                share_partial += 1
            elif p_st == "FAILED":
                share_failed += 1
            elif p_st == "PENDING":
                share_pending += 1

        if st in ("FAILED", "MANUAL_REVIEW") or p_st in ("FAILED", "PARTIAL"):
            error_files.append(
                {
                    "item_id": it.get("id"),
                    "batch_id": it.get("batch_id"),
                    "batch_number": batch_num_by_id.get(it.get("batch_id")),
                    "relative_path": it.get("relative_path"),
                    "name": it.get("name"),
                    "mime_type": it.get("mime_type"),
                    "size": it.get("size"),
                    "source_id": it.get("source_id"),
                    "dest_id": it.get("dest_id"),
                    "status": st,
                    "error_message": it.get("error_message"),
                    "permissions_status": p_st,
                    "permissions_error": it.get("permissions_error"),
                    "updated_at": it.get("updated_at"),
                }
            )

    expected_bytes = int(baseline.get("total_size_bytes") or 0)
    expected_copyable = int(baseline.get("copyable_items") or 0)
    completed_items = verified_items + copied_unverified
    remaining_bytes = max(0, expected_bytes - transferred_bytes)
    size_delta = expected_bytes - transferred_bytes

    size_pct = (
        round((transferred_bytes / expected_bytes) * 100.0, 2)
        if expected_bytes > 0
        else (100.0 if completed_items == expected_copyable else 0.0)
    )
    item_pct = (
        round((completed_items / expected_copyable) * 100.0, 2)
        if expected_copyable > 0
        else 100.0
    )

    done_batches = sum(1 for b in batches if b.get("status") == "DONE")
    failed_batches = sum(1 for b in batches if b.get("status") == "FAILED")
    running_batches = sum(1 for b in batches if b.get("status") in ("RUNNING", "VERIFYING"))
    planned_batches = sum(1 for b in batches if b.get("status") == "PLANNED")
    next_batch = next((b.get("batch_number") for b in batches if b.get("status") != "DONE"), None)

    is_final = bool(batches) and pending_items == 0 and running_batches == 0 and (
        done_batches == len(batches) or failed_batches > 0
    )
    is_consistent = (
        completed_items == expected_copyable
        and size_delta == 0
        and failed_items == 0
        and share_failed == 0
        and share_partial == 0
    )

    if not is_final and next_batch is not None:
        overall_status = "IN_PROGRESS"
    elif is_consistent and copied_unverified == 0:
        overall_status = "CONSISTENT_COMPLETE"
    elif is_consistent and copied_unverified > 0:
        overall_status = "CONSISTENT_UNVERIFIED"
    else:
        overall_status = "COMPLETED_WITH_ISSUES"

    return {
        "generated_at": utc_now(),
        "job_id": job.get("id"),
        "status": overall_status,
        "is_final": is_final,
        "is_consistent": is_consistent,
        "expected": {
            "total_items": baseline.get("total_items", len(items)),
            "copyable_items": expected_copyable,
            "manual_review_items": baseline.get("manual_review_items", manual_review),
            "total_size_bytes": expected_bytes,
            "total_size_human": format_bytes(expected_bytes),
        },
        "transferred": {
            "completed_items": completed_items,
            "verified_items": verified_items,
            "copied_unverified_items": copied_unverified,
            "pending_items": pending_items,
            "failed_items": failed_items,
            "manual_review_items": manual_review,
            "transferred_size_bytes": transferred_bytes,
            "transferred_size_human": format_bytes(transferred_bytes),
            "verified_size_bytes": verified_bytes,
            "verified_size_human": format_bytes(verified_bytes),
            "remaining_size_bytes": remaining_bytes,
            "remaining_size_human": format_bytes(remaining_bytes),
            "size_delta_bytes": size_delta,
            "size_coverage_pct": size_pct,
            "item_coverage_pct": item_pct,
        },
        "sharing": {
            "items_with_shares": share_total,
            "applied": share_applied,
            "partial": share_partial,
            "failed": share_failed,
            "pending": share_pending,
        },
        "batches": {
            "total_batches": len(batches),
            "done_batches": done_batches,
            "failed_batches": failed_batches,
            "running_batches": running_batches,
            "planned_batches": planned_batches,
            "next_batch_number": next_batch,
        },
        "error_count": len(error_files),
        "error_files": error_files,
    }


def utc_now() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).isoformat()


def is_native_google_doc(mime_type: Optional[str]) -> bool:
    """Return True if mime_type represents a copyable native Google Workspace document."""
    if not mime_type:
        return False
    return (
        mime_type.startswith(NATIVE_GOOGLE_MIME_PREFIX)
        and mime_type not in (FOLDER_MIME_TYPE, SHORTCUT_MIME_TYPE)
    )


def resolve_verify_mode(
    verify_mode: Optional[str], is_local_source: bool = False
) -> str:
    """Resolve default verification mode ('checksum' for Drive-to-Drive, 'size' for local-to-Drive)."""
    if not verify_mode or verify_mode.strip().lower() == "auto":
        return "size" if is_local_source else "checksum"
    normalized = verify_mode.strip().lower()
    if normalized not in VERIFY_MODES:
        raise ValueError(
            f"Invalid verify_mode '{verify_mode}'. Must be one of {VERIFY_MODES} or 'auto'."
        )
    return normalized


_SIZE_UNITS = {
    "B": 1,
    "K": 1024,
    "KB": 1024,
    "M": 1024**2,
    "MB": 1024**2,
    "G": 1024**3,
    "GB": 1024**3,
    "T": 1024**4,
    "TB": 1024**4,
}


def parse_size_limit(limit: Optional[Any]) -> int:
    """Parse byte size limit such as '50 GB', '700g', or integer bytes into bytes (0 = unlimited)."""
    if not limit:
        return 0
    if isinstance(limit, (int, float)):
        return max(0, int(limit))
    text = str(limit).strip().upper()
    if not text or text in ("0", "NONE", "UNLIMITED"):
        return 0
    match = re.match(r"^([0-9]+(?:\.[0-9]+)?)\s*([A-Z]+)?$", text)
    if not match:
        raise ValueError(f"Invalid batch size limit '{limit}'. Expected e.g. '50 GB', '500 MB', or bytes.")
    num = float(match.group(1))
    unit = match.group(2) or "B"
    if unit not in _SIZE_UNITS:
        raise ValueError(f"Unknown size unit '{unit}' in '{limit}'.")
    return int(num * _SIZE_UNITS[unit])


def split_items_into_batches(
    items: list[dict[str, Any]],
    batch_size: int = 100,
    batch_size_limit: Optional[Any] = "",
    auto_split: bool = True,
) -> list[list[dict[str, Any]]]:
    """
    Split discovered items into batches:
    - auto_split=False: returns a single batch containing all items (or [] if empty).
    - auto_split=True: splits by max item count (`batch_size`) and/or max byte limit (`batch_size_limit`).
    """
    if not items:
        return []
    if not auto_split:
        return [list(items)]

    max_count = batch_size if batch_size and batch_size > 0 else 0
    max_bytes = parse_size_limit(batch_size_limit)
    if max_count == 0 and max_bytes == 0:
        return [list(items)]

    batches: list[list[dict[str, Any]]] = []
    current: list[dict[str, Any]] = []
    current_bytes = 0

    for item in items:
        item_bytes = int(item.get("size") or 0)
        count_exceeded = bool(max_count and len(current) >= max_count)
        size_exceeded = bool(max_bytes and current and (current_bytes + item_bytes > max_bytes))
        if count_exceeded or size_exceeded:
            batches.append(current)
            current = []
            current_bytes = 0
        current.append(item)
        current_bytes += item_bytes

    if current:
        batches.append(current)
    return batches


COMPACT_STATE_SCHEMA = 3
_COMPACT_STATUSES = ["PENDING", "COPIED", "VERIFIED", "COPIED_UNVERIFIED", "FAILED", "MANUAL_REVIEW", "DEFERRED_API"]
_COMPACT_VMETHODS = ["", "checksum", "size", "metadata_only", "skipped"]
_COMPACT_PSTATUSES = ["NONE", "PENDING", "APPLIED", "PARTIAL", "FAILED"]
_COMPACT_XFER = ["", "copied", "existing"]


def pack_compact_state(
    jobs: list[dict[str, Any]], batches: list[dict[str, Any]], items: list[dict[str, Any]]
) -> dict[str, Any]:
    """Pack jobs, batches and items into the compact JSON layout read by the Colab notebook."""
    tables: dict[str, list[Any]] = {
        "dirs": [""], "mimes": [""], "perms": [],
        "statuses": list(_COMPACT_STATUSES), "v_methods": list(_COMPACT_VMETHODS),
        "p_statuses": list(_COMPACT_PSTATUSES), "xfer": list(_COMPACT_XFER),
    }
    index: dict[str, dict[str, int]] = {k: {v: i for i, v in enumerate(vals)} for k, vals in tables.items() if k != "perms"}
    perm_index: dict[str, int] = {}

    def _idx(table: str, value: str) -> int:
        pos = index[table].get(value)
        if pos is None:
            pos = len(tables[table])
            index[table][value] = pos
            tables[table].append(value)
        return pos

    rows = []
    for it in items:
        rel = (it.get("relative_path") or "").replace("\\", "/")
        d_str, _, name = rel.rpartition("/")
        name = name or it.get("name") or rel
        perms = it.get("permissions") or []
        if perms:
            pkey = json.dumps(perms, separators=(",", ":"), sort_keys=True, ensure_ascii=False)
            p_idx = perm_index.get(pkey)
            if p_idx is None:
                p_idx = len(tables["perms"])
                perm_index[pkey] = p_idx
                tables["perms"].append(perms)
        else:
            p_idx = -1
        def_pst = 1 if p_idx >= 0 else 0
        pst = it.get("permissions_status") or ("PENDING" if p_idx >= 0 else "NONE")
        row = [
            it["id"], it["batch_id"], _idx("dirs", d_str), name, _idx("mimes", it.get("mime_type") or ""),
            int(bool(it.get("is_native_doc"))), it.get("source_id") or "",
            it.get("size"), it.get("source_md5") or "", p_idx,
        ]
        tail = [
            _idx("statuses", it.get("status") or "PENDING"), _idx("v_methods", it.get("verified_method") or ""),
            _idx("p_statuses", pst), it.get("dest_id") or "", it.get("dest_parent_id") or "",
            it.get("dest_md5") or "", it.get("permissions_error") or "", it.get("error_message") or "",
            _idx("xfer", it.get("xfer") or ""),
        ]
        defaults = [0, 0, def_pst, "", "", "", "", "", 0]
        while tail and tail[-1] == defaults[len(tail) - 1]:
            tail.pop()
        rows.append(row + tail)

    return {
        "schema_version": COMPACT_STATE_SCHEMA,
        "exported_at": utc_now(),
        "jobs": jobs,
        "batches": batches,
        "tables": tables,
        "items_rows": rows,
    }


class MigrationStateDB:
    """Thread-safe / WAL-enabled SQLite wrapper for migration jobs, batches, and items."""

    def __init__(self, db_path: str = "migration_state.db") -> None:
        self.db_path = db_path
        parent = os.path.dirname(os.path.abspath(db_path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._init_schema()

    @contextmanager
    def connect(self) -> Generator[sqlite3.Connection, None, None]:
        """Open a WAL-mode SQLite connection, commit/rollback, and close on exit."""
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def _ensure_column(
        self, conn: sqlite3.Connection, table: str, column: str, definition: str
    ) -> None:
        existing = {
            row["name"]
            for row in conn.execute(f"PRAGMA table_info({table})").fetchall()
        }
        if column not in existing:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")

    def _init_schema(self) -> None:
        with self.connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS jobs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    source_root TEXT NOT NULL,
                    dest_root TEXT NOT NULL,
                    engine TEXT NOT NULL,
                    verify_mode TEXT NOT NULL CHECK (verify_mode IN ('checksum', 'size', 'none')),
                    is_local_source INTEGER NOT NULL DEFAULT 0,
                    options_json TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS batches (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id INTEGER REFERENCES jobs(id),
                    batch_number INTEGER NOT NULL,
                    engine TEXT NOT NULL DEFAULT 'drive_api',
                    verify_mode TEXT NOT NULL CHECK (verify_mode IN ('checksum', 'size', 'none')),
                    status TEXT NOT NULL CHECK (status IN ('PLANNED', 'RUNNING', 'VERIFYING', 'DONE', 'FAILED')),
                    source_root TEXT,
                    dest_root TEXT,
                    error_message TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS items (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    batch_id INTEGER NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
                    relative_path TEXT NOT NULL,
                    name TEXT NOT NULL,
                    mime_type TEXT,
                    is_native_doc INTEGER NOT NULL DEFAULT 0,
                    source_id TEXT,
                    source_parent_id TEXT,
                    dest_id TEXT,
                    dest_parent_id TEXT,
                    size INTEGER,
                    source_md5 TEXT,
                    dest_md5 TEXT,
                    verified_method TEXT CHECK (
                        verified_method IS NULL OR
                        verified_method IN ('checksum', 'size', 'metadata_only', 'skipped')
                    ),
                    status TEXT NOT NULL CHECK (
                        status IN ('PENDING', 'COPIED', 'VERIFIED', 'COPIED_UNVERIFIED', 'FAILED', 'MANUAL_REVIEW')
                    ),
                    permissions_json TEXT,
                    permissions_status TEXT NOT NULL DEFAULT 'NONE',
                    permissions_error TEXT,
                    error_message TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_items_batch_status ON items(batch_id, status);
                CREATE INDEX IF NOT EXISTS idx_items_status ON items(status);
                CREATE INDEX IF NOT EXISTS idx_batches_job_num ON batches(job_id, batch_number);
                """
            )
            # Backfill columns if migrating an older database
            self._ensure_column(conn, "jobs", "options_json", "TEXT")
            self._ensure_column(
                conn, "batches", "verify_mode", "TEXT NOT NULL DEFAULT 'checksum'"
            )
            self._ensure_column(conn, "batches", "engine", "TEXT NOT NULL DEFAULT 'drive_api'")
            self._ensure_column(conn, "batches", "source_root", "TEXT")
            self._ensure_column(conn, "batches", "dest_root", "TEXT")
            self._ensure_column(conn, "batches", "error_message", "TEXT")
            self._ensure_column(conn, "items", "source_md5", "TEXT")
            self._ensure_column(conn, "items", "dest_md5", "TEXT")
            self._ensure_column(conn, "items", "verified_method", "TEXT")
            self._ensure_column(conn, "items", "is_native_doc", "INTEGER NOT NULL DEFAULT 0")
            self._ensure_column(conn, "items", "permissions_json", "TEXT")
            self._ensure_column(conn, "items", "permissions_status", "TEXT NOT NULL DEFAULT 'NONE'")
            self._ensure_column(conn, "items", "permissions_error", "TEXT")
            self._ensure_column(conn, "items", "error_message", "TEXT")

    def create_job(
        self,
        source_root: str,
        dest_root: str,
        engine: str,
        verify_mode: str,
        is_local_source: bool = False,
        options: Optional[dict[str, Any]] = None,
    ) -> int:
        if verify_mode not in VERIFY_MODES:
            raise ValueError(f"Unsupported verify_mode: {verify_mode}")
        now = utc_now()
        options_str = json.dumps(options or {}, ensure_ascii=False)
        with self.connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO jobs (source_root, dest_root, engine, verify_mode, is_local_source, options_json, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (source_root, dest_root, engine, verify_mode, int(is_local_source), options_str, now, now),
            )
            return int(cur.lastrowid)

    def _hydrate_job(self, row: Optional[sqlite3.Row]) -> Optional[dict[str, Any]]:
        if not row:
            return None
        d = dict(row)
        raw_opts = d.get("options_json")
        try:
            d["options"] = json.loads(raw_opts) if raw_opts else {}
        except json.JSONDecodeError:
            d["options"] = {}
        return d

    def get_job(self, job_id: int) -> Optional[dict[str, Any]]:
        with self.connect() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            return self._hydrate_job(row)

    def get_latest_job(self) -> Optional[dict[str, Any]]:
        with self.connect() as conn:
            row = conn.execute("SELECT * FROM jobs ORDER BY id DESC LIMIT 1").fetchone()
            return self._hydrate_job(row)

    def update_job_options(
        self,
        job_id: int,
        options: dict[str, Any],
        verify_mode: Optional[str] = None,
    ) -> None:
        if verify_mode is not None and verify_mode not in VERIFY_MODES:
            raise ValueError(f"Unsupported verify_mode: {verify_mode}")
        now = utc_now()
        opts_str = json.dumps(options, ensure_ascii=False)
        with self.connect() as conn:
            if verify_mode is not None:
                conn.execute(
                    "UPDATE jobs SET options_json = ?, verify_mode = ?, updated_at = ? WHERE id = ?",
                    (opts_str, verify_mode, now, job_id),
                )
            else:
                conn.execute(
                    "UPDATE jobs SET options_json = ?, updated_at = ? WHERE id = ?",
                    (opts_str, now, job_id),
                )

    def create_batch(
        self,
        job_id: Optional[int],
        batch_number: int,
        engine: str,
        verify_mode: str,
        source_root: str = "",
        dest_root: str = "",
        status: str = "PLANNED",
    ) -> int:
        if verify_mode not in VERIFY_MODES:
            raise ValueError(f"Unsupported verify_mode: {verify_mode}")
        if status not in BATCH_STATUSES:
            raise ValueError(f"Unsupported batch status: {status}")
        now = utc_now()
        with self.connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO batches (job_id, batch_number, engine, verify_mode, status, source_root, dest_root, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (job_id, batch_number, engine, verify_mode, status, source_root, dest_root, now, now),
            )
            return int(cur.lastrowid)

    def get_batch(self, batch_id: int) -> Optional[dict[str, Any]]:
        with self.connect() as conn:
            row = conn.execute("SELECT * FROM batches WHERE id = ?", (batch_id,)).fetchone()
            return dict(row) if row else None

    def list_batches(
        self, job_id: Optional[int] = None, status: Optional[str] = None
    ) -> list[dict[str, Any]]:
        clauses = []
        params: list[Any] = []
        if job_id is not None:
            clauses.append("job_id = ?")
            params.append(job_id)
        if status is not None:
            clauses.append("status = ?")
            params.append(status)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self.connect() as conn:
            rows = conn.execute(
                f"SELECT * FROM batches {where} ORDER BY batch_number ASC, id ASC",
                params,
            ).fetchall()
            return [dict(r) for r in rows]

    def update_batch_status(
        self,
        batch_id: int,
        status: str,
        error_message: Optional[str] = None,
        verify_mode: Optional[str] = None,
    ) -> None:
        if status not in BATCH_STATUSES:
            raise ValueError(f"Unsupported batch status: {status}")
        if verify_mode is not None and verify_mode not in VERIFY_MODES:
            raise ValueError(f"Unsupported verify_mode: {verify_mode}")
        now = utc_now()
        with self.connect() as conn:
            if verify_mode is not None:
                conn.execute(
                    """
                    UPDATE batches
                    SET status = ?, error_message = ?, verify_mode = ?, updated_at = ?
                    WHERE id = ?
                    """,
                    (status, error_message, verify_mode, now, batch_id),
                )
            else:
                conn.execute(
                    """
                    UPDATE batches
                    SET status = ?, error_message = ?, updated_at = ?
                    WHERE id = ?
                    """,
                    (status, error_message, now, batch_id),
                )

    def add_items(self, batch_id: int, items: Iterable[dict[str, Any]]) -> list[int]:
        now = utc_now()
        inserted_ids: list[int] = []
        with self.connect() as conn:
            for item in items:
                status = item.get("status", "PENDING")
                if status not in ITEM_STATUSES:
                    raise ValueError(f"Unsupported item status: {status}")
                verified_method = item.get("verified_method")
                if verified_method is not None and verified_method not in VERIFIED_METHODS:
                    raise ValueError(f"Unsupported verified_method: {verified_method}")
                mime_type = item.get("mime_type")
                is_native = int(
                    item.get("is_native_doc", is_native_google_doc(mime_type))
                )
                perms = item.get("permissions")
                perms_str = (
                    json.dumps(perms, ensure_ascii=False)
                    if perms is not None
                    else item.get("permissions_json")
                )
                perms_status = item.get("permissions_status") or ("PENDING" if perms else "NONE")
                cur = conn.execute(
                    """
                    INSERT INTO items (
                        batch_id, relative_path, name, mime_type, is_native_doc,
                        source_id, source_parent_id, dest_id, dest_parent_id,
                        size, source_md5, dest_md5, verified_method, status,
                        permissions_json, permissions_status, permissions_error,
                        error_message, created_at, updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        batch_id,
                        item["relative_path"],
                        item["name"],
                        mime_type,
                        is_native,
                        item.get("source_id"),
                        item.get("source_parent_id"),
                        item.get("dest_id"),
                        item.get("dest_parent_id"),
                        item.get("size"),
                        item.get("source_md5"),
                        item.get("dest_md5"),
                        verified_method,
                        status,
                        perms_str,
                        perms_status,
                        item.get("permissions_error"),
                        item.get("error_message"),
                        now,
                        now,
                    ),
                )
                inserted_ids.append(int(cur.lastrowid))
        return inserted_ids

    def _hydrate_item(self, row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        raw_perms = d.get("permissions_json")
        try:
            d["permissions"] = json.loads(raw_perms) if raw_perms else []
        except json.JSONDecodeError:
            d["permissions"] = []
        return d

    def get_batch_items(
        self, batch_id: int, statuses: Optional[Iterable[str]] = None
    ) -> list[dict[str, Any]]:
        with self.connect() as conn:
            if statuses:
                status_list = list(statuses)
                placeholders = ",".join("?" for _ in status_list)
                rows = conn.execute(
                    f"SELECT * FROM items WHERE batch_id = ? AND status IN ({placeholders}) ORDER BY id ASC",
                    [batch_id, *status_list],
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM items WHERE batch_id = ? ORDER BY id ASC",
                    (batch_id,),
                ).fetchall()
            return [self._hydrate_item(r) for r in rows]

    def get_unverified_items(self, batch_id: Optional[int] = None) -> list[dict[str, Any]]:
        """Return items with status = 'COPIED_UNVERIFIED' (optionally scoped to a batch)."""
        with self.connect() as conn:
            if batch_id is not None:
                rows = conn.execute(
                    "SELECT * FROM items WHERE batch_id = ? AND status = 'COPIED_UNVERIFIED' ORDER BY id ASC",
                    (batch_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM items WHERE status = 'COPIED_UNVERIFIED' ORDER BY batch_id ASC, id ASC"
                ).fetchall()
            return [self._hydrate_item(r) for r in rows]

    def update_item_result(
        self,
        item_id: int,
        status: str,
        dest_id: Optional[str] = None,
        dest_parent_id: Optional[str] = None,
        dest_md5: Optional[str] = None,
        source_md5: Optional[str] = None,
        verified_method: Optional[str] = None,
        permissions_status: Optional[str] = None,
        permissions_error: Optional[str] = None,
        clear_permissions_error: bool = False,
        error_message: Optional[str] = None,
        clear_error: bool = False,
    ) -> None:
        if status not in ITEM_STATUSES:
            raise ValueError(f"Unsupported item status: {status}")
        if verified_method is not None and verified_method not in VERIFIED_METHODS:
            raise ValueError(f"Unsupported verified_method: {verified_method}")

        now = utc_now()
        updates = ["status = ?", "updated_at = ?"]
        params: list[Any] = [status, now]

        if dest_id is not None:
            updates.append("dest_id = ?")
            params.append(dest_id)
        if dest_parent_id is not None:
            updates.append("dest_parent_id = ?")
            params.append(dest_parent_id)
        if dest_md5 is not None:
            updates.append("dest_md5 = ?")
            params.append(dest_md5)
        if source_md5 is not None:
            updates.append("source_md5 = ?")
            params.append(source_md5)
        if verified_method is not None:
            updates.append("verified_method = ?")
            params.append(verified_method)
        if permissions_status is not None:
            updates.append("permissions_status = ?")
            params.append(permissions_status)
        if clear_permissions_error:
            updates.append("permissions_error = NULL")
        elif permissions_error is not None:
            updates.append("permissions_error = ?")
            params.append(permissions_error)
        if clear_error:
            updates.append("error_message = NULL")
        elif error_message is not None:
            updates.append("error_message = ?")
            params.append(error_message)

        params.append(item_id)
        with self.connect() as conn:
            conn.execute(f"UPDATE items SET {', '.join(updates)} WHERE id = ?", params)

    def get_batch_status_counts(self, batch_id: int) -> dict[str, int]:
        with self.connect() as conn:
            rows = conn.execute(
                "SELECT status, COUNT(*) AS cnt FROM items WHERE batch_id = ? GROUP BY status",
                (batch_id,),
            ).fetchall()
            return {row["status"]: int(row["cnt"]) for row in rows}

    def can_advance_batch(self, batch_id: int) -> tuple[bool, str]:
        """
        Enforce the batch advancement gate:
        - Under checksum/size: every copyable item must reach VERIFIED.
        - Under none: every copyable item must reach COPIED_UNVERIFIED (or VERIFIED) with zero failures.
        """
        batch = self.get_batch(batch_id)
        if not batch:
            return False, f"Batch {batch_id} not found."
        counts = self.get_batch_status_counts(batch_id)
        manual_review = counts.get("MANUAL_REVIEW", 0)
        total_copyable = sum(counts.values()) - manual_review
        if total_copyable == 0:
            return True, f"No copyable items (manual_review={manual_review})."

        verify_mode = batch["verify_mode"]
        if verify_mode in ("checksum", "size"):
            verified = counts.get("VERIFIED", 0)
            if verified == total_copyable:
                return True, f"All {total_copyable} copyable items VERIFIED under {verify_mode} (manual_review={manual_review})."
            return (
                False,
                f"Batch {batch_id} ({verify_mode}) blocked: {verified}/{total_copyable} VERIFIED; counts={counts}",
            )

        # verify_mode == 'none'
        acceptable = counts.get("COPIED_UNVERIFIED", 0) + counts.get("VERIFIED", 0)
        if acceptable == total_copyable:
            return True, f"All {total_copyable} copyable items COPIED_UNVERIFIED under none (manual_review={manual_review})."
        return (
            False,
            f"Batch {batch_id} (none) blocked: {acceptable}/{total_copyable} COPIED_UNVERIFIED; counts={counts}",
        )

    def finalize_batch_if_ready(self, batch_id: int) -> bool:
        """Transition batch to DONE if the advancement gate is satisfied, else FAILED."""
        ok, reason = self.can_advance_batch(batch_id)
        if ok:
            self.update_batch_status(batch_id, "DONE", error_message=None)
            return True
        self.update_batch_status(batch_id, "FAILED", error_message=reason)
        return False

    def get_consistency_report(self, job_id: Optional[int] = None) -> Optional[dict[str, Any]]:
        """Build live/final consistency report + error documentation for a job."""
        job = self.get_job(job_id) if job_id is not None else self.get_latest_job()
        if not job:
            return None
        batches = self.list_batches(job_id=job["id"])
        items: list[dict[str, Any]] = []
        for b in batches:
            items.extend(self.get_batch_items(b["id"]))
        return build_consistency_report(job, batches, items)

    def get_summary(self, job_id: Optional[int] = None) -> dict[str, Any]:
        batches = self.list_batches(job_id=job_id)
        summary_batches = []
        totals = {s: 0 for s in ITEM_STATUSES}
        for b in batches:
            counts = self.get_batch_status_counts(b["id"])
            for s, c in counts.items():
                totals[s] = totals.get(s, 0) + c
            summary_batches.append({**b, "item_counts": counts})
        report = self.get_consistency_report(job_id=job_id)
        return {
            "batches": summary_batches,
            "item_totals": totals,
            "consistency_report": report,
        }

    def export_to_json(
        self, json_path: str = "migration_state.json", job_id: Optional[int] = None
    ) -> dict[str, Any]:
        """Export jobs, batches, and items from SQLite to the notebook's compact JSON state file."""
        with self.connect() as conn:
            if job_id is not None:
                jobs = [
                    self._hydrate_job(r)
                    for r in conn.execute(
                        "SELECT * FROM jobs WHERE id = ? ORDER BY id ASC", (job_id,)
                    ).fetchall()
                ]
                batches = [
                    dict(r)
                    for r in conn.execute(
                        "SELECT * FROM batches WHERE job_id = ? ORDER BY batch_number ASC, id ASC",
                        (job_id,),
                    ).fetchall()
                ]
                batch_ids = [b["id"] for b in batches]
                if batch_ids:
                    placeholders = ",".join("?" for _ in batch_ids)
                    items = [
                        self._hydrate_item(r)
                        for r in conn.execute(
                            f"SELECT * FROM items WHERE batch_id IN ({placeholders}) ORDER BY id ASC",
                            batch_ids,
                        ).fetchall()
                    ]
                else:
                    items = []
            else:
                jobs = [
                    self._hydrate_job(r)
                    for r in conn.execute("SELECT * FROM jobs ORDER BY id ASC").fetchall()
                ]
                batches = [
                    dict(r)
                    for r in conn.execute(
                        "SELECT * FROM batches ORDER BY batch_number ASC, id ASC"
                    ).fetchall()
                ]
                items = [
                    self._hydrate_item(r)
                    for r in conn.execute("SELECT * FROM items ORDER BY id ASC").fetchall()
                ]

        # Attach live consistency_report & baseline onto each exported job
        batches_by_job: dict[Any, list[dict[str, Any]]] = {}
        for b in batches:
            batches_by_job.setdefault(b.get("job_id"), []).append(b)
        items_by_batch: dict[Any, list[dict[str, Any]]] = {}
        for it in items:
            items_by_batch.setdefault(it.get("batch_id"), []).append(it)
        for j in jobs:
            if not j:
                continue
            jb = batches_by_job.get(j["id"], [])
            ji = [it for b in jb for it in items_by_batch.get(b["id"], [])]
            j["baseline"] = (j.get("options") or {}).get("baseline") or compute_job_baseline(ji, len(jb))
            j["consistency_report"] = build_consistency_report(j, jb, ji)

        payload = pack_compact_state(jobs, batches, items)
        parent = os.path.dirname(os.path.abspath(json_path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, separators=(",", ":"), ensure_ascii=False)
        return {
            "json_path": json_path,
            "jobs": len(jobs),
            "batches": len(batches),
            "items": len(items),
        }

    def import_from_json(self, json_path: str, replace: bool = False) -> dict[str, Any]:
        """Import jobs, batches, and items from JSON into SQLite (optionally replacing existing rows)."""
        with open(json_path, "r", encoding="utf-8") as f:
            payload = json.load(f)

        jobs = payload.get("jobs", [])
        jmap = {j["id"]: j for j in jobs if "id" in j}
        batches = []
        for b in payload.get("batches", []):
            jb = jmap.get(b.get("job_id")) or {}
            if not b.get("source_root") and jb.get("source_root"):
                b = {**b, "source_root": jb["source_root"]}
            if not b.get("dest_root") and jb.get("dest_root"):
                b = {**b, "dest_root": jb["dest_root"]}
            batches.append(b)
        if "items_rows" in payload:
            tbl = payload.get("tables") or {}
            dirs = tbl.get("dirs") or [""]
            mimes = tbl.get("mimes") or [""]
            perms_tbl = tbl.get("perms") or []
            statuses = tbl.get("statuses") or ["PENDING", "COPIED", "VERIFIED", "COPIED_UNVERIFIED", "FAILED", "MANUAL_REVIEW", "DEFERRED_API"]
            vmethods = tbl.get("v_methods") or ["", "checksum", "size", "metadata_only", "skipped"]
            pstatuses = tbl.get("p_statuses") or ["NONE", "PENDING", "APPLIED", "PARTIAL", "FAILED"]
            items = []
            for r in payload.get("items_rows", []):
                n = len(r)
                d_str = dirs[r[2]] if r[2] >= 0 else ""
                name = r[3]
                p_idx = r[9]
                perms = perms_tbl[p_idx] if (p_idx is not None and 0 <= p_idx < len(perms_tbl)) else []
                items.append({
                    "id": r[0],
                    "batch_id": r[1],
                    "relative_path": f"{d_str}/{name}" if d_str else name,
                    "name": name,
                    "mime_type": (mimes[r[4]] or None) if r[4] >= 0 else None,
                    "is_native_doc": int(r[5]),
                    "source_id": r[6] or None,
                    "size": r[7],
                    "source_md5": r[8] or None,
                    "permissions": perms,
                    "status": statuses[r[10]] if n > 10 else "PENDING",
                    "verified_method": (vmethods[r[11]] or None) if n > 11 else None,
                    "permissions_status": pstatuses[r[12]] if n > 12 else ("PENDING" if perms else "NONE"),
                    "dest_id": (r[13] or None) if n > 13 else None,
                    "dest_parent_id": (r[14] or None) if n > 14 else None,
                    "dest_md5": (r[15] or None) if n > 15 else None,
                    "permissions_error": (r[16] or None) if n > 16 else None,
                    "error_message": (r[17] or None) if n > 17 else None,
                })
        else:
            items = payload.get("items", [])

        with self.connect() as conn:
            if replace:
                conn.execute("DELETE FROM items")
                conn.execute("DELETE FROM batches")
                conn.execute("DELETE FROM jobs")

            job_id_map: dict[int, int] = {}
            for job in jobs:
                old_jid = job.get("id")
                opts = job.get("options")
                opts_str = (
                    json.dumps(opts, ensure_ascii=False)
                    if opts is not None
                    else job.get("options_json") or "{}"
                )
                cur = conn.execute(
                    """
                    INSERT INTO jobs (source_root, dest_root, engine, verify_mode, is_local_source, options_json, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        job["source_root"],
                        job["dest_root"],
                        job.get("engine", "drive_api"),
                        job.get("verify_mode", "checksum"),
                        int(job.get("is_local_source", 0)),
                        opts_str,
                        job.get("created_at") or utc_now(),
                        job.get("updated_at") or utc_now(),
                    ),
                )
                if old_jid is not None:
                    job_id_map[int(old_jid)] = int(cur.lastrowid)

            batch_id_map: dict[int, int] = {}
            for batch in batches:
                old_bid = batch.get("id")
                mapped_jid = job_id_map.get(batch.get("job_id")) if batch.get("job_id") is not None else None
                cur = conn.execute(
                    """
                    INSERT INTO batches (job_id, batch_number, engine, verify_mode, status, source_root, dest_root, error_message, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        mapped_jid,
                        batch["batch_number"],
                        batch.get("engine", "drive_api"),
                        batch.get("verify_mode", "checksum"),
                        batch.get("status", "PLANNED"),
                        batch.get("source_root"),
                        batch.get("dest_root"),
                        batch.get("error_message"),
                        batch.get("created_at") or utc_now(),
                        batch.get("updated_at") or utc_now(),
                    ),
                )
                if old_bid is not None:
                    batch_id_map[int(old_bid)] = int(cur.lastrowid)

            imported_items = 0
            for item in items:
                mapped_bid = batch_id_map.get(item["batch_id"])
                if mapped_bid is None:
                    continue
                perms = item.get("permissions")
                perms_str = (
                    json.dumps(perms, ensure_ascii=False)
                    if perms is not None
                    else item.get("permissions_json")
                )
                perms_status = item.get("permissions_status") or ("PENDING" if perms else "NONE")
                conn.execute(
                    """
                    INSERT INTO items (
                        batch_id, relative_path, name, mime_type, is_native_doc,
                        source_id, source_parent_id, dest_id, dest_parent_id,
                        size, source_md5, dest_md5, verified_method, status,
                        permissions_json, permissions_status, permissions_error,
                        error_message, created_at, updated_at
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        mapped_bid,
                        item["relative_path"],
                        item["name"],
                        item.get("mime_type"),
                        int(item.get("is_native_doc", 0)),
                        item.get("source_id"),
                        item.get("source_parent_id"),
                        item.get("dest_id"),
                        item.get("dest_parent_id"),
                        item.get("size"),
                        item.get("source_md5"),
                        item.get("dest_md5"),
                        item.get("verified_method"),
                        item.get("status", "PENDING"),
                        perms_str,
                        perms_status,
                        item.get("permissions_error"),
                        item.get("error_message"),
                        item.get("created_at") or utc_now(),
                        item.get("updated_at") or utc_now(),
                    ),
                )
                imported_items += 1

        return {
            "json_path": json_path,
            "jobs_imported": len(job_id_map) if job_id_map else len(jobs),
            "batches_imported": len(batch_id_map),
            "items_imported": imported_items,
        }
