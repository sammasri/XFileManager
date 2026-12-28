"""Local and mounted filesystem adapter for the pure file synchronization engine.

This module bridges local / mounted OS paths (Windows, Linux, macOS, Colab
``/content/drive/...``) with ``migration.sync_engine``. It handles:
  - Fast iterative ``os.scandir`` directory crawling -> ``SideManifest``
  - Persistent SQLite (WAL mode) stat-and-hash cache + ``BaselineState`` ledger
  - Multi-stage lazy hashing (3-point partial probe + full streaming checksum)
    using optional ``xxhash`` / ``blake3`` or stdlib ``hashlib.blake2b`` / ``md5`` / ``sha256``
  - Safe execution of ordered ``SyncPlan`` actions (atomic staged writes with
    single-pass checksum computation, Windows lock retries, Windows ``\\\\?\\``
    long paths, symlink/junction non-follow default, permanent delete default or
    optional ``.xfm_sync_archive`` recycle)
  - CLI entrypoint (``python -m migration.sync_local_adapter``)
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import os
import shutil
import sqlite3
import stat as stat_mod
import sys
import time
import uuid
from typing import Any, Callable, Mapping, Optional, Sequence

try:
    from .sync_engine import (
        ActionOp,
        ActionResult,
        AnalysisReport,
        BaselineState,
        BothModifiedPolicy,
        DeletePolicy,
        DestOnlyModifiedPolicy,
        EMPTY_FILE_CHECKSUM,
        FileRecord,
        INTERNAL_DIR_NAMES,
        INTERNAL_TEMP_PREFIX,
        InitialCollisionPolicy,
        LinkPolicy,
        MovePolicy,
        OriginOnlyModifiedPolicy,
        SamePathCompareMode,
        SideManifest,
        SyncAction,
        SyncConfig,
        SyncMode,
        SyncPlan,
        SyncSession,
        TwoWayDeletePolicy,
        is_internal_path,
        normalize_rel_path,
    )
except ImportError:
    from sync_engine import (  # type: ignore[no-redef]
        ActionOp,
        ActionResult,
        AnalysisReport,
        BaselineState,
        BothModifiedPolicy,
        DeletePolicy,
        DestOnlyModifiedPolicy,
        EMPTY_FILE_CHECKSUM,
        FileRecord,
        INTERNAL_DIR_NAMES,
        INTERNAL_TEMP_PREFIX,
        InitialCollisionPolicy,
        LinkPolicy,
        MovePolicy,
        OriginOnlyModifiedPolicy,
        SamePathCompareMode,
        SideManifest,
        SyncAction,
        SyncConfig,
        SyncMode,
        SyncPlan,
        SyncSession,
        TwoWayDeletePolicy,
        is_internal_path,
        normalize_rel_path,
    )

try:
    import xxhash as _xxhash  # type: ignore
except ImportError:
    _xxhash = None

try:
    import blake3 as _blake3  # type: ignore
except ImportError:
    _blake3 = None


PARTIAL_PROBE_BYTES = 8 * 1024  # 8 KB head + 8 KB middle + 8 KB tail
STREAM_CHUNK_BYTES = 128 * 1024  # 128 KB streaming buffer
WIN_REPARSE_POINT_ATTR = 0x0400


# ---------------------------------------------------------------------------
# OS / Path / Hashing Helpers
# ---------------------------------------------------------------------------


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _win_long_path(path: str) -> str:
    """Prefix extended-length paths on Windows so paths >= 260 chars never fail."""
    abs_p = os.path.abspath(path)
    if os.name != "nt":
        return abs_p
    if abs_p.startswith("\\\\?\\"):
        return abs_p
    if len(abs_p) < 240:
        return abs_p
    if abs_p.startswith("\\\\"):
        return "\\\\?\\UNC\\" + abs_p[2:]
    return "\\\\?\\" + abs_p


def _join_root_rel(root_abs: str, rel_path: str) -> str:
    parts = [p for p in rel_path.split("/") if p]
    return _win_long_path(os.path.join(root_abs, *parts)) if parts else _win_long_path(root_abs)


def _is_reparse_or_symlink(entry: os.DirEntry[str]) -> bool:
    try:
        if entry.is_symlink():
            return True
    except OSError:
        pass
    if os.name == "nt":
        try:
            st = entry.stat(follow_symlinks=False)
            attrs = getattr(st, "st_file_attributes", 0)
            if attrs & WIN_REPARSE_POINT_ATTR:
                return True
        except OSError:
            pass
    return False


def detect_case_sensitivity(root_dir: str) -> bool:
    """Detect whether the filesystem hosting root_dir is case-sensitive."""
    if os.name == "nt":
        return False
    # On POSIX/macOS, probe accurately if root exists and is readable; default True on Linux
    if sys.platform == "darwin":
        return False
    return True


def resolve_hash_algo(requested: str = "auto") -> str:
    """Resolve effective full-checksum algorithm name."""
    req = (requested or "auto").lower()
    if req == "auto":
        if _xxhash is not None:
            return "xxh3_128"
        return "blake2b"
    if req in ("blake2b", "md5", "sha256"):
        return req
    if req == "xxh3_128":
        if _xxhash is None:
            raise RuntimeError("xxhash is not installed; use 'blake2b', 'md5', 'sha256', or 'auto'.")
        return req
    if req == "blake3":
        if _blake3 is None:
            raise RuntimeError("blake3 is not installed; use 'blake2b', 'md5', 'sha256', or 'auto'.")
        return req
    raise ValueError(f"Unsupported hash algorithm: {requested!r}")


def _new_hasher(algo: str) -> Any:
    if algo == "xxh3_128":
        return _xxhash.xxh3_128()
    if algo == "blake3":
        return _blake3.blake3()
    if algo == "blake2b":
        return hashlib.blake2b()
    if algo == "md5":
        return hashlib.md5()
    if algo == "sha256":
        return hashlib.sha256()
    raise ValueError(f"Unsupported hash algorithm: {algo!r}")


def compute_partial_hash(file_path: str, probe_bytes: int = PARTIAL_PROBE_BYTES) -> Optional[str]:
    """Compute a fast 3-point partial probe hash (head + middle + tail)."""
    lp = _win_long_path(file_path)
    try:
        size = os.path.getsize(lp)
        if size == 0:
            return EMPTY_FILE_CHECKSUM
        h = _xxhash.xxh3_64() if _xxhash is not None else hashlib.blake2b(digest_size=16)
        h.update(size.to_bytes(8, "little", signed=False))
        with open(lp, "rb") as f:
            if size <= probe_bytes * 3:
                h.update(f.read())
            else:
                # Head
                h.update(f.read(probe_bytes))
                # Middle
                mid_pos = max(0, (size // 2) - (probe_bytes // 2))
                f.seek(mid_pos)
                h.update(f.read(probe_bytes))
                # Tail
                f.seek(max(0, size - probe_bytes))
                h.update(f.read(probe_bytes))
        return h.hexdigest()
    except OSError:
        return None


def compute_full_hash(file_path: str, algo: str = "auto") -> Optional[str]:
    """Compute full-file content checksum using optimal streaming."""
    eff_algo = resolve_hash_algo(algo)
    lp = _win_long_path(file_path)
    try:
        size = os.path.getsize(lp)
        if size == 0:
            return EMPTY_FILE_CHECKSUM
        with open(lp, "rb") as f:
            if eff_algo in ("blake2b", "md5", "sha256") and hasattr(hashlib, "file_digest"):
                return hashlib.file_digest(f, eff_algo).hexdigest()
            hasher = _new_hasher(eff_algo)
            while True:
                chunk = f.read(STREAM_CHUNK_BYTES)
                if not chunk:
                    break
                hasher.update(chunk)
            return hasher.hexdigest()
    except OSError:
        return None


def atomic_replace_with_retry(
    src_path: str, dst_path: str, retries: int = 5, base_delay: float = 0.05
) -> None:
    """Replace dst_path with src_path atomically, retrying transient Windows locks."""
    lp_src = _win_long_path(src_path)
    lp_dst = _win_long_path(dst_path)
    for attempt in range(retries):
        try:
            os.replace(lp_src, lp_dst)
            return
        except (PermissionError, OSError):
            if attempt == retries - 1:
                raise
            time.sleep(base_delay * (2 ** attempt))


def copy_file_atomic_with_hash(
    src_path: str,
    dst_path: str,
    algo: str = "auto",
    preserve_mtime: Optional[float] = None,
) -> tuple[int, str, float, Optional[str]]:
    """Copy src -> dst via same-directory temp file, hashing in the same single pass.

    Returns: (size_bytes, checksum, final_mtime, file_id)
    """
    eff_algo = resolve_hash_algo(algo)
    lp_src = _win_long_path(src_path)
    lp_dst = _win_long_path(dst_path)
    dst_dir = os.path.dirname(lp_dst)
    if dst_dir:
        os.makedirs(dst_dir, exist_ok=True)

    tmp_name = f"{INTERNAL_TEMP_PREFIX}copy_{uuid.uuid4().hex[:10]}"
    tmp_path = os.path.join(dst_dir, tmp_name) if dst_dir else tmp_name
    lp_tmp = _win_long_path(tmp_path)

    src_stat = os.stat(lp_src)
    target_mtime = preserve_mtime if preserve_mtime is not None else src_stat.st_mtime

    hasher = _new_hasher(eff_algo)
    total_written = 0
    try:
        with open(lp_src, "rb") as fin, open(lp_tmp, "wb") as fout:
            while True:
                chunk = fin.read(STREAM_CHUNK_BYTES)
                if not chunk:
                    break
                fout.write(chunk)
                hasher.update(chunk)
                total_written += len(chunk)
        os.utime(lp_tmp, (target_mtime, target_mtime))
        atomic_replace_with_retry(lp_tmp, lp_dst)
    except Exception:
        try:
            if os.path.exists(lp_tmp):
                os.unlink(lp_tmp)
        except OSError:
            pass
        raise

    final_stat = os.stat(lp_dst)
    checksum = EMPTY_FILE_CHECKSUM if total_written == 0 else hasher.hexdigest()
    file_id = (
        f"{final_stat.st_dev}:{final_stat.st_ino}"
        if getattr(final_stat, "st_ino", 0)
        else None
    )
    return total_written, checksum, final_stat.st_mtime, file_id


# ---------------------------------------------------------------------------
# Persistent SQLite WAL State & Stat-Hash Cache
# ---------------------------------------------------------------------------


class LocalSyncStore:
    """SQLite (WAL mode) persistence for stat/hash caching, baselines, and run logs."""

    def __init__(self, db_path: str) -> None:
        self.db_path = os.path.abspath(db_path)
        parent = os.path.dirname(self.db_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._init_schema()

    @contextmanager
    def _connect(self) -> Any:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=30000;")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS stat_hash_cache (
                    root_key TEXT NOT NULL,
                    rel_path TEXT NOT NULL,
                    checksum_algo TEXT NOT NULL,
                    size INTEGER NOT NULL,
                    mtime_ns INTEGER NOT NULL,
                    st_dev INTEGER NOT NULL,
                    st_ino INTEGER NOT NULL,
                    partial_hash TEXT,
                    full_hash TEXT,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (root_key, rel_path, checksum_algo)
                );

                CREATE TABLE IF NOT EXISTS baselines (
                    pair_id TEXT PRIMARY KEY,
                    source_a_root TEXT NOT NULL,
                    source_b_root TEXT NOT NULL,
                    origin_side TEXT NOT NULL,
                    synced_at TEXT NOT NULL,
                    baseline_json TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS run_history (
                    run_id TEXT PRIMARY KEY,
                    pair_id TEXT NOT NULL,
                    run_type TEXT NOT NULL,
                    mode TEXT NOT NULL,
                    dry_run INTEGER NOT NULL,
                    started_at TEXT NOT NULL,
                    finished_at TEXT NOT NULL,
                    summary_json TEXT NOT NULL
                );
                """
            )

    @staticmethod
    def make_pair_id(root_a: str, root_b: str) -> str:
        norm_a = os.path.normcase(os.path.abspath(root_a))
        norm_b = os.path.normcase(os.path.abspath(root_b))
        return f"{norm_a}::{norm_b}"

    @staticmethod
    def make_root_key(root_dir: str) -> str:
        return os.path.normcase(os.path.abspath(root_dir))

    def load_stat_cache(
        self, root_dir: str, checksum_algo: str
    ) -> dict[str, tuple[int, int, int, int, Optional[str], Optional[str]]]:
        """Load cached (size, mtime_ns, st_dev, st_ino, partial_hash, full_hash) per rel_path."""
        rk = self.make_root_key(root_dir)
        out: dict[str, tuple[int, int, int, int, Optional[str], Optional[str]]] = {}
        with self._connect() as conn:
            cur = conn.execute(
                """
                SELECT rel_path, size, mtime_ns, st_dev, st_ino, partial_hash, full_hash
                FROM stat_hash_cache
                WHERE root_key = ? AND checksum_algo = ?
                """,
                (rk, checksum_algo),
            )
            for row in cur:
                out[row[0]] = (row[1], row[2], row[3], row[4], row[5], row[6])
        return out

    def upsert_stat_cache(
        self,
        root_dir: str,
        checksum_algo: str,
        rows: Sequence[tuple[str, int, int, int, int, Optional[str], Optional[str]]],
    ) -> None:
        """Batch upsert cache entries: (rel_path, size, mtime_ns, st_dev, st_ino, partial, full)."""
        if not rows:
            return
        rk = self.make_root_key(root_dir)
        now = _utc_now_iso()
        with self._connect() as conn:
            conn.executemany(
                """
                INSERT INTO stat_hash_cache (
                    root_key, rel_path, checksum_algo, size, mtime_ns,
                    st_dev, st_ino, partial_hash, full_hash, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(root_key, rel_path, checksum_algo) DO UPDATE SET
                    size = excluded.size,
                    mtime_ns = excluded.mtime_ns,
                    st_dev = excluded.st_dev,
                    st_ino = excluded.st_ino,
                    partial_hash = COALESCE(excluded.partial_hash, stat_hash_cache.partial_hash),
                    full_hash = COALESCE(excluded.full_hash, stat_hash_cache.full_hash),
                    updated_at = excluded.updated_at
                """,
                [
                    (rk, rp, checksum_algo, sz, mt, dev, ino, ph, fh, now)
                    for (rp, sz, mt, dev, ino, ph, fh) in rows
                ],
            )

    def load_baseline(self, root_a: str, root_b: str) -> Optional[BaselineState]:
        pair_id = self.make_pair_id(root_a, root_b)
        with self._connect() as conn:
            row = conn.execute(
                "SELECT baseline_json FROM baselines WHERE pair_id = ?",
                (pair_id,),
            ).fetchone()
        if not row:
            return None
        return BaselineState.from_json(row[0])

    def save_baseline(
        self, root_a: str, root_b: str, baseline: BaselineState
    ) -> None:
        pair_id = self.make_pair_id(root_a, root_b)
        baseline.pair_id = pair_id
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO baselines (
                    pair_id, source_a_root, source_b_root, origin_side, synced_at, baseline_json
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(pair_id) DO UPDATE SET
                    origin_side = excluded.origin_side,
                    synced_at = excluded.synced_at,
                    baseline_json = excluded.baseline_json
                """,
                (
                    pair_id,
                    os.path.abspath(root_a),
                    os.path.abspath(root_b),
                    baseline.origin_side,
                    baseline.synced_at,
                    baseline.to_json(indent=None),
                ),
            )

    def record_run(
        self,
        pair_id: str,
        run_type: str,
        mode: str,
        dry_run: bool,
        started_at: str,
        summary: Mapping[str, Any],
    ) -> str:
        run_id = f"run_{uuid.uuid4().hex[:12]}"
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO run_history (
                    run_id, pair_id, run_type, mode, dry_run,
                    started_at, finished_at, summary_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    pair_id,
                    run_type,
                    mode,
                    1 if dry_run else 0,
                    started_at,
                    _utc_now_iso(),
                    json.dumps(dict(summary), ensure_ascii=False),
                ),
            )
        return run_id

    def list_runs(self, root_a: str, root_b: str, limit: int = 10) -> list[dict[str, Any]]:
        pair_id = self.make_pair_id(root_a, root_b)
        with self._connect() as conn:
            cur = conn.execute(
                """
                SELECT run_id, run_type, mode, dry_run, started_at, finished_at, summary_json
                FROM run_history
                WHERE pair_id = ?
                ORDER BY finished_at DESC
                LIMIT ?
                """,
                (pair_id, int(limit)),
            )
            return [
                {
                    "run_id": r[0],
                    "run_type": r[1],
                    "mode": r[2],
                    "dry_run": bool(r[3]),
                    "started_at": r[4],
                    "finished_at": r[5],
                    "summary": json.loads(r[6]),
                }
                for r in cur
            ]


# ---------------------------------------------------------------------------
# Execution Summary & Local Adapter
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class ExecutionSummary:
    """Result of running a SyncPlan on local/mounted filesystems."""

    plan: SyncPlan
    results: list[ActionResult] = field(default_factory=list)
    baseline: Optional[BaselineState] = None
    dry_run: bool = False
    hash_stats: dict[str, int] = field(default_factory=dict)
    succeeded: int = 0
    failed: int = 0
    skipped: int = 0
    bytes_copied: int = 0
    bytes_moved: int = 0
    elapsed_sec: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "plan_id": self.plan.plan_id,
            "mode": self.plan.mode.value,
            "origin_side": self.plan.origin_side,
            "dry_run": self.dry_run,
            "safety_blocked": self.plan.safety_blocked,
            "safety_warnings": list(self.plan.safety_warnings),
            "hash_stats": dict(self.hash_stats),
            "succeeded": self.succeeded,
            "failed": self.failed,
            "skipped": self.skipped,
            "bytes_copied": self.bytes_copied,
            "bytes_moved": self.bytes_moved,
            "elapsed_sec": round(self.elapsed_sec, 4),
            "plan_summary": dict(self.plan.summary),
            "errors": [
                {"action_id": r.action_id, "error": r.error}
                for r in self.results
                if not r.ok
            ],
        }


class LocalSyncAdapter:
    """Local/mounted filesystem adapter driving the pure ``SyncSession`` core."""

    def __init__(
        self,
        state_db_path: Optional[str] = None,
        hash_algo: str = "auto",
        hash_workers: int = 4,
    ) -> None:
        self.hash_algo = resolve_hash_algo(hash_algo)
        self.hash_workers = max(1, int(hash_workers))
        self.store = LocalSyncStore(state_db_path) if state_db_path else None

    # ---- Directory Scanning ----

    def scan_directory(
        self,
        root_dir: str,
        side: str,
        link_policy: LinkPolicy = LinkPolicy.SKIP,
        case_sensitive: Optional[bool] = None,
    ) -> tuple[SideManifest, dict[str, tuple[int, int, int, int]]]:
        """Iteratively scan root_dir via os.scandir and populate cached hashes.

        Returns:
          - SideManifest ready for SyncSession
          - stat_meta map: rel_path -> (size, mtime_ns, st_dev, st_ino) for cache updates
        """
        root_abs = os.path.abspath(root_dir)
        if not os.path.isdir(_win_long_path(root_abs)):
            raise FileNotFoundError(f"Sync root does not exist or is not a directory: {root_abs}")

        cs = detect_case_sensitivity(root_abs) if case_sensitive is None else case_sensitive
        stat_cache = (
            self.store.load_stat_cache(root_abs, self.hash_algo)
            if self.store is not None
            else {}
        )

        files: list[FileRecord] = []
        stat_meta: dict[str, tuple[int, int, int, int]] = {}
        visited_real_dirs: set[tuple[int, int]] = set()
        try:
            root_st = os.stat(_win_long_path(root_abs))
            if getattr(root_st, "st_ino", 0):
                visited_real_dirs.add((root_st.st_dev, root_st.st_ino))
        except OSError:
            pass

        stack: list[tuple[str, str]] = [(root_abs, "")]

        while stack:
            curr_abs, curr_rel = stack.pop()
            try:
                with os.scandir(_win_long_path(curr_abs)) as it:
                    entries = list(it)
            except OSError:
                continue

            for entry in entries:
                name = entry.name
                if name in INTERNAL_DIR_NAMES or name.startswith(INTERNAL_TEMP_PREFIX):
                    continue
                rel = f"{curr_rel}/{name}" if curr_rel else name
                if is_internal_path(rel):
                    continue

                is_link = _is_reparse_or_symlink(entry)
                if is_link:
                    if link_policy == LinkPolicy.SKIP:
                        continue
                    if link_policy == LinkPolicy.RECREATE_LINK:
                        target_str: Optional[str] = None
                        try:
                            target_str = os.readlink(_win_long_path(entry.path))
                        except OSError:
                            target_str = None
                        files.append(
                            FileRecord(
                                rel_path=rel,
                                size=0,
                                entry_type="symlink",
                                link_target=target_str,
                            )
                        )
                        continue
                    # LinkPolicy.FOLLOW_CONTENT: follow safely with cycle detection
                    try:
                        target_st = os.stat(_win_long_path(entry.path))
                    except OSError:
                        continue
                    if stat_mod.S_ISDIR(target_st.st_mode):
                        dev_ino = (target_st.st_dev, target_st.st_ino)
                        if target_st.st_ino and dev_ino in visited_real_dirs:
                            continue  # Prevent symlink/junction infinite recursion!
                        if target_st.st_ino:
                            visited_real_dirs.add(dev_ino)
                        files.append(FileRecord(rel_path=rel, size=0, entry_type="dir"))
                        stack.append((entry.path, rel))
                    elif stat_mod.S_ISREG(target_st.st_mode):
                        self._append_file_record(
                            rel, target_st, stat_cache, files, stat_meta
                        )
                    continue

                try:
                    is_dir = entry.is_dir(follow_symlinks=False)
                except OSError:
                    continue

                if is_dir:
                    try:
                        d_st = entry.stat(follow_symlinks=False)
                        if getattr(d_st, "st_ino", 0):
                            visited_real_dirs.add((d_st.st_dev, d_st.st_ino))
                    except OSError:
                        pass
                    files.append(FileRecord(rel_path=rel, size=0, entry_type="dir"))
                    stack.append((entry.path, rel))
                    continue

                try:
                    if not entry.is_file(follow_symlinks=False):
                        continue
                    st = entry.stat(follow_symlinks=False)
                except OSError:
                    continue

                self._append_file_record(rel, st, stat_cache, files, stat_meta)

        manifest = SideManifest(
            side=side,
            root_id=root_abs,
            case_sensitive=cs,
            supports_move=True,
            files=files,
        )
        return manifest, stat_meta

    def _append_file_record(
        self,
        rel: str,
        st: os.stat_result,
        stat_cache: Mapping[str, tuple[int, int, int, int, Optional[str], Optional[str]]],
        files_out: list[FileRecord],
        stat_meta_out: dict[str, tuple[int, int, int, int]],
    ) -> None:
        size = int(st.st_size)
        mtime_ns = int(st.st_mtime_ns)
        st_dev = int(getattr(st, "st_dev", 0))
        st_ino = int(getattr(st, "st_ino", 0))
        file_id = f"{st_dev}:{st_ino}" if st_ino else None
        stat_meta_out[rel] = (size, mtime_ns, st_dev, st_ino)

        partial_h: Optional[str] = None
        full_h: Optional[str] = EMPTY_FILE_CHECKSUM if size == 0 else None
        algo: Optional[str] = self.hash_algo if size == 0 else None

        if size > 0:
            cached = stat_cache.get(rel)
            if cached is not None:
                c_size, c_mtime_ns, c_dev, c_ino, c_partial, c_full = cached
                if (
                    c_size == size
                    and c_mtime_ns == mtime_ns
                    and c_dev == st_dev
                    and c_ino == st_ino
                ):
                    partial_h = c_partial
                    if c_full is not None:
                        full_h = c_full
                        algo = self.hash_algo

        files_out.append(
            FileRecord(
                rel_path=rel,
                size=size,
                mtime=float(st.st_mtime),
                checksum=full_h,
                checksum_algo=algo,
                partial_hash=partial_h,
                file_id=file_id,
                entry_type="file",
            )
        )

    # ---- Lazy On-Demand Hashing ----

    def _compute_hashes_batch(
        self,
        root_abs: str,
        rel_paths: Sequence[str],
        stage: str,
        stat_meta: Mapping[str, tuple[int, int, int, int]],
    ) -> dict[str, Optional[str]]:
        if not rel_paths:
            return {}
        results: dict[str, Optional[str]] = {}

        def _work(rp: str) -> tuple[str, Optional[str]]:
            full_p = _join_root_rel(root_abs, rp)
            if stage == "partial":
                return rp, compute_partial_hash(full_p)
            return rp, compute_full_hash(full_p, algo=self.hash_algo)

        if self.hash_workers == 1 or len(rel_paths) <= 4:
            for rp in rel_paths:
                k, digest = _work(rp)
                results[k] = digest
        else:
            with ThreadPoolExecutor(max_workers=self.hash_workers) as pool:
                futs = [pool.submit(_work, rp) for rp in rel_paths]
                for fut in as_completed(futs):
                    k, digest = fut.result()
                    results[k] = digest

        # Persist newly computed hashes to SQLite stat cache
        if self.store is not None:
            cache_rows: list[tuple[str, int, int, int, int, Optional[str], Optional[str]]] = []
            for rp, digest in results.items():
                if digest is None:
                    continue
                meta = stat_meta.get(rp)
                if meta is None:
                    continue
                sz, mt_ns, dev, ino = meta
                if stage == "partial":
                    cache_rows.append((rp, sz, mt_ns, dev, ino, digest, None))
                else:
                    cache_rows.append((rp, sz, mt_ns, dev, ino, None, digest))
            self.store.upsert_stat_cache(root_abs, self.hash_algo, cache_rows)

        return results

    def _build_session(
        self,
        source_a: str,
        source_b: str,
        config: Optional[SyncConfig] = None,
        baseline: Optional[BaselineState] = None,
    ) -> tuple[SyncSession, dict[str, int]]:
        cfg = config or SyncConfig()
        root_a = os.path.abspath(source_a)
        root_b = os.path.abspath(source_b)

        manifest_a, meta_a = self.scan_directory(root_a, "A", link_policy=cfg.link_policy)
        manifest_b, meta_b = self.scan_directory(root_b, "B", link_policy=cfg.link_policy)

        eff_baseline = baseline
        if eff_baseline is None and self.store is not None:
            eff_baseline = self.store.load_baseline(root_a, root_b)

        session = SyncSession(manifest_a, manifest_b, config=cfg, baseline=eff_baseline)

        roots = {"A": root_a, "B": root_b}
        metas = {"A": meta_a, "B": meta_b}

        hash_stats = session.resolve_hashes_with_callbacks(
            partial_hash_fn=lambda side, paths: self._compute_hashes_batch(
                roots[side], paths, "partial", metas[side]
            ),
            full_hash_fn=lambda side, paths: self._compute_hashes_batch(
                roots[side], paths, "full", metas[side]
            ),
            checksum_algo=self.hash_algo,
        )
        return session, hash_stats

    # ---- High-Level Operations ----

    def analyze(
        self,
        source_a: str,
        source_b: str,
        config: Optional[SyncConfig] = None,
        baseline: Optional[BaselineState] = None,
    ) -> tuple[AnalysisReport, dict[str, int]]:
        started = _utc_now_iso()
        session, hash_stats = self._build_session(
            source_a, source_b, config=config, baseline=baseline
        )
        report = session.analyze()
        if self.store is not None:
            pair_id = self.store.make_pair_id(source_a, source_b)
            self.store.record_run(
                pair_id=pair_id,
                run_type="analyze",
                mode=(config or SyncConfig()).mode.value,
                dry_run=True,
                started_at=started,
                summary={**report.stats, "hash_stats": hash_stats},
            )
        return report, hash_stats

    def plan(
        self,
        source_a: str,
        source_b: str,
        config: Optional[SyncConfig] = None,
        baseline: Optional[BaselineState] = None,
    ) -> tuple[SyncSession, SyncPlan, dict[str, int]]:
        session, hash_stats = self._build_session(
            source_a, source_b, config=config, baseline=baseline
        )
        analysis = session.analyze()
        sync_plan = session.build_plan(analysis)
        return session, sync_plan, hash_stats

    def execute_plan(
        self,
        source_a: str,
        source_b: str,
        plan: SyncPlan,
        session: SyncSession,
        dry_run: bool = False,
        force_bypass_safety: bool = False,
        hash_stats: Optional[dict[str, int]] = None,
        progress_cb: Optional[Callable[[int, int, SyncAction], None]] = None,
    ) -> ExecutionSummary:
        t0 = time.monotonic()
        started = _utc_now_iso()
        roots = {"A": os.path.abspath(source_a), "B": os.path.abspath(source_b)}

        if plan.safety_blocked and not force_bypass_safety:
            return ExecutionSummary(
                plan=plan,
                results=[],
                baseline=session.baseline,
                dry_run=dry_run,
                hash_stats=dict(hash_stats or {}),
                elapsed_sec=time.monotonic() - t0,
            )

        results: list[ActionResult] = []
        succeeded = 0
        failed = 0
        skipped = 0
        bytes_copied = 0
        bytes_moved = 0
        archive_stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        new_cache_rows: dict[str, list[tuple[str, int, int, int, int, Optional[str], Optional[str]]]] = {
            "A": [],
            "B": [],
        }

        total_actions = len(plan.actions)
        for idx, act in enumerate(plan.actions, start=1):
            if progress_cb is not None:
                progress_cb(idx, total_actions, act)

            if act.op in (ActionOp.SKIP, ActionOp.MANUAL_REVIEW):
                skipped += 1
                results.append(ActionResult(action_id=act.action_id, ok=True))
                continue

            if dry_run:
                skipped += 1
                results.append(ActionResult(action_id=act.action_id, ok=True))
                continue

            try:
                res_record = self._execute_single_action(
                    act, roots, archive_stamp, new_cache_rows
                )
                results.append(
                    ActionResult(
                        action_id=act.action_id, ok=True, resulting_record=res_record
                    )
                )
                succeeded += 1
                if act.op == ActionOp.COPY:
                    bytes_copied += act.size
                elif act.op == ActionOp.MOVE and not act.is_temp_step:
                    bytes_moved += act.size
            except Exception as exc:
                failed += 1
                results.append(
                    ActionResult(
                        action_id=act.action_id, ok=False, error=f"{type(exc).__name__}: {exc}"
                    )
                )

        new_baseline = session.baseline
        if not dry_run:
            new_baseline = session.commit_results(plan, results)
            if self.store is not None:
                for side in ("A", "B"):
                    if new_cache_rows[side]:
                        self.store.upsert_stat_cache(
                            roots[side], self.hash_algo, new_cache_rows[side]
                        )
                self.store.save_baseline(roots["A"], roots["B"], new_baseline)
                pair_id = self.store.make_pair_id(roots["A"], roots["B"])
                self.store.record_run(
                    pair_id=pair_id,
                    run_type="sync",
                    mode=plan.mode.value,
                    dry_run=False,
                    started_at=started,
                    summary={
                        "plan_id": plan.plan_id,
                        "succeeded": succeeded,
                        "failed": failed,
                        "skipped": skipped,
                        "bytes_copied": bytes_copied,
                        "bytes_moved": bytes_moved,
                    },
                )

        return ExecutionSummary(
            plan=plan,
            results=results,
            baseline=new_baseline,
            dry_run=dry_run,
            hash_stats=dict(hash_stats or {}),
            succeeded=succeeded,
            failed=failed,
            skipped=skipped,
            bytes_copied=bytes_copied,
            bytes_moved=bytes_moved,
            elapsed_sec=time.monotonic() - t0,
        )

    def _execute_single_action(
        self,
        act: SyncAction,
        roots: Mapping[str, str],
        archive_stamp: str,
        new_cache_rows: dict[str, list[tuple[str, int, int, int, int, Optional[str], Optional[str]]]],
    ) -> Optional[FileRecord]:
        root_target = roots[act.side]

        if act.op == ActionOp.CREATE_DIR:
            assert act.dst_path
            os.makedirs(_join_root_rel(root_target, act.dst_path), exist_ok=True)
            return None

        if act.op in (ActionOp.TEMP_MOVE, ActionOp.MOVE, ActionOp.RENAME_CONFLICT):
            assert act.src_path and act.dst_path
            src_full = _join_root_rel(root_target, act.src_path)
            dst_full = _join_root_rel(root_target, act.dst_path)
            dst_parent = os.path.dirname(dst_full)
            if dst_parent:
                os.makedirs(dst_parent, exist_ok=True)
            atomic_replace_with_retry(src_full, dst_full)
            st = os.stat(dst_full)
            st_dev = int(getattr(st, "st_dev", 0))
            st_ino = int(getattr(st, "st_ino", 0))
            if act.checksum:
                new_cache_rows[act.side].append(
                    (
                        act.dst_path,
                        int(st.st_size),
                        int(st.st_mtime_ns),
                        st_dev,
                        st_ino,
                        None,
                        act.checksum,
                    )
                )
            return FileRecord(
                rel_path=act.dst_path,
                size=int(st.st_size),
                mtime=float(st.st_mtime),
                checksum=act.checksum,
                checksum_algo=self.hash_algo if act.checksum else None,
                file_id=f"{st_dev}:{st_ino}" if st_ino else None,
            )

        if act.op == ActionOp.COPY:
            assert act.source_side and act.src_path and act.dst_path
            src_full = _join_root_rel(roots[act.source_side], act.src_path)
            dst_full = _join_root_rel(root_target, act.dst_path)
            size, digest, final_mtime, file_id = copy_file_atomic_with_hash(
                src_full, dst_full, algo=self.hash_algo, preserve_mtime=act.mtime
            )
            st = os.stat(dst_full)
            st_dev = int(getattr(st, "st_dev", 0))
            st_ino = int(getattr(st, "st_ino", 0))
            new_cache_rows[act.side].append(
                (
                    act.dst_path,
                    size,
                    int(st.st_mtime_ns),
                    st_dev,
                    st_ino,
                    None,
                    digest,
                )
            )
            return FileRecord(
                rel_path=act.dst_path,
                size=size,
                mtime=final_mtime,
                checksum=digest,
                checksum_algo=self.hash_algo,
                file_id=file_id,
            )

        if act.op == ActionOp.RECREATE_LINK:
            assert act.dst_path and act.link_target is not None
            dst_full = _join_root_rel(root_target, act.dst_path)
            dst_parent = os.path.dirname(dst_full)
            if dst_parent:
                os.makedirs(dst_parent, exist_ok=True)
            if os.path.lexists(dst_full):
                os.unlink(dst_full)
            os.symlink(act.link_target, dst_full)
            return FileRecord(
                rel_path=act.dst_path,
                size=0,
                entry_type="symlink",
                link_target=act.link_target,
            )

        if act.op == ActionOp.UPDATE_MTIME:
            assert (act.dst_path or act.src_path) and act.mtime is not None
            p = act.dst_path or act.src_path or ""
            full_p = _join_root_rel(root_target, p)
            os.utime(full_p, (act.mtime, act.mtime))
            return None

        if act.op == ActionOp.DELETE:
            assert act.src_path
            full_p = _join_root_rel(root_target, act.src_path)
            if os.path.lexists(full_p):
                os.unlink(full_p)
            return None

        if act.op == ActionOp.ARCHIVE:
            assert act.src_path
            src_full = _join_root_rel(root_target, act.src_path)
            if os.path.lexists(src_full):
                archive_rel = f".xfm_sync_archive/{archive_stamp}/{act.src_path}"
                dst_full = _join_root_rel(root_target, archive_rel)
                dst_parent = os.path.dirname(dst_full)
                if dst_parent:
                    os.makedirs(dst_parent, exist_ok=True)
                atomic_replace_with_retry(src_full, dst_full)
            return None

        if act.op == ActionOp.REMOVE_DIR:
            assert act.src_path
            full_p = _join_root_rel(root_target, act.src_path)
            if os.path.isdir(full_p):
                try:
                    os.rmdir(full_p)
                except OSError:
                    # Directory may still contain excluded/ignored files; leave safely
                    pass
            return None

        raise ValueError(f"Unsupported ActionOp: {act.op}")

    def sync(
        self,
        source_a: str,
        source_b: str,
        config: Optional[SyncConfig] = None,
        baseline: Optional[BaselineState] = None,
        dry_run: bool = False,
        force_bypass_safety: bool = False,
        progress_cb: Optional[Callable[[int, int, SyncAction], None]] = None,
    ) -> ExecutionSummary:
        session, sync_plan, hash_stats = self.plan(
            source_a, source_b, config=config, baseline=baseline
        )
        return self.execute_plan(
            source_a,
            source_b,
            sync_plan,
            session,
            dry_run=dry_run,
            force_bypass_safety=force_bypass_safety,
            hash_stats=hash_stats,
            progress_cb=progress_cb,
        )


# ---------------------------------------------------------------------------
# CLI Interface
# ---------------------------------------------------------------------------


def _build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m migration.sync_local_adapter",
        description="Customizable file synchronization and cross-location move analysis CLI.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def _add_common(p: argparse.ArgumentParser) -> None:
        p.add_argument("source_a", help="Path to Source A")
        p.add_argument("source_b", help="Path to Source B")
        p.add_argument(
            "--mode",
            choices=[m.value for m in SyncMode],
            default=SyncMode.MIRROR.value,
            help="Synchronization mode (default: mirror)",
        )
        p.add_argument(
            "--origin",
            choices=["A", "B"],
            default="A",
            help="Which source is the authoritative origin (default: A)",
        )
        p.add_argument(
            "--state-db",
            default=None,
            help="Path to SQLite state & hash cache DB (default: none / stateless)",
        )
        p.add_argument(
            "--hash-algo",
            default="auto",
            choices=["auto", "blake2b", "md5", "sha256", "xxh3_128", "blake3"],
            help="Full checksum algorithm (default: auto)",
        )
        p.add_argument(
            "--workers",
            type=int,
            default=4,
            help="Parallel worker threads for on-demand hashing (default: 4)",
        )
        p.add_argument(
            "--skip-analysis",
            action="store_true",
            help="Skip cross-location identical-file analysis (useful in transfer mode)",
        )
        p.add_argument(
            "--move-policy",
            choices=[m.value for m in MovePolicy],
            default=MovePolicy.MATCH_ORIGIN.value,
        )
        p.add_argument(
            "--same-path-compare",
            choices=[m.value for m in SamePathCompareMode],
            default=SamePathCompareMode.CHECKSUM.value,
        )
        p.add_argument(
            "--dest-modified",
            choices=[m.value for m in DestOnlyModifiedPolicy],
            default=None,
            help="Policy when only Target (B) was edited since baseline",
        )
        p.add_argument(
            "--both-modified",
            choices=[m.value for m in BothModifiedPolicy],
            default=BothModifiedPolicy.OVERWRITE_B_WITH_ORIGIN.value,
            help="Policy when both A and B were edited since baseline",
        )
        p.add_argument(
            "--delete-policy",
            choices=[m.value for m in DeletePolicy],
            default=DeletePolicy.PERMANENT.value,
            help="Deletion behavior (default: permanent)",
        )
        p.add_argument(
            "--link-policy",
            choices=[m.value for m in LinkPolicy],
            default=LinkPolicy.SKIP.value,
            help="Symlink/shortcut handling (default: skip)",
        )
        p.add_argument(
            "--max-delete-percent",
            type=float,
            default=None,
            help="Optional safety fuse aborting if deletions exceed this percentage",
        )
        p.add_argument("--include", action="append", default=[], help="Include glob pattern")
        p.add_argument("--exclude", action="append", default=[], help="Exclude glob pattern")
        p.add_argument("--json", action="store_true", help="Output structured JSON")

    p_an = sub.add_parser("analyze", help="Analyze A and B without modifying files")
    _add_common(p_an)

    p_pl = sub.add_parser("plan", help="Analyze and display the planned actions")
    _add_common(p_pl)

    p_sy = sub.add_parser("sync", help="Analyze, plan, and execute synchronization")
    _add_common(p_sy)
    p_sy.add_argument("--dry-run", action="store_true", help="Simulate without touching disk")
    p_sy.add_argument(
        "--force",
        action="store_true",
        help="Bypass deletion safety fuse if triggered",
    )

    p_st = sub.add_parser("status", help="Show saved baseline & recent run history")
    p_st.add_argument("source_a")
    p_st.add_argument("source_b")
    p_st.add_argument("--state-db", required=True)
    p_st.add_argument("--json", action="store_true")

    return parser


def _config_from_args(args: argparse.Namespace) -> SyncConfig:
    return SyncConfig(
        mode=SyncMode(args.mode),
        origin_side=args.origin,
        enable_analysis=not args.skip_analysis,
        move_policy=MovePolicy(args.move_policy),
        same_path_compare=SamePathCompareMode(args.same_path_compare),
        dest_only_modified_policy=(
            DestOnlyModifiedPolicy(args.dest_modified)
            if args.dest_modified is not None
            else None
        ),
        both_modified_policy=BothModifiedPolicy(args.both_modified),
        delete_policy=DeletePolicy(args.delete_policy),
        link_policy=LinkPolicy(args.link_policy),
        max_delete_percent=args.max_delete_percent,
        include_globs=list(args.include or []),
        exclude_globs=list(args.exclude or []),
    )


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_cli_parser()
    args = parser.parse_args(argv)

    if args.command == "status":
        store = LocalSyncStore(args.state_db)
        base = store.load_baseline(args.source_a, args.source_b)
        runs = store.list_runs(args.source_a, args.source_b)
        out = {
            "has_baseline": base is not None,
            "baseline_entries": len(base.entries) if base else 0,
            "last_synced_at": base.synced_at if base else None,
            "recent_runs": runs,
        }
        print(json.dumps(out, indent=2, ensure_ascii=False))
        return 0

    cfg = _config_from_args(args)
    adapter = LocalSyncAdapter(
        state_db_path=args.state_db,
        hash_algo=args.hash_algo,
        hash_workers=args.workers,
    )

    if args.command == "analyze":
        report, hstats = adapter.analyze(args.source_a, args.source_b, config=cfg)
        payload = {"analysis": report.to_dict(), "hash_stats": hstats}
        print(json.dumps(payload, indent=2, ensure_ascii=False))
        return 0

    if args.command == "plan":
        _, sync_plan, hstats = adapter.plan(args.source_a, args.source_b, config=cfg)
        payload = {"plan": sync_plan.to_dict(), "hash_stats": hstats}
        print(json.dumps(payload, indent=2, ensure_ascii=False))
        return 0

    if args.command == "sync":
        summary = adapter.sync(
            args.source_a,
            args.source_b,
            config=cfg,
            dry_run=args.dry_run,
            force_bypass_safety=args.force,
        )
        print(json.dumps(summary.to_dict(), indent=2, ensure_ascii=False))
        if summary.plan.safety_blocked and not args.force:
            return 2
        return 0 if summary.failed == 0 else 1

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
