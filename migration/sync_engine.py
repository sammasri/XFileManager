"""Environment-agnostic file synchronization and analysis core engine.

This module implements the pure (zero-I/O) synchronization, multi-stage content
analysis, unified cross-location move detection, 3-way edit-divergence judgment,
move cycle resolution, and baseline state reconciliation engine.

It never touches the filesystem, Google Drive API, Android storage, or any
network directly. Instead, environment adapters (e.g. local filesystem, Colab,
Google Drive API, Android SAF) feed structured ``SideManifest`` inputs into
``SyncSession`` (or ``SyncEngine``), optionally answer lazy ``HashRequest``
prompts for multi-stage hashing, execute the resulting ordered ``SyncPlan``
actions, and pass ``ActionResult`` records back to ``commit_results`` to obtain
the updated ``BaselineState``.
"""

from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
import fnmatch
import json
import posixpath
import uuid
from typing import Any, Callable, Iterable, Mapping, Optional, Sequence

SCHEMA_VERSION = 1
EMPTY_FILE_CHECKSUM = "__empty__:0"
INTERNAL_DIR_NAMES = frozenset({".xfilemanager", ".xfm_sync_archive"})
INTERNAL_TEMP_PREFIX = ".xfm_sync_tmp_"


# ---------------------------------------------------------------------------
# Enums & Policy Definitions
# ---------------------------------------------------------------------------


class SyncMode(str, Enum):
    """High-level synchronization topology."""

    MIRROR = "mirror"
    TWO_WAY = "two_way"
    TRANSFER = "transfer"


class SamePathCompareMode(str, Enum):
    """Comparison rule for files that already share the exact same path.

    Note: Cross-location identical-file & move analysis is ALWAYS checksum-based
    (accelerated internally by size bucketing -> partial probe -> full checksum).
    Size + mtime is never used to declare cross-location files identical.
    """

    CHECKSUM = "checksum"
    SIZE_AND_MTIME_FAST = "size_and_mtime_fast"


class MovePolicy(str, Enum):
    """How cross-location identical files on Target are handled relative to Origin."""

    MATCH_ORIGIN = "match_origin"
    REPORT_ONLY = "report_only"
    DISABLED = "disabled"


class MoveDirection(str, Enum):
    """Which side moved an identical file relative to BaselineState."""

    SOURCE_MOVED = "source_moved"
    DEST_MOVED = "dest_moved"
    CROSS_LOCATION = "cross_location"


class SourceMovedPolicy(str, Enum):
    """Action when a file was moved to a new location on Origin/Source."""

    MOVE_ON_TARGET = "move_on_target"
    REPORT_AND_DO_NOTHING = "report_and_do_nothing"
    COPY_TO_NEW_KEEP_OLD = "copy_to_new_keep_old"
    ASK = "ask"


class DestMovedPolicy(str, Enum):
    """Action when a file was moved on Target/Destination while Origin kept its path."""

    REPORT_AND_DO_NOTHING = "report_and_do_nothing"
    MOVE_BACK_TO_MATCH_ORIGIN = "move_back_to_match_origin"
    COPY_ORIGIN_KEEP_MOVED = "copy_origin_keep_moved"
    ASK = "ask"


class OriginOnlyModifiedPolicy(str, Enum):
    """Policy when Origin changed since baseline while Target stayed unchanged."""

    OVERWRITE_B = "overwrite_b"
    NEWER_ONLY = "newer_only"
    KEEP_BOTH_RENAME_B = "keep_both_rename_b"
    SKIP_AND_FLAG = "skip_and_flag"
    ASK = "ask"


class DestOnlyModifiedPolicy(str, Enum):
    """Policy when Target (B) was edited since baseline while Origin (A) stayed unchanged."""

    OVERWRITE_B_WITH_ORIGIN = "overwrite_b_with_origin"
    TAKE_B_VERSION = "take_b_version"
    KEEP_BOTH_RENAME_B = "keep_both_rename_b"
    KEEP_BOTH_RENAME_ORIGIN = "keep_both_rename_origin"
    KEEP_B_UNTOUCHED = "keep_b_untouched"
    SKIP_AND_FLAG = "skip_and_flag"
    ASK = "ask"


class BothModifiedPolicy(str, Enum):
    """Policy when both Origin (A) and Target (B) diverged from the prior baseline."""

    OVERWRITE_B_WITH_ORIGIN = "overwrite_b_with_origin"
    KEEP_BOTH_RENAME_B = "keep_both_rename_b"
    KEEP_BOTH_RENAME_ORIGIN = "keep_both_rename_origin"
    KEEP_DEST_ONLY = "keep_dest_only"
    PREFER_NEWER = "prefer_newer"
    PREFER_LARGER = "prefer_larger"
    SKIP_AND_FLAG = "skip_and_flag"
    ASK = "ask"


class InitialCollisionPolicy(str, Enum):
    """Policy when no prior baseline exists and A & B have different content at the same path."""

    OVERWRITE_B_WITH_ORIGIN = "overwrite_b_with_origin"
    KEEP_BOTH_RENAME_B = "keep_both_rename_b"
    KEEP_BOTH_RENAME_ORIGIN = "keep_both_rename_origin"
    KEEP_DEST_ONLY = "keep_dest_only"
    PREFER_NEWER = "prefer_newer"
    PREFER_LARGER = "prefer_larger"
    NEVER_OVERWRITE = "never_overwrite"
    SKIP_AND_FLAG = "skip_and_flag"
    ASK = "ask"


class TwoWayDeletePolicy(str, Enum):
    """How deletions detected since the prior baseline behave in two-way sync."""

    PROPAGATE = "propagate"
    RESTORE_FROM_SURVIVOR = "restore_from_survivor"
    PROPAGATE_ORIGIN_ONLY = "propagate_origin_only"


class DeletePolicy(str, Enum):
    """How deletions are executed. Permanent deletion is the default."""

    PERMANENT = "permanent"
    ARCHIVE = "archive"
    NO_DELETE = "no_delete"


class LinkPolicy(str, Enum):
    """How symlinks / junctions / shortcuts are handled.

    Default never copies symlink/shortcut target contents.
    """

    SKIP = "skip"
    RECREATE_LINK = "recreate_link"
    FOLLOW_CONTENT = "follow_content"


class EditClassification(str, Enum):
    """3-way classification for a path present on both Origin and Target."""

    IDENTICAL = "identical"
    MTIME_ONLY_DIFF = "mtime_only_diff"
    A_ONLY_MODIFIED = "a_only_modified"
    B_ONLY_MODIFIED = "b_only_modified"
    BOTH_MODIFIED = "both_modified"
    NO_BASELINE_DIFFERENT = "no_baseline_different"


class ActionOp(str, Enum):
    """Atomic action operations emitted by the planner for an adapter to execute."""

    CREATE_DIR = "CREATE_DIR"
    TEMP_MOVE = "TEMP_MOVE"
    MOVE = "MOVE"
    RENAME_CONFLICT = "RENAME_CONFLICT"
    COPY = "COPY"
    RECREATE_LINK = "RECREATE_LINK"
    UPDATE_MTIME = "UPDATE_MTIME"
    ARCHIVE = "ARCHIVE"
    DELETE = "DELETE"
    REMOVE_DIR = "REMOVE_DIR"
    SKIP = "SKIP"
    MANUAL_REVIEW = "MANUAL_REVIEW"


# ---------------------------------------------------------------------------
# Path & Utility Helpers
# ---------------------------------------------------------------------------


def normalize_rel_path(rel_path: str) -> str:
    """Normalize a relative path to clean POSIX form without leading/trailing slashes."""
    if not isinstance(rel_path, str):
        raise ValueError(f"rel_path must be a string, got {type(rel_path).__name__}")
    raw = rel_path.replace("\\", "/").strip()
    while raw.startswith("./"):
        raw = raw[2:]
    raw = raw.lstrip("/")
    norm = posixpath.normpath(raw)
    if norm in ("", "."):
        return ""
    if norm == ".." or norm.startswith("../"):
        raise ValueError(f"Relative path escapes root: {rel_path!r}")
    return norm


def canonical_path_key(rel_path: str, case_sensitive: bool) -> str:
    """Return comparison key for a normalized relative path."""
    return rel_path if case_sensitive else rel_path.casefold()


def is_internal_path(rel_path: str) -> bool:
    """Return True if any segment belongs to internal sync/XFileManager directories or temp files."""
    if not rel_path:
        return False
    parts = rel_path.split("/")
    for part in parts:
        if part in INTERNAL_DIR_NAMES or part.startswith(INTERNAL_TEMP_PREFIX):
            return True
    return False


def parent_dir(rel_path: str) -> str:
    """Return POSIX parent directory of a normalized relative path ('' for root)."""
    if "/" not in rel_path:
        return ""
    return rel_path.rsplit("/", 1)[0]


def ancestor_dirs(rel_path: str) -> list[str]:
    """Return all ancestor directories of rel_path from shallowest to deepest."""
    p = parent_dir(rel_path)
    if not p:
        return []
    parts = p.split("/")
    return ["/".join(parts[: i + 1]) for i in range(len(parts))]


def path_depth(rel_path: str) -> int:
    """Return directory depth (0 for top-level entries)."""
    return rel_path.count("/") if rel_path else 0


def split_stem_ext(rel_path: str) -> tuple[str, str, str]:
    """Return (dir_prefix, stem, ext) for a POSIX relative path."""
    directory = parent_dir(rel_path)
    name = rel_path.rsplit("/", 1)[-1]
    if "." in name and not name.startswith("."):
        stem, ext = name.rsplit(".", 1)
        return directory, stem, f".{ext}"
    if name.count(".") >= 2 and name.startswith("."):
        stem, ext = name.rsplit(".", 1)
        return directory, stem, f".{ext}"
    return directory, name, ""


def make_renamed_path(
    rel_path: str,
    pattern: str,
    side_label: str,
    timestamp: str,
    occupied_keys: set[str],
    case_sensitive: bool,
) -> str:
    """Build a collision-free renamed path (for conflicts or B-edited preservation)."""
    directory, stem, ext = split_stem_ext(rel_path)
    base_name = pattern.format(stem=stem, ext=ext, side=side_label, timestamp=timestamp)
    candidate = f"{directory}/{base_name}" if directory else base_name
    key = canonical_path_key(candidate, case_sensitive)
    if key not in occupied_keys:
        occupied_keys.add(key)
        return candidate

    counter = 2
    while True:
        cand_dir, cand_stem, cand_ext = split_stem_ext(candidate)
        numbered = f"{cand_stem} ({counter}){cand_ext}"
        alt = f"{cand_dir}/{numbered}" if cand_dir else numbered
        alt_key = canonical_path_key(alt, case_sensitive)
        if alt_key not in occupied_keys:
            occupied_keys.add(alt_key)
            return alt
        counter += 1


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _utc_compact_ts() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")


def _enum_from_value(enum_cls: type[Enum], value: Any) -> Any:
    if isinstance(value, enum_cls):
        return value
    return enum_cls(value)


def _matches_any_glob(rel_path: str, patterns: Sequence[str]) -> bool:
    name = rel_path.rsplit("/", 1)[-1]
    for pat in patterns:
        if fnmatch.fnmatch(rel_path, pat) or fnmatch.fnmatch(name, pat):
            return True
    return False


# ---------------------------------------------------------------------------
# Data Contracts (Serializable JSON <-> Dataclasses)
# ---------------------------------------------------------------------------


@dataclass(slots=True)
class FileRecord:
    """Environment-neutral descriptor for a single file, directory, or link."""

    rel_path: str
    size: int = 0
    mtime: Optional[float] = None
    checksum: Optional[str] = None
    checksum_algo: Optional[str] = None
    partial_hash: Optional[str] = None
    file_id: Optional[str] = None
    entry_type: str = "file"  # "file" | "dir" | "symlink" | "shortcut"
    link_target: Optional[str] = None
    metadata: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.rel_path = normalize_rel_path(self.rel_path)
        if self.size < 0:
            raise ValueError(f"File size cannot be negative: {self.size}")
        if self.entry_type not in ("file", "dir", "symlink", "shortcut"):
            raise ValueError(f"Unsupported entry_type: {self.entry_type!r}")
        if self.entry_type == "file" and self.size == 0 and self.checksum is None:
            self.checksum = EMPTY_FILE_CHECKSUM

    @property
    def is_file(self) -> bool:
        return self.entry_type == "file"

    @property
    def is_dir(self) -> bool:
        return self.entry_type == "dir"

    @property
    def is_link(self) -> bool:
        return self.entry_type in ("symlink", "shortcut")

    def to_dict(self) -> dict[str, Any]:
        return {
            "rel_path": self.rel_path,
            "size": self.size,
            "mtime": self.mtime,
            "checksum": self.checksum,
            "checksum_algo": self.checksum_algo,
            "partial_hash": self.partial_hash,
            "file_id": self.file_id,
            "entry_type": self.entry_type,
            "link_target": self.link_target,
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "FileRecord":
        return cls(
            rel_path=data["rel_path"],
            size=int(data.get("size", 0) or 0),
            mtime=float(data["mtime"]) if data.get("mtime") is not None else None,
            checksum=data.get("checksum"),
            checksum_algo=data.get("checksum_algo"),
            partial_hash=data.get("partial_hash"),
            file_id=str(data["file_id"]) if data.get("file_id") is not None else None,
            entry_type=str(data.get("entry_type", "file")),
            link_target=data.get("link_target"),
            metadata=dict(data.get("metadata") or {}),
        )


@dataclass(slots=True)
class SideManifest:
    """Complete file manifest for one side (Source A or Source B)."""

    side: str  # "A" or "B"
    root_id: str = ""
    case_sensitive: bool = True
    supports_move: bool = True
    files: list[FileRecord] = field(default_factory=list)

    def __post_init__(self) -> None:
        self.side = self.side.upper()
        if self.side not in ("A", "B"):
            raise ValueError(f"SideManifest.side must be 'A' or 'B', got {self.side!r}")

    def to_dict(self) -> dict[str, Any]:
        return {
            "side": self.side,
            "root_id": self.root_id,
            "case_sensitive": self.case_sensitive,
            "supports_move": self.supports_move,
            "files": [f.to_dict() for f in self.files],
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "SideManifest":
        return cls(
            side=str(data["side"]),
            root_id=str(data.get("root_id", "")),
            case_sensitive=bool(data.get("case_sensitive", True)),
            supports_move=bool(data.get("supports_move", True)),
            files=[FileRecord.from_dict(item) for item in data.get("files", [])],
        )


@dataclass(slots=True)
class BaselineEntry:
    """Persisted state of one synchronized path from the last completed sync."""

    rel_path: str
    size: int
    checksum: Optional[str] = None
    checksum_algo: Optional[str] = None
    partial_hash: Optional[str] = None
    mtime_a: Optional[float] = None
    mtime_b: Optional[float] = None
    file_id_a: Optional[str] = None
    file_id_b: Optional[str] = None
    entry_type: str = "file"
    link_target: Optional[str] = None

    def __post_init__(self) -> None:
        self.rel_path = normalize_rel_path(self.rel_path)

    def to_dict(self) -> dict[str, Any]:
        return {
            "rel_path": self.rel_path,
            "size": self.size,
            "checksum": self.checksum,
            "checksum_algo": self.checksum_algo,
            "partial_hash": self.partial_hash,
            "mtime_a": self.mtime_a,
            "mtime_b": self.mtime_b,
            "file_id_a": self.file_id_a,
            "file_id_b": self.file_id_b,
            "entry_type": self.entry_type,
            "link_target": self.link_target,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "BaselineEntry":
        return cls(
            rel_path=data["rel_path"],
            size=int(data.get("size", 0) or 0),
            checksum=data.get("checksum"),
            checksum_algo=data.get("checksum_algo"),
            partial_hash=data.get("partial_hash"),
            mtime_a=float(data["mtime_a"]) if data.get("mtime_a") is not None else None,
            mtime_b=float(data["mtime_b"]) if data.get("mtime_b") is not None else None,
            file_id_a=data.get("file_id_a"),
            file_id_b=data.get("file_id_b"),
            entry_type=str(data.get("entry_type", "file")),
            link_target=data.get("link_target"),
        )


@dataclass(slots=True)
class BaselineState:
    """Canonical snapshot of the last completed synchronization between A and B."""

    pair_id: str = ""
    origin_side: str = "A"
    checksum_algo: Optional[str] = None
    synced_at: str = field(default_factory=_utc_now_iso)
    schema_version: int = SCHEMA_VERSION
    entries: dict[str, BaselineEntry] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.origin_side = self.origin_side.upper()
        if self.origin_side not in ("A", "B"):
            raise ValueError(f"origin_side must be 'A' or 'B', got {self.origin_side!r}")
        normalized: dict[str, BaselineEntry] = {}
        for path, entry in self.entries.items():
            norm = normalize_rel_path(path)
            entry.rel_path = norm
            normalized[norm] = entry
        self.entries = normalized

    def to_dict(self) -> dict[str, Any]:
        return {
            "pair_id": self.pair_id,
            "origin_side": self.origin_side,
            "checksum_algo": self.checksum_algo,
            "synced_at": self.synced_at,
            "schema_version": self.schema_version,
            "entries": {k: v.to_dict() for k, v in sorted(self.entries.items())},
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "BaselineState":
        raw_entries = data.get("entries") or {}
        entries = {
            k: BaselineEntry.from_dict(v) for k, v in raw_entries.items()
        }
        return cls(
            pair_id=str(data.get("pair_id", "")),
            origin_side=str(data.get("origin_side", "A")),
            checksum_algo=data.get("checksum_algo"),
            synced_at=str(data.get("synced_at") or _utc_now_iso()),
            schema_version=int(data.get("schema_version", SCHEMA_VERSION)),
            entries=entries,
        )

    def to_json(self, indent: Optional[int] = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent, ensure_ascii=False)

    @classmethod
    def from_json(cls, payload: str) -> "BaselineState":
        return cls.from_dict(json.loads(payload))


@dataclass(slots=True)
class SyncConfig:
    """Customizable policy and behavior configuration for analysis and sync."""

    mode: SyncMode = SyncMode.MIRROR
    origin_side: str = "A"
    enable_analysis: bool = True
    track_moves: bool = True
    move_policy: MovePolicy = MovePolicy.MATCH_ORIGIN
    source_moved_policy: Optional[SourceMovedPolicy] = None
    dest_moved_policy: Optional[DestMovedPolicy] = None
    action_overrides: dict[str, str] = field(default_factory=dict)
    same_path_compare: SamePathCompareMode = SamePathCompareMode.CHECKSUM
    mtime_tolerance_sec: float = 2.0
    sync_mtime_when_identical: bool = False

    # Edit & conflict policies
    origin_only_modified_policy: OriginOnlyModifiedPolicy = (
        OriginOnlyModifiedPolicy.OVERWRITE_B
    )
    dest_only_modified_policy: Optional[DestOnlyModifiedPolicy] = None
    both_modified_policy: BothModifiedPolicy = (
        BothModifiedPolicy.OVERWRITE_B_WITH_ORIGIN
    )
    initial_collision_policy: InitialCollisionPolicy = (
        InitialCollisionPolicy.OVERWRITE_B_WITH_ORIGIN
    )
    propagate_conflict_copy_to_origin: bool = True
    rename_loser_on_conflict: bool = False

    # Deletion & safety policies
    two_way_delete_policy: TwoWayDeletePolicy = TwoWayDeletePolicy.PROPAGATE
    delete_policy: DeletePolicy = DeletePolicy.PERMANENT
    archive_before_overwrite: bool = False
    link_policy: LinkPolicy = LinkPolicy.SKIP
    protect_against_empty_overwrite: bool = False
    max_delete_percent: Optional[float] = None
    max_delete_count: Optional[int] = None
    prune_empty_dirs: Optional[bool] = None

    # Naming & filtering
    conflict_name_pattern: str = "{stem}.conflict-{side}-{timestamp}{ext}"
    b_edited_name_pattern: str = "{stem}.b-edited-{timestamp}{ext}"
    include_globs: list[str] = field(default_factory=list)
    exclude_globs: list[str] = field(default_factory=list)
    min_size_bytes: Optional[int] = None
    max_size_bytes: Optional[int] = None
    conflict_timestamp: Optional[str] = None

    def __post_init__(self) -> None:
        self.mode = _enum_from_value(SyncMode, self.mode)
        self.origin_side = self.origin_side.upper()
        if self.origin_side not in ("A", "B"):
            raise ValueError(f"origin_side must be 'A' or 'B', got {self.origin_side!r}")
        self.move_policy = _enum_from_value(MovePolicy, self.move_policy)
        if self.source_moved_policy is not None:
            self.source_moved_policy = _enum_from_value(
                SourceMovedPolicy, self.source_moved_policy
            )
        if self.dest_moved_policy is not None:
            self.dest_moved_policy = _enum_from_value(
                DestMovedPolicy, self.dest_moved_policy
            )
        self.action_overrides = {
            normalize_rel_path(k): str(v).strip().lower()
            for k, v in (self.action_overrides or {}).items()
            if str(k).strip() and str(v).strip()
        }
        self.same_path_compare = _enum_from_value(
            SamePathCompareMode, self.same_path_compare
        )
        self.origin_only_modified_policy = _enum_from_value(
            OriginOnlyModifiedPolicy, self.origin_only_modified_policy
        )
        if self.dest_only_modified_policy is not None:
            self.dest_only_modified_policy = _enum_from_value(
                DestOnlyModifiedPolicy, self.dest_only_modified_policy
            )
        self.both_modified_policy = _enum_from_value(
            BothModifiedPolicy, self.both_modified_policy
        )
        self.initial_collision_policy = _enum_from_value(
            InitialCollisionPolicy, self.initial_collision_policy
        )
        self.two_way_delete_policy = _enum_from_value(
            TwoWayDeletePolicy, self.two_way_delete_policy
        )
        self.delete_policy = _enum_from_value(DeletePolicy, self.delete_policy)
        self.link_policy = _enum_from_value(LinkPolicy, self.link_policy)
        if self.mtime_tolerance_sec < 0:
            raise ValueError("mtime_tolerance_sec must be >= 0")

    @property
    def target_side(self) -> str:
        return "B" if self.origin_side == "A" else "A"

    @property
    def effective_analysis_enabled(self) -> bool:
        """Analysis is ON by default; in TRANSFER mode the user may explicitly skip it."""
        if not self.enable_analysis:
            if self.mode == SyncMode.TRANSFER:
                return False
            return False
        return True

    @property
    def effective_move_tracking(self) -> bool:
        return (
            self.effective_analysis_enabled
            and self.track_moves
            and self.move_policy != MovePolicy.DISABLED
        )

    @property
    def effective_source_moved_policy(self) -> SourceMovedPolicy:
        if self.source_moved_policy is not None:
            return self.source_moved_policy
        if self.move_policy == MovePolicy.REPORT_ONLY:
            return SourceMovedPolicy.COPY_TO_NEW_KEEP_OLD
        return SourceMovedPolicy.MOVE_ON_TARGET

    @property
    def effective_dest_moved_policy(self) -> DestMovedPolicy:
        if self.dest_moved_policy is not None:
            return self.dest_moved_policy
        if self.move_policy == MovePolicy.REPORT_ONLY:
            return DestMovedPolicy.COPY_ORIGIN_KEEP_MOVED
        return DestMovedPolicy.MOVE_BACK_TO_MATCH_ORIGIN

    @property
    def effective_dest_only_modified_policy(self) -> DestOnlyModifiedPolicy:
        if self.dest_only_modified_policy is not None:
            return self.dest_only_modified_policy
        if self.mode == SyncMode.TWO_WAY:
            return DestOnlyModifiedPolicy.TAKE_B_VERSION
        # Both MIRROR and TRANSFER default to overwrite_b_with_origin
        return DestOnlyModifiedPolicy.OVERWRITE_B_WITH_ORIGIN

    @property
    def effective_prune_empty_dirs(self) -> bool:
        if self.prune_empty_dirs is not None:
            return self.prune_empty_dirs
        return self.mode != SyncMode.TRANSFER

    def to_dict(self) -> dict[str, Any]:
        return {
            "mode": self.mode.value,
            "origin_side": self.origin_side,
            "enable_analysis": self.enable_analysis,
            "track_moves": self.track_moves,
            "move_policy": self.move_policy.value,
            "source_moved_policy": (
                self.source_moved_policy.value
                if self.source_moved_policy is not None
                else None
            ),
            "dest_moved_policy": (
                self.dest_moved_policy.value
                if self.dest_moved_policy is not None
                else None
            ),
            "action_overrides": dict(self.action_overrides),
            "same_path_compare": self.same_path_compare.value,
            "mtime_tolerance_sec": self.mtime_tolerance_sec,
            "sync_mtime_when_identical": self.sync_mtime_when_identical,
            "origin_only_modified_policy": self.origin_only_modified_policy.value,
            "dest_only_modified_policy": (
                self.dest_only_modified_policy.value
                if self.dest_only_modified_policy is not None
                else None
            ),
            "both_modified_policy": self.both_modified_policy.value,
            "initial_collision_policy": self.initial_collision_policy.value,
            "propagate_conflict_copy_to_origin": self.propagate_conflict_copy_to_origin,
            "rename_loser_on_conflict": self.rename_loser_on_conflict,
            "two_way_delete_policy": self.two_way_delete_policy.value,
            "delete_policy": self.delete_policy.value,
            "archive_before_overwrite": self.archive_before_overwrite,
            "link_policy": self.link_policy.value,
            "protect_against_empty_overwrite": self.protect_against_empty_overwrite,
            "max_delete_percent": self.max_delete_percent,
            "max_delete_count": self.max_delete_count,
            "prune_empty_dirs": self.prune_empty_dirs,
            "conflict_name_pattern": self.conflict_name_pattern,
            "b_edited_name_pattern": self.b_edited_name_pattern,
            "include_globs": list(self.include_globs),
            "exclude_globs": list(self.exclude_globs),
            "min_size_bytes": self.min_size_bytes,
            "max_size_bytes": self.max_size_bytes,
            "conflict_timestamp": self.conflict_timestamp,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "SyncConfig":
        return cls(**dict(data))


@dataclass(slots=True)
class HashRequest:
    """Minimal set of file paths the environment adapter needs to hash next."""

    stage: str  # "partial" or "full"
    needed_a: list[str] = field(default_factory=list)
    needed_b: list[str] = field(default_factory=list)
    reason_counts: dict[str, int] = field(default_factory=dict)

    @property
    def is_empty(self) -> bool:
        return not self.needed_a and not self.needed_b

    @property
    def total_needed(self) -> int:
        return len(self.needed_a) + len(self.needed_b)

    def to_dict(self) -> dict[str, Any]:
        return {
            "stage": self.stage,
            "needed_a": list(self.needed_a),
            "needed_b": list(self.needed_b),
            "reason_counts": dict(self.reason_counts),
        }


@dataclass(slots=True)
class DetectedMove:
    """Direction-classified cross-location identical-file match."""

    direction: MoveDirection
    origin_path: str
    target_path: str
    from_path: str
    to_path: str
    size: int
    checksum: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "direction": self.direction.value,
            "origin_path": self.origin_path,
            "target_path": self.target_path,
            "from_path": self.from_path,
            "to_path": self.to_path,
            "size": self.size,
            "checksum": self.checksum,
        }


@dataclass(slots=True)
class IdenticalCluster:
    """Group of byte-identical files sharing (size, checksum) across Origin and Target."""

    size: int
    checksum: str
    origin_paths: list[str] = field(default_factory=list)
    target_paths: list[str] = field(default_factory=list)
    in_place_paths: list[str] = field(default_factory=list)
    suggested_moves: list[tuple[str, str]] = field(default_factory=list)  # (target_src, origin_dst)

    def to_dict(self) -> dict[str, Any]:
        return {
            "size": self.size,
            "checksum": self.checksum,
            "origin_paths": list(self.origin_paths),
            "target_paths": list(self.target_paths),
            "in_place_paths": list(self.in_place_paths),
            "suggested_moves": [
                {"src_on_target": s, "dst_from_origin": d}
                for s, d in self.suggested_moves
            ],
        }


@dataclass(slots=True)
class ModifiedEntry:
    """Same-path divergence entry between Origin and Target."""

    rel_path: str
    classification: EditClassification
    origin_size: int
    target_size: int
    origin_mtime: Optional[float]
    target_mtime: Optional[float]
    origin_checksum: Optional[str]
    target_checksum: Optional[str]
    baseline_checksum: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "rel_path": self.rel_path,
            "classification": self.classification.value,
            "origin_size": self.origin_size,
            "target_size": self.target_size,
            "origin_mtime": self.origin_mtime,
            "target_mtime": self.target_mtime,
            "origin_checksum": self.origin_checksum,
            "target_checksum": self.target_checksum,
            "baseline_checksum": self.baseline_checksum,
        }


@dataclass(slots=True)
class Anomaly:
    """Non-fatal issue detected during manifest analysis (e.g., case collision)."""

    kind: str
    side: str
    rel_path: str
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "side": self.side,
            "rel_path": self.rel_path,
            "detail": self.detail,
        }


@dataclass(slots=True)
class AnalysisReport:
    """Complete read-only analysis of Origin vs Target prior to planning."""

    origin_side: str
    target_side: str
    analysis_enabled: bool
    identical_in_place: list[str] = field(default_factory=list)
    mtime_only_diff: list[str] = field(default_factory=list)
    cross_location_clusters: list[IdenticalCluster] = field(default_factory=list)
    detected_moves: list[DetectedMove] = field(default_factory=list)
    internal_duplicates_origin: list[list[str]] = field(default_factory=list)
    internal_duplicates_target: list[list[str]] = field(default_factory=list)
    modified_same_path: list[ModifiedEntry] = field(default_factory=list)
    only_on_origin: list[str] = field(default_factory=list)
    only_on_target: list[str] = field(default_factory=list)
    anomalies: list[Anomaly] = field(default_factory=list)
    stats: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "origin_side": self.origin_side,
            "target_side": self.target_side,
            "analysis_enabled": self.analysis_enabled,
            "identical_in_place": list(self.identical_in_place),
            "mtime_only_diff": list(self.mtime_only_diff),
            "cross_location_clusters": [c.to_dict() for c in self.cross_location_clusters],
            "detected_moves": [m.to_dict() for m in self.detected_moves],
            "internal_duplicates_origin": [list(g) for g in self.internal_duplicates_origin],
            "internal_duplicates_target": [list(g) for g in self.internal_duplicates_target],
            "modified_same_path": [m.to_dict() for m in self.modified_same_path],
            "only_on_origin": list(self.only_on_origin),
            "only_on_target": list(self.only_on_target),
            "anomalies": [a.to_dict() for a in self.anomalies],
            "stats": dict(self.stats),
        }


@dataclass(slots=True)
class SyncAction:
    """Single atomic, ordered instruction for an environment adapter to execute."""

    action_id: str
    seq: int
    op: ActionOp
    side: str  # Side being modified ("A" or "B")
    src_path: Optional[str] = None
    dst_path: Optional[str] = None
    source_side: Optional[str] = None  # For COPY / RECREATE_LINK ("A" or "B")
    size: int = 0
    checksum: Optional[str] = None
    mtime: Optional[float] = None
    link_target: Optional[str] = None
    reason: str = ""
    is_temp_step: bool = False
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "action_id": self.action_id,
            "seq": self.seq,
            "op": self.op.value,
            "side": self.side,
            "src_path": self.src_path,
            "dst_path": self.dst_path,
            "source_side": self.source_side,
            "size": self.size,
            "checksum": self.checksum,
            "mtime": self.mtime,
            "link_target": self.link_target,
            "reason": self.reason,
            "is_temp_step": self.is_temp_step,
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "SyncAction":
        return cls(
            action_id=str(data["action_id"]),
            seq=int(data["seq"]),
            op=_enum_from_value(ActionOp, data["op"]),
            side=str(data["side"]),
            src_path=data.get("src_path"),
            dst_path=data.get("dst_path"),
            source_side=data.get("source_side"),
            size=int(data.get("size", 0) or 0),
            checksum=data.get("checksum"),
            mtime=float(data["mtime"]) if data.get("mtime") is not None else None,
            link_target=data.get("link_target"),
            reason=str(data.get("reason", "")),
            is_temp_step=bool(data.get("is_temp_step", False)),
            metadata=dict(data.get("metadata") or {}),
        )


@dataclass(slots=True)
class SyncPlan:
    """Ordered, cycle-resolved execution blueprint produced by the core engine."""

    plan_id: str
    mode: SyncMode
    origin_side: str
    target_side: str
    created_at: str
    config: SyncConfig
    analysis: AnalysisReport
    actions: list[SyncAction] = field(default_factory=list)
    safety_blocked: bool = False
    safety_warnings: list[str] = field(default_factory=list)
    summary: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "plan_id": self.plan_id,
            "mode": self.mode.value,
            "origin_side": self.origin_side,
            "target_side": self.target_side,
            "created_at": self.created_at,
            "config": self.config.to_dict(),
            "analysis": self.analysis.to_dict(),
            "actions": [a.to_dict() for a in self.actions],
            "safety_blocked": self.safety_blocked,
            "safety_warnings": list(self.safety_warnings),
            "summary": dict(self.summary),
        }

    def to_json(self, indent: Optional[int] = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent, ensure_ascii=False)


@dataclass(slots=True)
class ActionResult:
    """Outcome reported by an environment adapter after executing one SyncAction."""

    action_id: str
    ok: bool
    error: str = ""
    resulting_record: Optional[FileRecord] = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "action_id": self.action_id,
            "ok": self.ok,
            "error": self.error,
            "resulting_record": (
                self.resulting_record.to_dict()
                if self.resulting_record is not None
                else None
            ),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "ActionResult":
        rr = data.get("resulting_record")
        return cls(
            action_id=str(data["action_id"]),
            ok=bool(data["ok"]),
            error=str(data.get("error", "")),
            resulting_record=FileRecord.from_dict(rr) if rr else None,
        )


# ---------------------------------------------------------------------------
# Path Affinity & Move Cycle Resolution Algorithms
# ---------------------------------------------------------------------------


def _common_dir_depth(path1: str, path2: str) -> int:
    """Count shared leading directory segments between two POSIX relative paths."""
    d1 = parent_dir(path1)
    d2 = parent_dir(path2)
    if not d1 or not d2:
        return 0
    p1 = d1.split("/")
    p2 = d2.split("/")
    shared = 0
    for seg1, seg2 in zip(p1, p2):
        if seg1.casefold() == seg2.casefold():
            shared += 1
        else:
            break
    return shared


def _path_affinity_score(
    target_rec: FileRecord,
    origin_rec: FileRecord,
    baseline_by_path: Mapping[str, BaselineEntry],
    origin_side: str,
) -> tuple[int, int, int, int, str, str]:
    """Higher tuple = stronger match between a target candidate and an origin destination.

    Priority:
      1. Exact same file_id recorded in baseline for origin_rec.rel_path
      2. Exact same basename (case-sensitive, then case-insensitive)
      3. Deepest shared parent directory prefix
      4. Deterministic lexicographic tie-breaker (inverted via final sort)
    """
    same_baseline_id = 0
    base_o = baseline_by_path.get(origin_rec.rel_path)
    if base_o is not None and target_rec.file_id:
        expected_target_id = base_o.file_id_b if origin_side == "A" else base_o.file_id_a
        if expected_target_id and expected_target_id == target_rec.file_id:
            same_baseline_id = 1
    base_t = baseline_by_path.get(target_rec.rel_path)
    if not same_baseline_id and base_t is not None and origin_rec.file_id:
        expected_origin_id = base_t.file_id_a if origin_side == "A" else base_t.file_id_b
        if expected_origin_id and expected_origin_id == origin_rec.file_id:
            same_baseline_id = 1

    name_t = target_rec.rel_path.rsplit("/", 1)[-1]
    name_o = origin_rec.rel_path.rsplit("/", 1)[-1]
    exact_name = 1 if name_t == name_o else 0
    fold_name = 1 if name_t.casefold() == name_o.casefold() else 0
    shared_dirs = _common_dir_depth(target_rec.rel_path, origin_rec.rel_path)
    return (
        same_baseline_id,
        exact_name,
        fold_name,
        shared_dirs,
        target_rec.rel_path,
        origin_rec.rel_path,
    )


def match_cluster_moves(
    origin_unmatched: Sequence[FileRecord],
    target_unmatched: Sequence[FileRecord],
    baseline_by_path: Mapping[str, BaselineEntry],
    origin_side: str,
) -> list[tuple[FileRecord, FileRecord]]:
    """Deterministically pair unmatched Target twins with Origin destinations.

    Uses greedy maximum-affinity matching (O(k^2 log k) per identical-content
    cluster, where k is typically 1-5) so the most natural twin moves to the
    best matching destination.
    """
    if not origin_unmatched or not target_unmatched:
        return []

    scored: list[tuple[tuple[int, int, int, int], str, str, FileRecord, FileRecord]] = []
    for t_rec in target_unmatched:
        for o_rec in origin_unmatched:
            s0, s1, s2, s3, t_path, o_path = _path_affinity_score(
                t_rec, o_rec, baseline_by_path, origin_side
            )
            scored.append(((-s0, -s1, -s2, -s3), o_path, t_path, t_rec, o_rec))

    scored.sort(key=lambda item: (item[0], item[1], item[2]))

    used_target: set[str] = set()
    used_origin: set[str] = set()
    pairs: list[tuple[FileRecord, FileRecord]] = []
    for _, o_path, t_path, t_rec, o_rec in scored:
        if t_path in used_target or o_path in used_origin:
            continue
        used_target.add(t_path)
        used_origin.add(o_path)
        pairs.append((t_rec, o_rec))
        if len(used_target) == len(target_unmatched) or len(used_origin) == len(origin_unmatched):
            break
    return pairs


def resolve_move_sequence(
    moves: Sequence[tuple[str, str, int, Optional[str], Optional[float], str]],
    case_sensitive: bool,
    existing_keys: Optional[set[str]] = None,
) -> list[tuple[str, str, int, Optional[str], Optional[float], str, bool]]:
    """Order moves safely on one side, breaking swap/ring cycles and case-only renames.

    Input tuples:  (src_path, dst_path, size, checksum, mtime, reason)
    Output tuples: (src_path, dst_path, size, checksum, mtime, reason, is_temp_step)

    Guarantees:
      - No move overwrites the source of another pending move.
      - Swap cycles (a <-> b) and arbitrary rings (a -> b -> c -> a) are broken
        via a sibling ``.xfm_sync_tmp_<n>`` temporary step.
      - Case-only renames on case-insensitive filesystems (``Foo -> foo``) are
        automatically split into two steps (``Foo -> .xfm_sync_tmp_<n> -> foo``).
    """
    if not moves:
        return []

    occupied = set(existing_keys or set())
    for src, dst, *_ in moves:
        occupied.add(canonical_path_key(src, case_sensitive))
        occupied.add(canonical_path_key(dst, case_sensitive))

    temp_counter = 0

    def _alloc_temp(near_path: str) -> str:
        nonlocal temp_counter
        d = parent_dir(near_path)
        while True:
            temp_counter += 1
            name = f"{INTERNAL_TEMP_PREFIX}{temp_counter:04d}"
            cand = f"{d}/{name}" if d else name
            key = canonical_path_key(cand, case_sensitive)
            if key not in occupied:
                occupied.add(key)
                return cand

    # Represent each active move node: key = canonical(src)
    # node dict: src, dst, size, checksum, mtime, reason
    active: dict[str, dict[str, Any]] = {}
    ordered_steps: list[tuple[str, str, int, Optional[str], Optional[float], str, bool]] = []
    post_temp_finishes: list[tuple[str, str, int, Optional[str], Optional[float], str, bool]] = []

    for src, dst, size, checksum, mtime, reason in moves:
        src_k = canonical_path_key(src, case_sensitive)
        dst_k = canonical_path_key(dst, case_sensitive)
        if src == dst:
            continue
        # Case-only rename on a case-insensitive side
        if src_k == dst_k and not case_sensitive:
            tmp = _alloc_temp(src)
            ordered_steps.append(
                (src, tmp, size, checksum, mtime, f"{reason} (case-only step 1)", True)
            )
            post_temp_finishes.append(
                (tmp, dst, size, checksum, mtime, f"{reason} (case-only step 2)", False)
            )
            continue
        active[src_k] = {
            "src": src,
            "dst": dst,
            "dst_k": dst_k,
            "size": size,
            "checksum": checksum,
            "mtime": mtime,
            "reason": reason,
        }

    # Iteratively execute moves whose destination is NOT currently occupied by another
    # pending move's source (reverse topological peel). Whenever only cycles remain,
    # break one cycle via a sibling TEMP_MOVE and continue peeling.
    while active:
        # Ready moves: dst_k is not an active source key
        ready_keys = sorted(
            k for k, node in active.items() if node["dst_k"] not in active
        )
        if ready_keys:
            for k in ready_keys:
                node = active.pop(k)
                ordered_steps.append(
                    (
                        node["src"],
                        node["dst"],
                        node["size"],
                        node["checksum"],
                        node["mtime"],
                        node["reason"],
                        False,
                    )
                )
            continue

        # No ready moves remain -> every remaining component has a cycle.
        # Pick the lexicographically smallest key to break deterministically.
        break_k = min(active.keys())
        node = active.pop(break_k)
        tmp = _alloc_temp(node["src"])
        ordered_steps.append(
            (
                node["src"],
                tmp,
                node["size"],
                node["checksum"],
                node["mtime"],
                f"{node['reason']} (cycle-break temp)",
                True,
            )
        )
        # Re-insert final leg from tmp -> original dst. Since tmp is not anyone's
        # dst, once original dst is vacated by the rest of the cycle, this leg
        # will peel cleanly!
        tmp_k = canonical_path_key(tmp, case_sensitive)
        active[tmp_k] = {
            "src": tmp,
            "dst": node["dst"],
            "dst_k": node["dst_k"],
            "size": node["size"],
            "checksum": node["checksum"],
            "mtime": node["mtime"],
            "reason": f"{node['reason']} (cycle-break finish)",
        }

    ordered_steps.extend(post_temp_finishes)
    return ordered_steps


# ---------------------------------------------------------------------------
# Pure Synchronization & Analysis Session
# ---------------------------------------------------------------------------


class SyncSession:
    """Stateful, zero-I/O analysis and planning session for a pair of manifests.

    Supports both:
      1. **Multi-step lazy hashing** (caller loops ``next_hash_request()`` ->
         ``provide_hashes()`` until empty), ideal for cross-platform/Android/RPC
         or large local trees where only candidate files should be hashed.
      2. **Single-pass execution** when manifests already contain full checksums
         (e.g. Google Drive ``md5Checksum`` or cached local manifests).
    """

    def __init__(
        self,
        manifest_a: SideManifest,
        manifest_b: SideManifest,
        config: Optional[SyncConfig] = None,
        baseline: Optional[BaselineState] = None,
    ) -> None:
        if manifest_a.side != "A" or manifest_b.side != "B":
            raise ValueError("manifest_a must have side='A' and manifest_b must have side='B'")
        self.config = config or SyncConfig()
        self.baseline = baseline
        self._manifests: dict[str, SideManifest] = {"A": manifest_a, "B": manifest_b}

        self.origin_side = self.config.origin_side
        self.target_side = self.config.target_side
        self.origin_manifest = self._manifests[self.origin_side]
        self.target_manifest = self._manifests[self.target_side]

        # Filtered, indexed entries per side
        self._anomalies: list[Anomaly] = []
        self._origin_files: dict[str, FileRecord] = {}
        self._target_files: dict[str, FileRecord] = {}
        self._origin_dirs: set[str] = set()
        self._target_dirs: set[str] = set()
        self._origin_links: dict[str, FileRecord] = {}
        self._target_links: dict[str, FileRecord] = {}

        # Canonical-key lookup maps (important for case-insensitive sides)
        self._origin_canon_to_path: dict[str, str] = {}
        self._target_canon_to_path: dict[str, str] = {}
        self._case_collision_blocked_origin_paths: set[str] = set()

        self._index_manifests()

        # Lazy hashing stage tracker: "init" -> "partial_done" -> "ready"
        self._partial_requested: set[tuple[str, str]] = set()
        self._full_requested: set[tuple[str, str]] = set()
        self._last_analysis: Optional[AnalysisReport] = None

    # ---- Indexing & Filtering ----

    def _passes_filters(self, rec: FileRecord) -> bool:
        if not rec.rel_path or is_internal_path(rec.rel_path):
            return False
        if rec.is_dir:
            return True
        if self.config.exclude_globs and _matches_any_glob(
            rec.rel_path, self.config.exclude_globs
        ):
            return False
        if self.config.include_globs and not _matches_any_glob(
            rec.rel_path, self.config.include_globs
        ):
            return False
        if rec.is_file:
            if self.config.min_size_bytes is not None and rec.size < self.config.min_size_bytes:
                return False
            if self.config.max_size_bytes is not None and rec.size > self.config.max_size_bytes:
                return False
        return True

    def _index_manifests(self) -> None:
        self._index_one_side(
            self.origin_manifest,
            self._origin_files,
            self._origin_dirs,
            self._origin_links,
            self._origin_canon_to_path,
        )
        self._index_one_side(
            self.target_manifest,
            self._target_files,
            self._target_dirs,
            self._target_links,
            self._target_canon_to_path,
        )

        # Detect cross-side case collisions when Origin is case-sensitive and Target is not
        if self.origin_manifest.case_sensitive and not self.target_manifest.case_sensitive:
            folded: dict[str, list[str]] = defaultdict(list)
            for p in sorted(self._origin_files.keys()):
                folded[p.casefold()].append(p)
            for p in sorted(self._origin_links.keys()):
                folded[p.casefold()].append(p)
            for _, paths in sorted(folded.items()):
                if len(paths) > 1:
                    # Keep first lexicographically; flag subsequent collisions
                    keeper = paths[0]
                    for colliding in paths[1:]:
                        self._case_collision_blocked_origin_paths.add(colliding)
                        self._anomalies.append(
                            Anomaly(
                                kind="case_collision",
                                side=self.origin_side,
                                rel_path=colliding,
                                detail=(
                                    f"Case-insensitive collision on side {self.target_side} "
                                    f"with {keeper!r}."
                                ),
                            )
                        )

    def _index_one_side(
        self,
        manifest: SideManifest,
        files_out: dict[str, FileRecord],
        dirs_out: set[str],
        links_out: dict[str, FileRecord],
        canon_out: dict[str, str],
    ) -> None:
        for rec in manifest.files:
            if not self._passes_filters(rec):
                continue
            if rec.is_dir:
                dirs_out.add(rec.rel_path)
                for anc in ancestor_dirs(rec.rel_path):
                    dirs_out.add(anc)
                continue
            if rec.is_link:
                if self.config.link_policy == LinkPolicy.SKIP:
                    continue
                if self.config.link_policy == LinkPolicy.RECREATE_LINK:
                    links_out[rec.rel_path] = rec
                    for anc in ancestor_dirs(rec.rel_path):
                        dirs_out.add(anc)
                    canon_out[canonical_path_key(rec.rel_path, manifest.case_sensitive)] = (
                        rec.rel_path
                    )
                    continue
                # FOLLOW_CONTENT treats links whose content was resolved as regular files
            key = canonical_path_key(rec.rel_path, manifest.case_sensitive)
            if key in canon_out and canon_out[key] != rec.rel_path:
                self._anomalies.append(
                    Anomaly(
                        kind="duplicate_manifest_path",
                        side=manifest.side,
                        rel_path=rec.rel_path,
                        detail=f"Collides with existing manifest path {canon_out[key]!r}.",
                    )
                )
                continue
            canon_out[key] = rec.rel_path
            files_out[rec.rel_path] = rec
            for anc in ancestor_dirs(rec.rel_path):
                dirs_out.add(anc)

    # ---- Helper: Lookup & Matching ----

    def _pair_case_sensitive(self) -> bool:
        return self.origin_manifest.case_sensitive and self.target_manifest.case_sensitive

    def _mtimes_within_tolerance(
        self, m1: Optional[float], m2: Optional[float]
    ) -> bool:
        if m1 is None or m2 is None:
            return False
        return abs(m1 - m2) <= self.config.mtime_tolerance_sec

    def _can_fast_skip_same_path(self, o_rec: FileRecord, t_rec: FileRecord) -> bool:
        if self.config.same_path_compare != SamePathCompareMode.SIZE_AND_MTIME_FAST:
            return False
        return o_rec.size == t_rec.size and self._mtimes_within_tolerance(
            o_rec.mtime, t_rec.mtime
        )

    def _get_baseline_entry(self, rel_path: str) -> Optional[BaselineEntry]:
        if self.baseline is None:
            return None
        return self.baseline.entries.get(rel_path)

    def _all_records_for_side(self, side: str) -> dict[str, FileRecord]:
        return self._origin_files if side == self.origin_side else self._target_files

    def _record_pair_paths(self) -> tuple[list[tuple[str, str]], list[str], list[str]]:
        """Align Origin and Target files by path (respecting case-insensitivity if either side is CI).

        Returns:
          - shared_pairs: list of (origin_path, target_path) that refer to the same logical path
          - only_origin:  list of origin_path not present on target
          - only_target:  list of target_path not present on origin
        """
        pair_cs = self._pair_case_sensitive()
        if pair_cs:
            o_set = set(self._origin_files.keys())
            t_set = set(self._target_files.keys())
            shared = [(p, p) for p in sorted(o_set & t_set)]
            only_o = sorted(o_set - t_set)
            only_t = sorted(t_set - o_set)
            return shared, only_o, only_t

        t_by_fold: dict[str, str] = {}
        for tp in sorted(self._target_files.keys()):
            t_by_fold.setdefault(tp.casefold(), tp)

        shared_pairs: list[tuple[str, str]] = []
        matched_t: set[str] = set()
        only_o: list[str] = []
        for op in sorted(self._origin_files.keys()):
            if op in self._case_collision_blocked_origin_paths:
                continue
            tp = t_by_fold.get(op.casefold())
            if tp is not None and tp not in matched_t:
                shared_pairs.append((op, tp))
                matched_t.add(tp)
            else:
                only_o.append(op)
        only_t = sorted(tp for tp in self._target_files.keys() if tp not in matched_t)
        return shared_pairs, only_o, only_t

    # ---- Lazy Multi-Stage Hashing Protocol ----

    def next_hash_request(self) -> HashRequest:
        """Compute the minimal next set of files needing partial or full hashes.

        Call in a loop:
            while True:
                req = session.next_hash_request()
                if req.is_empty:
                    break
                ...compute requested hashes in environment adapter...
                session.provide_hashes(stage=req.stage, hashes_a=..., hashes_b=...)

        Stage 2 ('partial') runs first for multi-file size buckets; Stage 3
        ('full') runs only for partial-hash survivors and baseline-size matches.
        Files with pre-populated checksums (e.g. Drive md5Checksum) are skipped.
        """
        partial_needed: dict[str, set[str]] = {"A": set(), "B": set()}
        full_needed: dict[str, set[str]] = {"A": set(), "B": set()}
        reasons: dict[str, int] = defaultdict(int)

        shared_pairs, _, _ = self._record_pair_paths()

        # 1. Cross-location & duplicate size bucketing (when analysis is enabled)
        if self.config.effective_analysis_enabled:
            size_buckets: dict[int, list[tuple[str, FileRecord]]] = defaultdict(list)
            for p, rec in self._origin_files.items():
                if rec.size > 0 and p not in self._case_collision_blocked_origin_paths:
                    size_buckets[rec.size].append((self.origin_side, rec))
            for p, rec in self._target_files.items():
                if rec.size > 0:
                    size_buckets[rec.size].append((self.target_side, rec))

            for size, items in size_buckets.items():
                if len(items) < 2:
                    continue
                # Check if any file in this bucket needs a partial hash first
                bucket_needs_partial = []
                for side, rec in items:
                    if rec.checksum is None and rec.partial_hash is None:
                        if (side, rec.rel_path) not in self._partial_requested:
                            bucket_needs_partial.append((side, rec.rel_path))
                if bucket_needs_partial:
                    for side, path in bucket_needs_partial:
                        partial_needed[side].add(path)
                        reasons["size_bucket_partial"] += 1
                    continue

                # All files in bucket have either checksum or partial_hash.
                # Group by partial_hash (files that already have checksum without
                # partial_hash are placed into full-hash verification if another
                # file in the same size bucket lacks checksum or matches).
                by_partial: dict[str, list[tuple[str, FileRecord]]] = defaultdict(list)
                checksum_only: list[tuple[str, FileRecord]] = []
                for side, rec in items:
                    if rec.partial_hash is not None:
                        by_partial[rec.partial_hash].append((side, rec))
                    else:
                        checksum_only.append((side, rec))

                for _, sub in by_partial.items():
                    if len(sub) >= 2 or checksum_only:
                        for side, rec in sub:
                            if rec.checksum is None and (side, rec.rel_path) not in self._full_requested:
                                full_needed[side].add(rec.rel_path)
                                reasons["partial_survivor_full"] += 1

        # 2. Same-path comparison & 3-way baseline check
        for op, tp in shared_pairs:
            o_rec = self._origin_files[op]
            t_rec = self._target_files[tp]
            if self._can_fast_skip_same_path(o_rec, t_rec):
                continue

            base = self._get_baseline_entry(op)

            # If sizes match and > 0, check partial first if both lack checksum
            if o_rec.size == t_rec.size and o_rec.size > 0:
                if (
                    o_rec.checksum is None
                    and t_rec.checksum is None
                    and (o_rec.partial_hash is None or t_rec.partial_hash is None)
                    and (self.origin_side, op) not in self._partial_requested
                    and (self.target_side, tp) not in self._partial_requested
                ):
                    if o_rec.partial_hash is None:
                        partial_needed[self.origin_side].add(op)
                        reasons["same_path_partial"] += 1
                    if t_rec.partial_hash is None:
                        partial_needed[self.target_side].add(tp)
                        reasons["same_path_partial"] += 1
                    continue

                # If partial hashes match (or one already has checksum), need full checksums
                # to confirm identity or compare against baseline.
                partials_differ = (
                    o_rec.partial_hash is not None
                    and t_rec.partial_hash is not None
                    and o_rec.partial_hash != t_rec.partial_hash
                )
                if not partials_differ:
                    if o_rec.checksum is None and (self.origin_side, op) not in self._full_requested:
                        full_needed[self.origin_side].add(op)
                        reasons["same_path_full"] += 1
                    if t_rec.checksum is None and (self.target_side, tp) not in self._full_requested:
                        full_needed[self.target_side].add(tp)
                        reasons["same_path_full"] += 1

            # Baseline 3-way disambiguation: if a side's size matches baseline.size,
            # we need its full checksum to tell whether that side stayed equal to H0!
            if base is not None and base.checksum is not None:
                if (
                    o_rec.size == base.size
                    and o_rec.size > 0
                    and o_rec.checksum is None
                    and (self.origin_side, op) not in self._full_requested
                ):
                    full_needed[self.origin_side].add(op)
                    reasons["baseline_check_full"] += 1
                if (
                    t_rec.size == base.size
                    and t_rec.size > 0
                    and t_rec.checksum is None
                    and (self.target_side, tp) not in self._full_requested
                ):
                    full_needed[self.target_side].add(tp)
                    reasons["baseline_check_full"] += 1

        if partial_needed["A"] or partial_needed["B"]:
            for p in partial_needed["A"]:
                self._partial_requested.add(("A", p))
            for p in partial_needed["B"]:
                self._partial_requested.add(("B", p))
            return HashRequest(
                stage="partial",
                needed_a=sorted(partial_needed["A"]),
                needed_b=sorted(partial_needed["B"]),
                reason_counts=dict(reasons),
            )

        if full_needed["A"] or full_needed["B"]:
            for p in full_needed["A"]:
                self._full_requested.add(("A", p))
            for p in full_needed["B"]:
                self._full_requested.add(("B", p))
            return HashRequest(
                stage="full",
                needed_a=sorted(full_needed["A"]),
                needed_b=sorted(full_needed["B"]),
                reason_counts=dict(reasons),
            )

        return HashRequest(stage="full", needed_a=[], needed_b=[], reason_counts={})

    def provide_hashes(
        self,
        stage: str,
        hashes_a: Optional[Mapping[str, Optional[str]]] = None,
        hashes_b: Optional[Mapping[str, Optional[str]]] = None,
        checksum_algo: Optional[str] = None,
    ) -> None:
        """Feed computed partial or full hashes back into the session manifests."""
        if stage not in ("partial", "full"):
            raise ValueError(f"stage must be 'partial' or 'full', got {stage!r}")
        for side, mapping in (("A", hashes_a), ("B", hashes_b)):
            if not mapping:
                continue
            records = self._all_records_for_side(side)
            for raw_path, digest in mapping.items():
                path = normalize_rel_path(raw_path)
                rec = records.get(path)
                if rec is None or digest is None:
                    continue
                if stage == "partial":
                    rec.partial_hash = digest
                else:
                    rec.checksum = digest
                    if checksum_algo:
                        rec.checksum_algo = checksum_algo

    def resolve_hashes_with_callbacks(
        self,
        partial_hash_fn: Optional[
            Callable[[str, list[str]], Mapping[str, Optional[str]]]
        ] = None,
        full_hash_fn: Optional[
            Callable[[str, list[str]], Mapping[str, Optional[str]]]
        ] = None,
        checksum_algo: Optional[str] = None,
    ) -> dict[str, int]:
        """Convenience driver that runs the lazy hash loop using adapter callbacks."""
        counts = {"partial_hashed": 0, "full_hashed": 0}
        while True:
            req = self.next_hash_request()
            if req.is_empty:
                break
            if req.stage == "partial":
                if partial_hash_fn is None:
                    # Fall back to full_hash_fn if adapter only computes full hashes
                    if full_hash_fn is None:
                        break
                    ha = full_hash_fn("A", req.needed_a) if req.needed_a else {}
                    hb = full_hash_fn("B", req.needed_b) if req.needed_b else {}
                    self.provide_hashes("full", ha, hb, checksum_algo=checksum_algo)
                    counts["full_hashed"] += len(req.needed_a) + len(req.needed_b)
                else:
                    ha = partial_hash_fn("A", req.needed_a) if req.needed_a else {}
                    hb = partial_hash_fn("B", req.needed_b) if req.needed_b else {}
                    self.provide_hashes("partial", ha, hb)
                    counts["partial_hashed"] += len(req.needed_a) + len(req.needed_b)
            else:
                if full_hash_fn is None:
                    break
                ha = full_hash_fn("A", req.needed_a) if req.needed_a else {}
                hb = full_hash_fn("B", req.needed_b) if req.needed_b else {}
                self.provide_hashes("full", ha, hb, checksum_algo=checksum_algo)
                counts["full_hashed"] += len(req.needed_a) + len(req.needed_b)
        return counts

    # ---- Classification & Analysis ----

    def _same_content(self, o_rec: FileRecord, t_rec: FileRecord) -> bool:
        if o_rec.size != t_rec.size:
            return False
        if o_rec.size == 0:
            if o_rec.checksum in (None, EMPTY_FILE_CHECKSUM) and t_rec.checksum in (
                None,
                EMPTY_FILE_CHECKSUM,
            ):
                return True
            if o_rec.checksum is not None and t_rec.checksum is not None:
                return o_rec.checksum == t_rec.checksum
            return False
        if o_rec.checksum is not None and t_rec.checksum is not None:
            return o_rec.checksum == t_rec.checksum
        if (
            o_rec.partial_hash is not None
            and t_rec.partial_hash is not None
            and o_rec.partial_hash != t_rec.partial_hash
        ):
            return False
        if self._can_fast_skip_same_path(o_rec, t_rec):
            return True
        return False

    def _matches_baseline(
        self, rec: FileRecord, base: BaselineEntry, side: str
    ) -> bool:
        if rec.size != base.size:
            return False
        if rec.size == 0:
            if rec.checksum in (None, EMPTY_FILE_CHECKSUM) and base.checksum in (
                None,
                EMPTY_FILE_CHECKSUM,
            ):
                return True
            if rec.checksum is not None and base.checksum is not None:
                return rec.checksum == base.checksum
            return False
        if rec.checksum is not None and base.checksum is not None:
            return rec.checksum == base.checksum
        if (
            rec.partial_hash is not None
            and base.partial_hash is not None
            and rec.partial_hash != base.partial_hash
        ):
            return False
        # Fallback if checksum not supplied in fast mode: compare baseline mtime
        base_mtime = base.mtime_a if side == "A" else base.mtime_b
        if self.config.same_path_compare == SamePathCompareMode.SIZE_AND_MTIME_FAST:
            return self._mtimes_within_tolerance(rec.mtime, base_mtime)
        return False

    def _classify_same_path(
        self, o_rec: FileRecord, t_rec: FileRecord
    ) -> EditClassification:
        if self._same_content(o_rec, t_rec):
            if (
                o_rec.mtime is not None
                and t_rec.mtime is not None
                and not self._mtimes_within_tolerance(o_rec.mtime, t_rec.mtime)
            ):
                return EditClassification.MTIME_ONLY_DIFF
            return EditClassification.IDENTICAL

        base = self._get_baseline_entry(o_rec.rel_path)
        if base is None:
            return EditClassification.NO_BASELINE_DIFFERENT

        o_unchanged = self._matches_baseline(o_rec, base, self.origin_side)
        t_unchanged = self._matches_baseline(t_rec, base, self.target_side)

        if o_unchanged and not t_unchanged:
            return EditClassification.B_ONLY_MODIFIED
        if not o_unchanged and t_unchanged:
            return EditClassification.A_ONLY_MODIFIED
        return EditClassification.BOTH_MODIFIED

    def analyze(self) -> AnalysisReport:
        """Run full read-only analysis and return an AnalysisReport."""
        shared_pairs, only_o, only_t = self._record_pair_paths()

        identical_in_place: list[str] = []
        mtime_only_diff: list[str] = []
        modified_same_path: list[ModifiedEntry] = []
        pinned_origin: set[str] = set()
        pinned_target: set[str] = set()

        for op, tp in shared_pairs:
            o_rec = self._origin_files[op]
            t_rec = self._target_files[tp]
            cls = self._classify_same_path(o_rec, t_rec)
            if cls == EditClassification.IDENTICAL:
                identical_in_place.append(op)
                pinned_origin.add(op)
                pinned_target.add(tp)
            elif cls == EditClassification.MTIME_ONLY_DIFF:
                identical_in_place.append(op)
                mtime_only_diff.append(op)
                pinned_origin.add(op)
                pinned_target.add(tp)
            else:
                base = self._get_baseline_entry(op)
                modified_same_path.append(
                    ModifiedEntry(
                        rel_path=op,
                        classification=cls,
                        origin_size=o_rec.size,
                        target_size=t_rec.size,
                        origin_mtime=o_rec.mtime,
                        target_mtime=t_rec.mtime,
                        origin_checksum=o_rec.checksum,
                        target_checksum=t_rec.checksum,
                        baseline_checksum=base.checksum if base else None,
                    )
                )

        cross_clusters: list[IdenticalCluster] = []
        detected_moves: list[DetectedMove] = []
        internal_dups_origin: list[list[str]] = []
        internal_dups_target: list[list[str]] = []
        estimated_bytes_saved = 0
        total_suggested_moves = 0
        source_moved_cnt = 0
        dest_moved_cnt = 0

        def _base_matches_rec(base_ent: BaselineEntry, rec: FileRecord, side: str) -> bool:
            if base_ent.checksum and rec.checksum and base_ent.checksum == rec.checksum:
                return True
            exp_id = base_ent.file_id_a if side == "A" else base_ent.file_id_b
            return bool(exp_id and rec.file_id and exp_id == rec.file_id)

        if self.config.effective_analysis_enabled:
            # Group all non-empty files with known checksums by (size, checksum)
            # Note: 0-byte empty files are NEVER matched across unrelated paths.
            origin_by_hash: dict[tuple[int, str], list[FileRecord]] = defaultdict(list)
            target_by_hash: dict[tuple[int, str], list[FileRecord]] = defaultdict(list)

            for op, rec in self._origin_files.items():
                if (
                    rec.size > 0
                    and rec.checksum is not None
                    and op not in self._case_collision_blocked_origin_paths
                ):
                    origin_by_hash[(rec.size, rec.checksum)].append(rec)
            for tp, rec in self._target_files.items():
                if rec.size > 0 and rec.checksum is not None:
                    target_by_hash[(rec.size, rec.checksum)].append(rec)

            for key, recs in sorted(origin_by_hash.items()):
                if len(recs) > 1:
                    internal_dups_origin.append(sorted(r.rel_path for r in recs))
            for key, recs in sorted(target_by_hash.items()):
                if len(recs) > 1:
                    internal_dups_target.append(sorted(r.rel_path for r in recs))

            baseline_map = self.baseline.entries if self.baseline else {}
            shared_keys = sorted(set(origin_by_hash.keys()) & set(target_by_hash.keys()))
            for key in shared_keys:
                size, digest = key
                o_recs = sorted(origin_by_hash[key], key=lambda r: r.rel_path)
                t_recs = sorted(target_by_hash[key], key=lambda r: r.rel_path)

                in_place = [r.rel_path for r in o_recs if r.rel_path in pinned_origin]
                # Unmatched origin paths that need this content on Target
                o_unmatched = [r for r in o_recs if r.rel_path not in pinned_origin]
                # Unmatched target paths (not pinned in-place) that hold this exact content
                t_unmatched = [r for r in t_recs if r.rel_path not in pinned_target]

                if not o_unmatched and not t_unmatched:
                    continue

                # Only consider truly cross-location matches (at least one side has an
                # unmatched copy whose path differs from the other side).
                pairs = match_cluster_moves(
                    o_unmatched, t_unmatched, baseline_map, self.origin_side
                )
                suggested = [(t_r.rel_path, o_r.rel_path) for t_r, o_r in pairs]
                for t_r, o_r in pairs:
                    t_path, o_path = t_r.rel_path, o_r.rel_path
                    base_at_t = baseline_map.get(t_path)
                    base_at_o = baseline_map.get(o_path)
                    if (
                        base_at_t is not None
                        and t_path not in self._origin_files
                        and _base_matches_rec(base_at_t, t_r, self.target_side)
                    ):
                        direction = MoveDirection.SOURCE_MOVED
                        from_p, to_p = t_path, o_path
                        source_moved_cnt += 1
                    elif (
                        base_at_o is not None
                        and o_path not in self._target_files
                        and _base_matches_rec(base_at_o, o_r, self.origin_side)
                    ):
                        direction = MoveDirection.DEST_MOVED
                        from_p, to_p = o_path, t_path
                        dest_moved_cnt += 1
                    else:
                        direction = MoveDirection.CROSS_LOCATION
                        from_p, to_p = t_path, o_path
                    detected_moves.append(
                        DetectedMove(
                            direction=direction,
                            origin_path=o_path,
                            target_path=t_path,
                            from_path=from_p,
                            to_path=to_p,
                            size=size,
                            checksum=digest,
                        )
                    )
                if suggested or (o_unmatched and t_unmatched):
                    total_suggested_moves += len(suggested)
                    estimated_bytes_saved += len(suggested) * size
                    cross_clusters.append(
                        IdenticalCluster(
                            size=size,
                            checksum=digest,
                            origin_paths=[r.rel_path for r in o_recs],
                            target_paths=[r.rel_path for r in t_recs],
                            in_place_paths=in_place,
                            suggested_moves=suggested,
                        )
                    )

        detected_moves.sort(key=lambda m: (m.direction.value, m.origin_path, m.target_path))

        stats = {
            "origin_files": len(self._origin_files),
            "target_files": len(self._target_files),
            "origin_bytes": sum(r.size for r in self._origin_files.values()),
            "target_bytes": sum(r.size for r in self._target_files.values()),
            "identical_in_place": len(identical_in_place),
            "mtime_only_diff": len(mtime_only_diff),
            "cross_location_clusters": len(cross_clusters),
            "suggested_moves": total_suggested_moves,
            "source_moved": source_moved_cnt,
            "dest_moved": dest_moved_cnt,
            "estimated_bytes_saved_by_moves": estimated_bytes_saved,
            "modified_same_path": len(modified_same_path),
            "only_on_origin": len(only_o),
            "only_on_target": len(only_t),
            "anomalies": len(self._anomalies),
        }

        report = AnalysisReport(
            origin_side=self.origin_side,
            target_side=self.target_side,
            analysis_enabled=self.config.effective_analysis_enabled,
            identical_in_place=identical_in_place,
            mtime_only_diff=mtime_only_diff,
            cross_location_clusters=cross_clusters,
            detected_moves=detected_moves,
            internal_duplicates_origin=internal_dups_origin,
            internal_duplicates_target=internal_dups_target,
            modified_same_path=modified_same_path,
            only_on_origin=only_o,
            only_on_target=only_t,
            anomalies=list(self._anomalies),
            stats=stats,
        )
        self._last_analysis = report
        return report

    # ---- Planning ----

    def build_plan(self, analysis: Optional[AnalysisReport] = None) -> SyncPlan:
        """Build an ordered, cycle-resolved SyncPlan from the current manifests and config."""
        if analysis is None:
            analysis = self._last_analysis if self._last_analysis is not None else self.analyze()

        cfg = self.config
        ts = cfg.conflict_timestamp or _utc_compact_ts()
        plan_id = f"plan_{uuid.uuid4().hex[:12]}"

        # Track occupied canonical path keys per side for collision-free conflict renames
        occupied_origin_keys: set[str] = {
            canonical_path_key(p, self.origin_manifest.case_sensitive)
            for p in self._origin_files
        } | {
            canonical_path_key(p, self.origin_manifest.case_sensitive)
            for p in self._origin_dirs
        }
        occupied_target_keys: set[str] = {
            canonical_path_key(p, self.target_manifest.case_sensitive)
            for p in self._target_files
        } | {
            canonical_path_key(p, self.target_manifest.case_sensitive)
            for p in self._target_dirs
        }

        # Staged raw action buckets (ordered safely before emitting final seq numbers)
        rename_conflicts: list[SyncAction] = []
        raw_moves_target: list[tuple[str, str, int, Optional[str], Optional[float], str]] = []
        copies: list[SyncAction] = []
        link_actions: list[SyncAction] = []
        mtime_updates: list[SyncAction] = []
        deletes_target: list[SyncAction] = []
        deletes_origin: list[SyncAction] = []
        non_exec_actions: list[SyncAction] = []

        action_counter = 0

        def _next_id() -> str:
            nonlocal action_counter
            action_counter += 1
            return f"act_{action_counter:06d}"

        def _delete_op() -> Optional[ActionOp]:
            if cfg.delete_policy == DeletePolicy.NO_DELETE:
                return None
            if cfg.delete_policy == DeletePolicy.ARCHIVE:
                return ActionOp.ARCHIVE
            return ActionOp.DELETE

        def _queue_delete(side: str, rec: FileRecord, reason: str) -> None:
            op = _delete_op()
            if op is None:
                non_exec_actions.append(
                    SyncAction(
                        action_id=_next_id(),
                        seq=0,
                        op=ActionOp.SKIP,
                        side=side,
                        src_path=rec.rel_path,
                        size=rec.size,
                        checksum=rec.checksum,
                        reason=f"Deletion blocked by DeletePolicy.NO_DELETE ({reason})",
                    )
                )
                return
            act = SyncAction(
                action_id=_next_id(),
                seq=0,
                op=op,
                side=side,
                src_path=rec.rel_path,
                size=rec.size,
                checksum=rec.checksum,
                mtime=rec.mtime,
                reason=reason,
            )
            if side == self.target_side:
                deletes_target.append(act)
            else:
                deletes_origin.append(act)

        def _queue_copy(
            src_side: str,
            dst_side: str,
            src_rec: FileRecord,
            dst_path: str,
            reason: str,
            overwriting_rec: Optional[FileRecord] = None,
        ) -> None:
            # Zero-byte corruption guard
            if (
                cfg.protect_against_empty_overwrite
                and overwriting_rec is not None
                and overwriting_rec.size > 0
                and src_rec.size == 0
            ):
                non_exec_actions.append(
                    SyncAction(
                        action_id=_next_id(),
                        seq=0,
                        op=ActionOp.MANUAL_REVIEW,
                        side=dst_side,
                        src_path=src_rec.rel_path,
                        dst_path=dst_path,
                        source_side=src_side,
                        size=src_rec.size,
                        checksum=src_rec.checksum,
                        reason=(
                            f"Blocked 0-byte overwrite of non-empty file "
                            f"({overwriting_rec.size} B) [{reason}]"
                        ),
                    )
                )
                return

            if (
                overwriting_rec is not None
                and cfg.archive_before_overwrite
                and cfg.delete_policy == DeletePolicy.ARCHIVE
            ):
                act = SyncAction(
                    action_id=_next_id(),
                    seq=0,
                    op=ActionOp.ARCHIVE,
                    side=dst_side,
                    src_path=overwriting_rec.rel_path,
                    size=overwriting_rec.size,
                    checksum=overwriting_rec.checksum,
                    mtime=overwriting_rec.mtime,
                    reason=f"Archive before overwrite ({reason})",
                )
                if dst_side == self.target_side:
                    deletes_target.append(act)
                else:
                    deletes_origin.append(act)

            copies.append(
                SyncAction(
                    action_id=_next_id(),
                    seq=0,
                    op=ActionOp.COPY,
                    side=dst_side,
                    source_side=src_side,
                    src_path=src_rec.rel_path,
                    dst_path=dst_path,
                    size=src_rec.size,
                    checksum=src_rec.checksum,
                    mtime=src_rec.mtime,
                    reason=reason,
                )
            )

        # ---- 1. Flag case-collision blocked origin paths ----
        for blocked_path in sorted(self._case_collision_blocked_origin_paths):
            rec = self._origin_files.get(blocked_path) or self._origin_links.get(blocked_path)
            non_exec_actions.append(
                SyncAction(
                    action_id=_next_id(),
                    seq=0,
                    op=ActionOp.MANUAL_REVIEW,
                    side=self.target_side,
                    source_side=self.origin_side,
                    src_path=blocked_path,
                    dst_path=blocked_path,
                    size=rec.size if rec else 0,
                    checksum=rec.checksum if rec else None,
                    reason=f"Case collision on case-insensitive target side {self.target_side}",
                )
            )

        # ---- 2. Determine Planned Cross-Location Moves on Target ----
        # Map: origin_dst_path -> (target_src_path, direction_str)
        move_dst_to_src: dict[str, tuple[str, str]] = {}
        move_skip_origin_paths: set[str] = set()
        move_src_consumed: set[str] = set()

        can_track_moves = cfg.effective_move_tracking
        can_execute_moves = can_track_moves and self.target_manifest.supports_move

        # Helper: check whether a same-path modified file on Target would strictly be
        # overwritten with Origin A (making it safe to fulfill via MOVE / in-place swap!).
        mod_by_path = {m.rel_path: m for m in analysis.modified_same_path}

        def _would_overwrite_target_with_origin(rel_path: str) -> bool:
            ov = cfg.action_overrides.get(rel_path)
            if ov:
                return ov in ("replace", "keep_source_only", "overwrite_b_with_origin", "overwrite_b")
            mod = mod_by_path.get(rel_path)
            if mod is None:
                return False
            c = mod.classification
            if c == EditClassification.A_ONLY_MODIFIED:
                return cfg.origin_only_modified_policy == OriginOnlyModifiedPolicy.OVERWRITE_B
            if c == EditClassification.B_ONLY_MODIFIED:
                return (
                    cfg.effective_dest_only_modified_policy
                    == DestOnlyModifiedPolicy.OVERWRITE_B_WITH_ORIGIN
                )
            if c == EditClassification.BOTH_MODIFIED:
                return cfg.both_modified_policy == BothModifiedPolicy.OVERWRITE_B_WITH_ORIGIN
            if c == EditClassification.NO_BASELINE_DIFFERENT:
                return (
                    cfg.initial_collision_policy
                    == InitialCollisionPolicy.OVERWRITE_B_WITH_ORIGIN
                )
            return False

        def _resolve_move_decision(dm: DetectedMove) -> str:
            ov = cfg.action_overrides.get(dm.origin_path)
            if ov in ("move", "move_on_target", "move_back_to_match_origin"):
                return "move"
            if ov in ("do_nothing", "report_and_do_nothing", "skip"):
                return "do_nothing"
            if ov in ("copy", "copy_to_new_keep_old", "copy_origin_keep_moved"):
                return "copy"
            if dm.direction == MoveDirection.DEST_MOVED:
                d_pol = cfg.effective_dest_moved_policy
                if d_pol == DestMovedPolicy.REPORT_AND_DO_NOTHING:
                    return "do_nothing"
                if d_pol == DestMovedPolicy.MOVE_BACK_TO_MATCH_ORIGIN:
                    return "move"
                if d_pol == DestMovedPolicy.COPY_ORIGIN_KEEP_MOVED:
                    return "copy"
                return "ask"
            s_pol = cfg.effective_source_moved_policy
            if s_pol == SourceMovedPolicy.MOVE_ON_TARGET:
                return "move"
            if s_pol == SourceMovedPolicy.REPORT_AND_DO_NOTHING:
                return "do_nothing"
            if s_pol == SourceMovedPolicy.COPY_TO_NEW_KEEP_OLD:
                return "copy"
            return "ask"

        # Backwards-compat fallback if analysis.detected_moves wasn't populated (e.g. external caller)
        move_candidates: list[DetectedMove] = list(analysis.detected_moves)
        if not move_candidates and analysis.cross_location_clusters:
            for cluster in analysis.cross_location_clusters:
                for t_src, o_dst in cluster.suggested_moves:
                    move_candidates.append(
                        DetectedMove(
                            direction=MoveDirection.CROSS_LOCATION,
                            origin_path=o_dst,
                            target_path=t_src,
                            from_path=t_src,
                            to_path=o_dst,
                            size=cluster.size,
                            checksum=cluster.checksum,
                        )
                    )

        if can_track_moves:
            for dm in move_candidates:
                o_dst, t_src = dm.origin_path, dm.target_path
                if o_dst not in self._origin_files or t_src not in self._target_files:
                    continue
                decision = _resolve_move_decision(dm)
                meta = {
                    "move_direction": dm.direction.value,
                    "from_path": dm.from_path,
                    "to_path": dm.to_path,
                    "origin_path": o_dst,
                    "target_path": t_src,
                }
                if decision == "do_nothing":
                    move_skip_origin_paths.add(o_dst)
                    move_src_consumed.add(t_src)
                    lbl = (
                        f"Moved in destination ({dm.from_path} -> {dm.to_path}); reported only, no action"
                        if dm.direction == MoveDirection.DEST_MOVED
                        else f"Moved in source ({dm.from_path} -> {dm.to_path}); reported only, no action"
                    )
                    non_exec_actions.append(
                        SyncAction(
                            action_id=_next_id(),
                            seq=0,
                            op=ActionOp.SKIP,
                            side=self.target_side,
                            src_path=t_src,
                            dst_path=o_dst,
                            size=dm.size,
                            checksum=dm.checksum,
                            reason=lbl,
                            metadata={**meta, "reported_move": True},
                        )
                    )
                elif decision == "ask":
                    move_skip_origin_paths.add(o_dst)
                    move_src_consumed.add(t_src)
                    non_exec_actions.append(
                        SyncAction(
                            action_id=_next_id(),
                            seq=0,
                            op=ActionOp.MANUAL_REVIEW,
                            side=self.target_side,
                            source_side=self.origin_side,
                            src_path=t_src,
                            dst_path=o_dst,
                            size=dm.size,
                            checksum=dm.checksum,
                            reason=f"Awaiting user choice for {dm.direction.value} ({dm.from_path} -> {dm.to_path})",
                            metadata={**meta, "awaiting_user_choice": True},
                        )
                    )
                elif decision == "copy":
                    # Leave Target's existing copy untouched when keep-old/keep-moved is chosen;
                    # only protect t_src from deletion when not in strict MIRROR with legacy REPORT_ONLY.
                    if cfg.move_policy != MovePolicy.REPORT_ONLY:
                        move_src_consumed.add(t_src)
                elif decision == "move" and can_execute_moves:
                    dst_ok = (o_dst not in self._target_files) or _would_overwrite_target_with_origin(o_dst)
                    src_ok = (t_src not in self._origin_files) or _would_overwrite_target_with_origin(t_src)
                    if dst_ok and src_ok:
                        move_dst_to_src[o_dst] = (t_src, dm.direction.value)
                        move_src_consumed.add(t_src)

        # ---- 3. Handle Case-Only Renames for Identical In-Place Files ----
        shared_pairs, only_o, only_t = self._record_pair_paths()
        for op, tp in shared_pairs:
            if op != tp and not self.target_manifest.case_sensitive and op in analysis.identical_in_place:
                # Same content, exact same case-folded path, different casing -> case-only rename on Target
                if self.target_manifest.supports_move:
                    t_rec = self._target_files[tp]
                    raw_moves_target.append(
                        (tp, op, t_rec.size, t_rec.checksum, t_rec.mtime, "Align filename casing with origin")
                    )

        # ---- 4. Handle MTIME-Only Differences ----
        if cfg.sync_mtime_when_identical:
            for op in analysis.mtime_only_diff:
                o_rec = self._origin_files[op]
                mtime_updates.append(
                    SyncAction(
                        action_id=_next_id(),
                        seq=0,
                        op=ActionOp.UPDATE_MTIME,
                        side=self.target_side,
                        source_side=self.origin_side,
                        src_path=op,
                        dst_path=op,
                        size=o_rec.size,
                        checksum=o_rec.checksum,
                        mtime=o_rec.mtime,
                        reason="Content identical; sync mtime to match origin",
                    )
                )

        # ---- 5. Handle Same-Path Modified / Divergent Files (3-Way Matrix) ----
        shared_target_by_origin = {op: tp for op, tp in shared_pairs}
        for mod in analysis.modified_same_path:
            op = mod.rel_path
            tp = shared_target_by_origin[op]
            o_rec = self._origin_files[op]
            t_rec = self._target_files[tp]

            # If this overwrite is already fulfilled by a MOVE (e.g. direct swap alpha <-> beta
            # or relocating an orphan identical twin onto an overwritten slot), emit MOVE!
            if op in move_dst_to_src:
                t_src, _mdir = move_dst_to_src[op]
                src_t_rec = self._target_files[t_src]
                if (
                    tp not in move_src_consumed
                    and cfg.archive_before_overwrite
                    and cfg.delete_policy == DeletePolicy.ARCHIVE
                ):
                    _queue_delete(
                        self.target_side,
                        t_rec,
                        "Archive overwritten target file before moving identical twin into place",
                    )
                raw_moves_target.append(
                    (
                        t_src,
                        op,
                        src_t_rec.size,
                        src_t_rec.checksum,
                        o_rec.mtime,
                        f"Move/swap identical file on {self.target_side} to match origin",
                    )
                )
                continue

            self._plan_modified_pair(
                cls=mod.classification,
                o_rec=o_rec,
                t_rec=t_rec,
                ts=ts,
                occupied_origin_keys=occupied_origin_keys,
                occupied_target_keys=occupied_target_keys,
                rename_conflicts=rename_conflicts,
                non_exec_actions=non_exec_actions,
                queue_copy=_queue_copy,
                next_id=_next_id,
            )

        # ---- 6. Handle Origin-Only Files (Missing on Target) ----
        for op in only_o:
            if op in move_skip_origin_paths:
                continue
            o_rec = self._origin_files[op]

            # Check if fulfilled by a cross-location MOVE on Target
            if op in move_dst_to_src:
                t_src, mdir = move_dst_to_src[op]
                t_rec = self._target_files[t_src]
                move_reason = (
                    f"Move destination file back to match origin ({t_src} -> {op})"
                    if mdir == MoveDirection.DEST_MOVED.value
                    else f"Move identical file on {self.target_side} to match origin ({t_src} -> {op})"
                )
                raw_moves_target.append(
                    (
                        t_src,
                        op,
                        t_rec.size,
                        t_rec.checksum,
                        o_rec.mtime,
                        move_reason,
                    )
                )
                continue

            # In TWO_WAY mode with prior baseline: check if Target DELETED this file
            base = self._get_baseline_entry(op)
            if cfg.mode == SyncMode.TWO_WAY and base is not None:
                o_unchanged = self._matches_baseline(o_rec, base, self.origin_side)
                if o_unchanged:
                    # Target deleted it while Origin left it unchanged
                    if cfg.two_way_delete_policy == TwoWayDeletePolicy.PROPAGATE:
                        _queue_delete(
                            self.origin_side,
                            o_rec,
                            f"Propagate deletion from {self.target_side} since baseline",
                        )
                        continue
                    # PROPAGATE_ORIGIN_ONLY or RESTORE_FROM_SURVIVOR -> restore to Target
                    _queue_copy(
                        self.origin_side,
                        self.target_side,
                        o_rec,
                        op,
                        f"Restore to {self.target_side} per two_way_delete_policy={cfg.two_way_delete_policy.value}",
                    )
                    continue
                else:
                    # Delete-Edit conflict: Target deleted it, Origin edited it -> Origin wins!
                    _queue_copy(
                        self.origin_side,
                        self.target_side,
                        o_rec,
                        op,
                        "Origin modified while target deleted (origin wins)",
                    )
                    continue

            # Standard copy Origin -> Target
            _queue_copy(
                self.origin_side,
                self.target_side,
                o_rec,
                op,
                f"Missing on {self.target_side}; copy from origin {self.origin_side}",
            )

        # ---- 7. Handle Target-Only Files (Missing on Origin) ----
        for tp in only_t:
            if tp in move_src_consumed:
                # Already moved to match Origin's path — do NOT delete or copy back!
                continue
            t_rec = self._target_files[tp]

            if cfg.mode == SyncMode.TRANSFER:
                # Transfer NEVER deletes extra files on Target
                continue

            if cfg.mode == SyncMode.MIRROR:
                _queue_delete(
                    self.target_side,
                    t_rec,
                    f"Extra file on {self.target_side} not present on origin {self.origin_side} (mirror)",
                )
                continue

            # TWO_WAY mode
            base = self._get_baseline_entry(tp)
            if base is not None:
                t_unchanged = self._matches_baseline(t_rec, base, self.target_side)
                if t_unchanged:
                    if cfg.two_way_delete_policy in (
                        TwoWayDeletePolicy.PROPAGATE,
                        TwoWayDeletePolicy.PROPAGATE_ORIGIN_ONLY,
                    ):
                        _queue_delete(
                            self.target_side,
                            t_rec,
                            f"Propagate deletion from origin {self.origin_side} since baseline",
                        )
                        continue
                    # RESTORE_FROM_SURVIVOR -> copy back to Origin
                    _queue_copy(
                        self.target_side,
                        self.origin_side,
                        t_rec,
                        tp,
                        "Restore deleted origin file from target (RESTORE_FROM_SURVIVOR)",
                    )
                    continue
                else:
                    # Origin deleted it, Target edited it!
                    # Respect dest_only_modified_policy or restore B's edit
                    d_pol = cfg.effective_dest_only_modified_policy
                    if d_pol == DestOnlyModifiedPolicy.OVERWRITE_B_WITH_ORIGIN:
                        _queue_delete(
                            self.target_side,
                            t_rec,
                            "Origin deleted while target modified (origin wins)",
                        )
                    elif d_pol == DestOnlyModifiedPolicy.SKIP_AND_FLAG:
                        non_exec_actions.append(
                            SyncAction(
                                action_id=_next_id(),
                                seq=0,
                                op=ActionOp.MANUAL_REVIEW,
                                side=self.target_side,
                                src_path=tp,
                                size=t_rec.size,
                                checksum=t_rec.checksum,
                                reason="Origin deleted while target modified (delete/edit conflict)",
                            )
                        )
                    else:
                        _queue_copy(
                            self.target_side,
                            self.origin_side,
                            t_rec,
                            tp,
                            "Target modified while origin deleted; preserve target version on origin",
                        )
                    continue

            # New file on Target (not in baseline) -> copy Target -> Origin in two-way
            _queue_copy(
                self.target_side,
                self.origin_side,
                t_rec,
                tp,
                f"New file on {self.target_side}; copy to origin {self.origin_side} (two-way)",
            )

        # ---- 8. Handle Symlinks / Shortcuts (when LinkPolicy.RECREATE_LINK) ----
        if cfg.link_policy == LinkPolicy.RECREATE_LINK:
            self._plan_links(link_actions, _queue_delete, _next_id)

        # ---- 9. Resolve Move Cycles, File-vs-Dir Collisions & Execution Order ----
        ordered_actions = self._assemble_ordered_actions(
            rename_conflicts=rename_conflicts,
            raw_moves_target=raw_moves_target,
            copies=copies,
            link_actions=link_actions,
            mtime_updates=mtime_updates,
            deletes_target=deletes_target,
            deletes_origin=deletes_origin,
            non_exec_actions=non_exec_actions,
            move_src_consumed=move_src_consumed,
            next_id=_next_id,
        )

        # ---- 10. Evaluate Deletion Safety Fuse ----
        safety_blocked = False
        safety_warnings: list[str] = []
        target_del_count = sum(
            1
            for a in ordered_actions
            if a.side == self.target_side and a.op in (ActionOp.DELETE, ActionOp.ARCHIVE)
        )
        origin_del_count = sum(
            1
            for a in ordered_actions
            if a.side == self.origin_side and a.op in (ActionOp.DELETE, ActionOp.ARCHIVE)
        )
        total_del_count = target_del_count + origin_del_count

        if cfg.max_delete_count is not None and total_del_count > cfg.max_delete_count:
            safety_blocked = True
            safety_warnings.append(
                f"Deletion safety fuse tripped: {total_del_count} deletions exceed "
                f"max_delete_count={cfg.max_delete_count}."
            )
        if cfg.max_delete_percent is not None:
            t_total = len(self._target_files)
            if t_total > 0:
                pct = (target_del_count / t_total) * 100.0
                if pct > cfg.max_delete_percent:
                    safety_blocked = True
                    safety_warnings.append(
                        f"Deletion safety fuse tripped on side {self.target_side}: "
                        f"{target_del_count}/{t_total} ({pct:.1f}%) exceeds "
                        f"max_delete_percent={cfg.max_delete_percent}%."
                    )
            o_total = len(self._origin_files)
            if o_total > 0 and origin_del_count > 0:
                pct_o = (origin_del_count / o_total) * 100.0
                if pct_o > cfg.max_delete_percent:
                    safety_blocked = True
                    safety_warnings.append(
                        f"Deletion safety fuse tripped on side {self.origin_side}: "
                        f"{origin_del_count}/{o_total} ({pct_o:.1f}%) exceeds "
                        f"max_delete_percent={cfg.max_delete_percent}%."
                    )

        # ---- 11. Build Plan Summary ----
        op_counts: dict[str, int] = defaultdict(int)
        bytes_to_copy = 0
        bytes_moved = 0
        for act in ordered_actions:
            op_counts[act.op.value] += 1
            if act.op == ActionOp.COPY:
                bytes_to_copy += act.size
            elif act.op == ActionOp.MOVE and not act.is_temp_step:
                bytes_moved += act.size

        summary = {
            "total_actions": len(ordered_actions),
            "op_counts": dict(sorted(op_counts.items())),
            "bytes_to_copy": bytes_to_copy,
            "bytes_moved": bytes_moved,
            "bytes_saved_by_moves": bytes_moved,
            "safety_blocked": safety_blocked,
        }

        return SyncPlan(
            plan_id=plan_id,
            mode=cfg.mode,
            origin_side=self.origin_side,
            target_side=self.target_side,
            created_at=_utc_now_iso(),
            config=cfg,
            analysis=analysis,
            actions=ordered_actions,
            safety_blocked=safety_blocked,
            safety_warnings=safety_warnings,
            summary=summary,
        )

    def _plan_modified_pair(
        self,
        cls: EditClassification,
        o_rec: FileRecord,
        t_rec: FileRecord,
        ts: str,
        occupied_origin_keys: set[str],
        occupied_target_keys: set[str],
        rename_conflicts: list[SyncAction],
        non_exec_actions: list[SyncAction],
        queue_copy: Callable[..., None],
        next_id: Callable[[], str],
    ) -> None:
        cfg = self.config
        op = o_rec.rel_path
        tp = t_rec.rel_path

        def _rename_target_and_copy_origin(pattern: str, reason: str) -> None:
            renamed_t = make_renamed_path(
                tp,
                pattern,
                self.target_side,
                ts,
                occupied_target_keys,
                self.target_manifest.case_sensitive,
            )
            rename_conflicts.append(
                SyncAction(
                    action_id=next_id(),
                    seq=0,
                    op=ActionOp.RENAME_CONFLICT,
                    side=self.target_side,
                    src_path=tp,
                    dst_path=renamed_t,
                    size=t_rec.size,
                    checksum=t_rec.checksum,
                    mtime=t_rec.mtime,
                    reason=f"Preserve {self.target_side} version as {renamed_t!r} ({reason})",
                )
            )
            queue_copy(
                self.origin_side,
                self.target_side,
                o_rec,
                op,
                f"Place origin {self.origin_side} at canonical path ({reason})",
            )
            if cfg.mode == SyncMode.TWO_WAY and cfg.propagate_conflict_copy_to_origin:
                # Copy the preserved target version to Origin under the renamed path
                # Note: src_path on Target will be renamed_t once RENAME_CONFLICT runs!
                preserved_rec = FileRecord(
                    rel_path=renamed_t,
                    size=t_rec.size,
                    mtime=t_rec.mtime,
                    checksum=t_rec.checksum,
                    checksum_algo=t_rec.checksum_algo,
                    partial_hash=t_rec.partial_hash,
                    file_id=t_rec.file_id,
                )
                occupied_origin_keys.add(
                    canonical_path_key(renamed_t, self.origin_manifest.case_sensitive)
                )
                queue_copy(
                    self.target_side,
                    self.origin_side,
                    preserved_rec,
                    renamed_t,
                    f"Propagate preserved {self.target_side} conflict copy to origin",
                )

        def _keep_target_and_copy_origin_renamed(pattern: str, reason: str) -> None:
            renamed_o = make_renamed_path(
                op,
                pattern,
                self.origin_side,
                ts,
                occupied_target_keys,
                self.target_manifest.case_sensitive,
            )
            if cfg.mode == SyncMode.TWO_WAY and cfg.propagate_conflict_copy_to_origin:
                # Rename Origin's original out of the way FIRST, then copy that renamed
                # file to Target and copy Target's canonical file back to Origin.
                occupied_origin_keys.add(
                    canonical_path_key(renamed_o, self.origin_manifest.case_sensitive)
                )
                rename_conflicts.append(
                    SyncAction(
                        action_id=next_id(),
                        seq=0,
                        op=ActionOp.RENAME_CONFLICT,
                        side=self.origin_side,
                        src_path=op,
                        dst_path=renamed_o,
                        size=o_rec.size,
                        checksum=o_rec.checksum,
                        mtime=o_rec.mtime,
                        reason=f"Preserve origin as {renamed_o!r} ({reason})",
                    )
                )
                preserved_origin_rec = FileRecord(
                    rel_path=renamed_o,
                    size=o_rec.size,
                    mtime=o_rec.mtime,
                    checksum=o_rec.checksum,
                    checksum_algo=o_rec.checksum_algo,
                    partial_hash=o_rec.partial_hash,
                    file_id=o_rec.file_id,
                )
                queue_copy(
                    self.origin_side,
                    self.target_side,
                    preserved_origin_rec,
                    renamed_o,
                    f"Keep {self.target_side} canonical; write origin as {renamed_o!r} ({reason})",
                )
                queue_copy(
                    self.target_side,
                    self.origin_side,
                    t_rec,
                    op,
                    f"Adopt {self.target_side} at canonical path ({reason})",
                )
            else:
                queue_copy(
                    self.origin_side,
                    self.target_side,
                    o_rec,
                    renamed_o,
                    f"Keep {self.target_side} canonical; write origin as {renamed_o!r} ({reason})",
                )

        def _pick_by_newer(reason: str, allow_b_to_origin: bool) -> None:
            t_newer = (
                t_rec.mtime is not None
                and o_rec.mtime is not None
                and (t_rec.mtime - o_rec.mtime) > cfg.mtime_tolerance_sec
            )
            if t_newer:
                if allow_b_to_origin:
                    if cfg.rename_loser_on_conflict:
                        _keep_target_and_copy_origin_renamed(
                            cfg.conflict_name_pattern, f"{reason}: target newer"
                        )
                    else:
                        queue_copy(
                            self.target_side,
                            self.origin_side,
                            t_rec,
                            op,
                            f"{reason}: target newer -> copy to origin",
                            overwriting_rec=o_rec,
                        )
                else:
                    non_exec_actions.append(
                        SyncAction(
                            action_id=next_id(),
                            seq=0,
                            op=ActionOp.SKIP,
                            side=self.target_side,
                            src_path=op,
                            dst_path=tp,
                            size=t_rec.size,
                            checksum=t_rec.checksum,
                            reason=f"{reason}: target is newer; kept target untouched",
                        )
                    )
            else:
                if cfg.rename_loser_on_conflict:
                    _rename_target_and_copy_origin(
                        cfg.conflict_name_pattern, f"{reason}: origin newer/tie"
                    )
                else:
                    queue_copy(
                        self.origin_side,
                        self.target_side,
                        o_rec,
                        op,
                        f"{reason}: origin newer or tie -> overwrite target",
                        overwriting_rec=t_rec,
                    )

        def _pick_by_larger(reason: str, allow_b_to_origin: bool) -> None:
            if t_rec.size > o_rec.size:
                if allow_b_to_origin:
                    if cfg.rename_loser_on_conflict:
                        _keep_target_and_copy_origin_renamed(
                            cfg.conflict_name_pattern, f"{reason}: target larger"
                        )
                    else:
                        queue_copy(
                            self.target_side,
                            self.origin_side,
                            t_rec,
                            op,
                            f"{reason}: target larger -> copy to origin",
                            overwriting_rec=o_rec,
                        )
                else:
                    non_exec_actions.append(
                        SyncAction(
                            action_id=next_id(),
                            seq=0,
                            op=ActionOp.SKIP,
                            side=self.target_side,
                            src_path=op,
                            dst_path=tp,
                            size=t_rec.size,
                            checksum=t_rec.checksum,
                            reason=f"{reason}: target is larger; kept target untouched",
                        )
                    )
            else:
                if cfg.rename_loser_on_conflict:
                    _rename_target_and_copy_origin(
                        cfg.conflict_name_pattern, f"{reason}: origin larger/tie"
                    )
                else:
                    queue_copy(
                        self.origin_side,
                        self.target_side,
                        o_rec,
                        op,
                        f"{reason}: origin larger or tie -> overwrite target",
                        overwriting_rec=t_rec,
                    )

        # ---- Check per-file action_overrides first ----
        override = cfg.action_overrides.get(op)
        if override:
            ren_pat = (
                cfg.b_edited_name_pattern
                if cls == EditClassification.B_ONLY_MODIFIED
                else cfg.conflict_name_pattern
            )
            if override in ("rename_dest", "rename", "keep_both_rename_b", "keep_both"):
                _rename_target_and_copy_origin(ren_pat, f"user override ({cls.value})")
                return
            if override in ("rename_source", "keep_both_rename_origin"):
                _keep_target_and_copy_origin_renamed(cfg.conflict_name_pattern, f"user override ({cls.value})")
                return
            if override in ("replace", "keep_source_only", "overwrite_b_with_origin", "overwrite_b"):
                queue_copy(
                    self.origin_side,
                    self.target_side,
                    o_rec,
                    op,
                    f"User override: overwrite {self.target_side} with origin ({cls.value})",
                    overwriting_rec=t_rec,
                )
                return
            if override in ("take_b_version",):
                queue_copy(
                    self.target_side,
                    self.origin_side,
                    t_rec,
                    op,
                    f"User override: write {self.target_side} version to origin ({cls.value})",
                    overwriting_rec=o_rec,
                )
                return
            if override in ("keep_dest_only", "do_nothing", "keep_b_untouched", "skip"):
                if cfg.mode == SyncMode.TWO_WAY and override == "keep_dest_only":
                    queue_copy(
                        self.target_side,
                        self.origin_side,
                        t_rec,
                        op,
                        f"User override: keep {self.target_side} only -> copy to origin ({cls.value})",
                        overwriting_rec=o_rec,
                    )
                else:
                    non_exec_actions.append(
                        SyncAction(
                            action_id=next_id(),
                            seq=0,
                            op=ActionOp.SKIP,
                            side=self.target_side,
                            src_path=op,
                            dst_path=tp,
                            size=t_rec.size,
                            checksum=t_rec.checksum,
                            reason=f"User override: keep {self.target_side} untouched ({cls.value})",
                        )
                    )
                return
            if override in ("skip_and_flag", "manual_review"):
                non_exec_actions.append(
                    SyncAction(
                        action_id=next_id(),
                        seq=0,
                        op=ActionOp.MANUAL_REVIEW,
                        side=self.target_side,
                        source_side=self.origin_side,
                        src_path=op,
                        dst_path=tp,
                        size=o_rec.size,
                        checksum=o_rec.checksum,
                        reason=f"User override: manual review ({cls.value})",
                    )
                )
                return

        def _emit_awaiting_choice() -> None:
            non_exec_actions.append(
                SyncAction(
                    action_id=next_id(),
                    seq=0,
                    op=ActionOp.MANUAL_REVIEW,
                    side=self.target_side,
                    source_side=self.origin_side,
                    src_path=op,
                    dst_path=tp,
                    size=o_rec.size,
                    checksum=o_rec.checksum,
                    reason=f"Awaiting user choice for {cls.value} ({op})",
                    metadata={"classification": cls.value, "awaiting_user_choice": True},
                )
            )

        # ---- Dispatch by 3-way classification ----

        if cls == EditClassification.A_ONLY_MODIFIED:
            pol = cfg.origin_only_modified_policy
            if pol == OriginOnlyModifiedPolicy.ASK:
                _emit_awaiting_choice()
                return
            if pol == OriginOnlyModifiedPolicy.OVERWRITE_B:
                queue_copy(
                    self.origin_side,
                    self.target_side,
                    o_rec,
                    op,
                    "Origin modified since baseline; update target",
                    overwriting_rec=t_rec,
                )
            elif pol == OriginOnlyModifiedPolicy.NEWER_ONLY:
                if (
                    o_rec.mtime is not None
                    and t_rec.mtime is not None
                    and (o_rec.mtime - t_rec.mtime) > cfg.mtime_tolerance_sec
                ):
                    queue_copy(
                        self.origin_side,
                        self.target_side,
                        o_rec,
                        op,
                        "Origin modified and newer than target",
                        overwriting_rec=t_rec,
                    )
                else:
                    non_exec_actions.append(
                        SyncAction(
                            action_id=next_id(),
                            seq=0,
                            op=ActionOp.SKIP,
                            side=self.target_side,
                            src_path=op,
                            dst_path=tp,
                            size=o_rec.size,
                            checksum=o_rec.checksum,
                            reason="Skipped: origin modified but not newer than target (NEWER_ONLY)",
                        )
                    )
            elif pol == OriginOnlyModifiedPolicy.KEEP_BOTH_RENAME_B:
                _rename_target_and_copy_origin(
                    cfg.b_edited_name_pattern, "origin modified; preserve prior target copy"
                )
            else:
                non_exec_actions.append(
                    SyncAction(
                        action_id=next_id(),
                        seq=0,
                        op=ActionOp.MANUAL_REVIEW,
                        side=self.target_side,
                        source_side=self.origin_side,
                        src_path=op,
                        dst_path=tp,
                        size=o_rec.size,
                        checksum=o_rec.checksum,
                        reason="Origin modified since baseline (SKIP_AND_FLAG)",
                    )
                )
            return

        if cls == EditClassification.B_ONLY_MODIFIED:
            pol = cfg.effective_dest_only_modified_policy
            if pol == DestOnlyModifiedPolicy.ASK:
                _emit_awaiting_choice()
                return
            if pol == DestOnlyModifiedPolicy.OVERWRITE_B_WITH_ORIGIN:
                queue_copy(
                    self.origin_side,
                    self.target_side,
                    o_rec,
                    op,
                    "Target edited while origin unchanged; overwrite target with origin",
                    overwriting_rec=t_rec,
                )
            elif pol == DestOnlyModifiedPolicy.TAKE_B_VERSION:
                queue_copy(
                    self.target_side,
                    self.origin_side,
                    t_rec,
                    op,
                    "Target edited while origin unchanged; write target version to origin",
                    overwriting_rec=o_rec,
                )
            elif pol == DestOnlyModifiedPolicy.KEEP_BOTH_RENAME_B:
                _rename_target_and_copy_origin(
                    cfg.b_edited_name_pattern, "target edited while origin unchanged"
                )
            elif pol == DestOnlyModifiedPolicy.KEEP_BOTH_RENAME_ORIGIN:
                _keep_target_and_copy_origin_renamed(
                    cfg.conflict_name_pattern, "target edited while origin unchanged"
                )
            elif pol == DestOnlyModifiedPolicy.KEEP_B_UNTOUCHED:
                non_exec_actions.append(
                    SyncAction(
                        action_id=next_id(),
                        seq=0,
                        op=ActionOp.SKIP,
                        side=self.target_side,
                        src_path=op,
                        dst_path=tp,
                        size=t_rec.size,
                        checksum=t_rec.checksum,
                        reason="Target edited while origin unchanged; kept target untouched",
                    )
                )
            else:
                non_exec_actions.append(
                    SyncAction(
                        action_id=next_id(),
                        seq=0,
                        op=ActionOp.MANUAL_REVIEW,
                        side=self.target_side,
                        source_side=self.origin_side,
                        src_path=op,
                        dst_path=tp,
                        size=t_rec.size,
                        checksum=t_rec.checksum,
                        reason="Target edited while origin unchanged (SKIP_AND_FLAG)",
                    )
                )
            return

        if cls == EditClassification.BOTH_MODIFIED:
            pol = cfg.both_modified_policy
            allow_b_to_origin = cfg.mode == SyncMode.TWO_WAY
            if pol == BothModifiedPolicy.ASK:
                _emit_awaiting_choice()
                return
            if pol == BothModifiedPolicy.OVERWRITE_B_WITH_ORIGIN:
                queue_copy(
                    self.origin_side,
                    self.target_side,
                    o_rec,
                    op,
                    "Both sides modified since baseline (conflict: origin wins)",
                    overwriting_rec=t_rec,
                )
            elif pol == BothModifiedPolicy.KEEP_BOTH_RENAME_B:
                _rename_target_and_copy_origin(
                    cfg.conflict_name_pattern, "both sides modified conflict"
                )
            elif pol == BothModifiedPolicy.KEEP_BOTH_RENAME_ORIGIN:
                _keep_target_and_copy_origin_renamed(
                    cfg.conflict_name_pattern, "both sides modified conflict"
                )
            elif pol == BothModifiedPolicy.KEEP_DEST_ONLY:
                if allow_b_to_origin:
                    queue_copy(
                        self.target_side,
                        self.origin_side,
                        t_rec,
                        op,
                        "Both sides modified conflict: keep target only -> copy to origin",
                        overwriting_rec=o_rec,
                    )
                else:
                    non_exec_actions.append(
                        SyncAction(
                            action_id=next_id(),
                            seq=0,
                            op=ActionOp.SKIP,
                            side=self.target_side,
                            src_path=op,
                            dst_path=tp,
                            size=t_rec.size,
                            checksum=t_rec.checksum,
                            reason="Both sides modified conflict: kept target only (do nothing)",
                        )
                    )
            elif pol == BothModifiedPolicy.PREFER_NEWER:
                _pick_by_newer("Both sides modified conflict", allow_b_to_origin)
            elif pol == BothModifiedPolicy.PREFER_LARGER:
                _pick_by_larger("Both sides modified conflict", allow_b_to_origin)
            else:
                non_exec_actions.append(
                    SyncAction(
                        action_id=next_id(),
                        seq=0,
                        op=ActionOp.MANUAL_REVIEW,
                        side=self.target_side,
                        source_side=self.origin_side,
                        src_path=op,
                        dst_path=tp,
                        size=o_rec.size,
                        checksum=o_rec.checksum,
                        reason="Both sides modified since baseline (conflict: SKIP_AND_FLAG)",
                    )
                )
            return

        # NO_BASELINE_DIFFERENT
        pol = cfg.initial_collision_policy
        allow_b_to_origin = cfg.mode == SyncMode.TWO_WAY
        if pol == InitialCollisionPolicy.ASK:
            _emit_awaiting_choice()
            return
        if pol == InitialCollisionPolicy.OVERWRITE_B_WITH_ORIGIN:
            queue_copy(
                self.origin_side,
                self.target_side,
                o_rec,
                op,
                "Different content at same path (no baseline: origin wins)",
                overwriting_rec=t_rec,
            )
        elif pol == InitialCollisionPolicy.KEEP_BOTH_RENAME_B:
            _rename_target_and_copy_origin(
                cfg.conflict_name_pattern, "initial collision without baseline"
            )
        elif pol == InitialCollisionPolicy.KEEP_BOTH_RENAME_ORIGIN:
            _keep_target_and_copy_origin_renamed(
                cfg.conflict_name_pattern, "initial collision without baseline"
            )
        elif pol == InitialCollisionPolicy.KEEP_DEST_ONLY:
            if allow_b_to_origin:
                queue_copy(
                    self.target_side,
                    self.origin_side,
                    t_rec,
                    op,
                    "Initial collision: keep target only -> copy to origin",
                    overwriting_rec=o_rec,
                )
            else:
                non_exec_actions.append(
                    SyncAction(
                        action_id=next_id(),
                        seq=0,
                        op=ActionOp.SKIP,
                        side=self.target_side,
                        src_path=op,
                        dst_path=tp,
                        size=t_rec.size,
                        checksum=t_rec.checksum,
                        reason="Initial collision: kept target only (do nothing)",
                    )
                )
        elif pol == InitialCollisionPolicy.PREFER_NEWER:
            _pick_by_newer("Initial collision without baseline", allow_b_to_origin)
        elif pol == InitialCollisionPolicy.PREFER_LARGER:
            _pick_by_larger("Initial collision without baseline", allow_b_to_origin)
        elif pol == InitialCollisionPolicy.NEVER_OVERWRITE:
            non_exec_actions.append(
                SyncAction(
                    action_id=next_id(),
                    seq=0,
                    op=ActionOp.SKIP,
                    side=self.target_side,
                    src_path=op,
                    dst_path=tp,
                    size=t_rec.size,
                    checksum=t_rec.checksum,
                    reason="Skipped existing differing file (NEVER_OVERWRITE)",
                )
            )
        else:
            non_exec_actions.append(
                SyncAction(
                    action_id=next_id(),
                    seq=0,
                    op=ActionOp.MANUAL_REVIEW,
                    side=self.target_side,
                    source_side=self.origin_side,
                    src_path=op,
                    dst_path=tp,
                    size=o_rec.size,
                    checksum=o_rec.checksum,
                    reason="Different content without baseline (SKIP_AND_FLAG)",
                )
            )

    def _plan_links(
        self,
        link_actions: list[SyncAction],
        queue_delete: Callable[[str, FileRecord, str], None],
        next_id: Callable[[], str],
    ) -> None:
        cfg = self.config
        for op, o_link in sorted(self._origin_links.items()):
            if op in self._case_collision_blocked_origin_paths:
                continue
            t_link = self._target_links.get(op)
            if t_link is not None and t_link.link_target == o_link.link_target:
                continue
            link_actions.append(
                SyncAction(
                    action_id=next_id(),
                    seq=0,
                    op=ActionOp.RECREATE_LINK,
                    side=self.target_side,
                    source_side=self.origin_side,
                    src_path=op,
                    dst_path=op,
                    link_target=o_link.link_target,
                    reason="Recreate link/shortcut on target pointing to original target",
                )
            )
        for tp, t_link in sorted(self._target_links.items()):
            if tp in self._origin_links:
                continue
            if cfg.mode == SyncMode.MIRROR:
                queue_delete(self.target_side, t_link, "Extra link on target (mirror)")
            elif cfg.mode == SyncMode.TWO_WAY:
                base = self._get_baseline_entry(tp)
                if base is not None:
                    queue_delete(
                        self.target_side,
                        t_link,
                        "Propagate link deletion from origin (two-way)",
                    )
                else:
                    link_actions.append(
                        SyncAction(
                            action_id=next_id(),
                            seq=0,
                            op=ActionOp.RECREATE_LINK,
                            side=self.origin_side,
                            source_side=self.target_side,
                            src_path=tp,
                            dst_path=tp,
                            link_target=t_link.link_target,
                            reason="Recreate link/shortcut on origin (two-way)",
                        )
                    )

    def _assemble_ordered_actions(
        self,
        rename_conflicts: list[SyncAction],
        raw_moves_target: list[tuple[str, str, int, Optional[str], Optional[float], str]],
        copies: list[SyncAction],
        link_actions: list[SyncAction],
        mtime_updates: list[SyncAction],
        deletes_target: list[SyncAction],
        deletes_origin: list[SyncAction],
        non_exec_actions: list[SyncAction],
        move_src_consumed: set[str],
        next_id: Callable[[], str],
    ) -> list[SyncAction]:
        """Emit actions in a guaranteed collision-free, cycle-free order."""
        # 1. Resolve target move cycles & case-only renames
        target_existing_keys = {
            canonical_path_key(p, self.target_manifest.case_sensitive)
            for p in self._target_files
        }
        resolved_moves = resolve_move_sequence(
            raw_moves_target,
            case_sensitive=self.target_manifest.case_sensitive,
            existing_keys=target_existing_keys,
        )
        move_actions: list[SyncAction] = []
        for src, dst, size, checksum, mtime, reason, is_temp in resolved_moves:
            move_actions.append(
                SyncAction(
                    action_id=next_id(),
                    seq=0,
                    op=ActionOp.TEMP_MOVE if is_temp else ActionOp.MOVE,
                    side=self.target_side,
                    src_path=src,
                    dst_path=dst,
                    size=size,
                    checksum=checksum,
                    mtime=mtime,
                    reason=reason,
                    is_temp_step=is_temp,
                )
            )

        # 2. Identify file-vs-dir collisions:
        #    (a) A file being deleted on side S blocks a parent directory of a new file/move ->
        #        must delete that file BEFORE CREATE_DIR.
        #    (b) An existing directory on side S occupies a path where a FILE will be written ->
        #        must remove that directory (after any child moves/deletes) BEFORE COPY/MOVE!
        needed_dirs_by_side: dict[str, set[str]] = {
            self.origin_side: set(),
            self.target_side: set(),
        }
        planned_file_dsts_by_side: dict[str, set[str]] = {
            self.origin_side: set(),
            self.target_side: set(),
        }

        for act in rename_conflicts + move_actions + copies + link_actions:
            if act.dst_path:
                planned_file_dsts_by_side[act.side].add(act.dst_path)
                for anc in ancestor_dirs(act.dst_path):
                    needed_dirs_by_side[act.side].add(anc)

        # Also preserve explicit empty directories on Origin in mirror mode
        if self.config.mode == SyncMode.MIRROR:
            for d in self._origin_dirs:
                if d not in self._target_dirs:
                    needed_dirs_by_side[self.target_side].add(d)

        # Separate pre-deletes (files occupying a needed directory path or a move dst)
        # from post-deletes.
        pre_deletes: list[SyncAction] = []
        post_deletes: list[SyncAction] = []

        target_needed_dirs = needed_dirs_by_side[self.target_side]
        origin_needed_dirs = needed_dirs_by_side[self.origin_side]
        target_move_dsts = {a.dst_path for a in move_actions if a.dst_path}

        # Directories on Target/Origin that must be removed BEFORE a file can be placed there
        dir_to_file_target = sorted(
            (d for d in self._target_dirs if d in planned_file_dsts_by_side[self.target_side]),
            key=lambda p: (-path_depth(p), p),
        )
        dir_to_file_origin = sorted(
            (d for d in self._origin_dirs if d in planned_file_dsts_by_side[self.origin_side]),
            key=lambda p: (-path_depth(p), p),
        )
        dir_to_file_target_set = set(dir_to_file_target)
        dir_to_file_origin_set = set(dir_to_file_origin)

        def _is_under_any_dir(path: str, dirs: set[str]) -> bool:
            if not dirs:
                return False
            return any(anc in dirs for anc in ancestor_dirs(path))

        pre_copy_deletes: list[SyncAction] = []

        for act in deletes_target:
            p = act.src_path or ""
            if p in target_needed_dirs or p in target_move_dsts:
                pre_deletes.append(act)
            elif _is_under_any_dir(p, dir_to_file_target_set):
                pre_copy_deletes.append(act)
            else:
                post_deletes.append(act)

        for act in deletes_origin:
            p = act.src_path or ""
            if p in origin_needed_dirs:
                pre_deletes.append(act)
            elif _is_under_any_dir(p, dir_to_file_origin_set):
                pre_copy_deletes.append(act)
            else:
                post_deletes.append(act)

        # 3. CREATE_DIR actions (shallowest first) for directories not already existing
        create_dir_actions: list[SyncAction] = []
        for side, dirs, existing_dirs in (
            (self.target_side, needed_dirs_by_side[self.target_side], self._target_dirs),
            (self.origin_side, needed_dirs_by_side[self.origin_side], self._origin_dirs),
        ):
            for d in sorted(dirs - existing_dirs, key=lambda p: (path_depth(p), p)):
                create_dir_actions.append(
                    SyncAction(
                        action_id=next_id(),
                        seq=0,
                        op=ActionOp.CREATE_DIR,
                        side=side,
                        dst_path=d,
                        reason="Create required parent directory",
                    )
                )

        # 4. Pre-copy REMOVE_DIR for directories being replaced by files (deepest first)
        pre_copy_remove_dirs: list[SyncAction] = []
        for side, dirs_all, target_dirs in (
            (self.target_side, self._target_dirs, dir_to_file_target_set),
            (self.origin_side, self._origin_dirs, dir_to_file_origin_set),
        ):
            if not target_dirs:
                continue
            to_rm = [
                d
                for d in dirs_all
                if d in target_dirs or _is_under_any_dir(d, target_dirs)
            ]
            for d in sorted(to_rm, key=lambda p: (-path_depth(p), p)):
                pre_copy_remove_dirs.append(
                    SyncAction(
                        action_id=next_id(),
                        seq=0,
                        op=ActionOp.REMOVE_DIR,
                        side=side,
                        src_path=d,
                        reason="Remove directory replaced by file of same name",
                    )
                )

        # 5. Post-run empty directory pruning (deepest first)
        remove_dir_actions: list[SyncAction] = []
        if self.config.effective_prune_empty_dirs:
            # Compute remaining files on Target after moves & deletes
            deleted_t_paths = {a.src_path for a in deletes_target if a.src_path}
            remaining_t_files = (
                (set(self._target_files.keys()) - move_src_consumed - deleted_t_paths)
                | planned_file_dsts_by_side[self.target_side]
                | set(self._target_links.keys())
            )
            occupied_t_dirs: set[str] = set()
            for p in remaining_t_files:
                for anc in ancestor_dirs(p):
                    occupied_t_dirs.add(anc)

            # Candidate dirs to prune:
            # - In MIRROR: any target dir not in origin_dirs and not occupied
            # - In TWO_WAY: dirs emptied by moves or deletes and not occupied
            if self.config.mode == SyncMode.MIRROR:
                cand_prune = self._target_dirs - self._origin_dirs - occupied_t_dirs
            else:
                emptied_ancestors: set[str] = set()
                for p in move_src_consumed | deleted_t_paths:
                    for anc in ancestor_dirs(p):
                        emptied_ancestors.add(anc)
                cand_prune = (emptied_ancestors & self._target_dirs) - occupied_t_dirs

            already_removed = {
                a.src_path for a in pre_copy_remove_dirs if a.side == self.target_side
            }
            for d in sorted(cand_prune - already_removed, key=lambda p: (-path_depth(p), p)):
                remove_dir_actions.append(
                    SyncAction(
                        action_id=next_id(),
                        seq=0,
                        op=ActionOp.REMOVE_DIR,
                        side=self.target_side,
                        src_path=d,
                        reason="Prune empty directory after moves/deletions",
                    )
                )

        # Sort COPY actions deterministically (largest first for better parallel tail latency,
        # tie-break by dst_path).
        copies.sort(key=lambda a: (-a.size, a.dst_path or ""))

        # Split moves whose destination replaces an existing directory so child moves
        # and directory removal run first, then moves targeting that vacated path run next.
        move_actions_phase1: list[SyncAction] = []
        move_actions_phase2: list[SyncAction] = []
        for ma in move_actions:
            if (
                not ma.is_temp_step
                and ma.side == self.target_side
                and ma.dst_path in dir_to_file_target_set
            ):
                move_actions_phase2.append(ma)
            else:
                move_actions_phase1.append(ma)

        # Assemble final ordered execution stream
        combined: list[SyncAction] = (
            rename_conflicts
            + pre_deletes
            + create_dir_actions
            + move_actions_phase1
            + pre_copy_deletes
            + pre_copy_remove_dirs
            + move_actions_phase2
            + copies
            + link_actions
            + mtime_updates
            + post_deletes
            + remove_dir_actions
            + non_exec_actions
        )
        for idx, act in enumerate(combined, start=1):
            act.seq = idx
        return combined

    # ---- Baseline Reconciliation ----

    def commit_results(
        self,
        plan: SyncPlan,
        results: Sequence[ActionResult],
    ) -> BaselineState:
        """Compute the new canonical BaselineState from plan + adapter ActionResults.

        Only successfully completed operations advance the baseline; failed or
        skipped items retain their prior baseline entries so retries and future
        3-way edit detection remain completely accurate.
        """
        result_by_id = {r.action_id: r for r in results}
        new_entries: dict[str, BaselineEntry] = {}
        if self.baseline is not None:
            for k, v in self.baseline.entries.items():
                new_entries[k] = BaselineEntry.from_dict(v.to_dict())

        # Start with working snapshots of A and B post-execution
        state_a: dict[str, FileRecord] = {
            p: FileRecord.from_dict(r.to_dict()) for p, r in self._all_records_for_side("A").items()
        }
        state_b: dict[str, FileRecord] = {
            p: FileRecord.from_dict(r.to_dict()) for p, r in self._all_records_for_side("B").items()
        }
        sides = {"A": state_a, "B": state_b}

        failed_paths: set[str] = set()
        just_synced_paths: set[str] = set()

        for act in plan.actions:
            if act.op in (ActionOp.CREATE_DIR, ActionOp.REMOVE_DIR, ActionOp.SKIP, ActionOp.MANUAL_REVIEW):
                if act.op == ActionOp.MANUAL_REVIEW:
                    if act.dst_path:
                        failed_paths.add(act.dst_path)
                    if act.src_path:
                        failed_paths.add(act.src_path)
                continue

            res = result_by_id.get(act.action_id)
            if res is None or not res.ok:
                if act.dst_path:
                    failed_paths.add(act.dst_path)
                if act.src_path:
                    failed_paths.add(act.src_path)
                continue

            side_map = sides[act.side]

            if act.op in (ActionOp.TEMP_MOVE, ActionOp.MOVE, ActionOp.RENAME_CONFLICT):
                old_rec = side_map.pop(act.src_path or "", None)
                if res.resulting_record is not None:
                    side_map[res.resulting_record.rel_path] = res.resulting_record
                elif act.dst_path:
                    side_map[act.dst_path] = FileRecord(
                        rel_path=act.dst_path,
                        size=old_rec.size if old_rec else act.size,
                        mtime=old_rec.mtime if old_rec else act.mtime,
                        checksum=old_rec.checksum if old_rec else act.checksum,
                        checksum_algo=old_rec.checksum_algo if old_rec else None,
                        partial_hash=old_rec.partial_hash if old_rec else None,
                        file_id=old_rec.file_id if old_rec else None,
                    )
                if act.op == ActionOp.MOVE and act.dst_path:
                    just_synced_paths.add(act.dst_path)
            elif act.op == ActionOp.COPY:
                src_map = sides[act.source_side] if act.source_side else {}
                src_rec = src_map.get(act.src_path or "")
                if res.resulting_record is not None:
                    side_map[res.resulting_record.rel_path] = res.resulting_record
                    # Backfill on-the-fly checksum learned during copy onto source record
                    if src_rec is not None and src_rec.checksum is None and res.resulting_record.checksum:
                        src_rec.checksum = res.resulting_record.checksum
                        src_rec.checksum_algo = res.resulting_record.checksum_algo
                elif act.dst_path:
                    side_map[act.dst_path] = FileRecord(
                        rel_path=act.dst_path,
                        size=src_rec.size if src_rec else act.size,
                        mtime=src_rec.mtime if src_rec else act.mtime,
                        checksum=src_rec.checksum if src_rec else act.checksum,
                        checksum_algo=src_rec.checksum_algo if src_rec else None,
                        partial_hash=src_rec.partial_hash if src_rec else None,
                    )
                if act.dst_path:
                    just_synced_paths.add(act.dst_path)
            elif act.op == ActionOp.UPDATE_MTIME:
                rec = side_map.get(act.dst_path or act.src_path or "")
                if rec is not None and act.mtime is not None:
                    rec.mtime = act.mtime
                if act.dst_path:
                    just_synced_paths.add(act.dst_path)
            elif act.op in (ActionOp.DELETE, ActionOp.ARCHIVE):
                side_map.pop(act.src_path or "", None)

        # Reconcile baseline entries for every path that is now synchronized
        # (present & identical on both A and B, or absent on both) and did not fail.
        all_paths = set(state_a.keys()) | set(state_b.keys()) | set(new_entries.keys())
        checksum_algo: Optional[str] = (
            self.baseline.checksum_algo if self.baseline else None
        )

        for p in sorted(all_paths):
            if p in failed_paths:
                continue
            ra = state_a.get(p)
            rb = state_b.get(p)
            if ra is None and rb is None:
                new_entries.pop(p, None)
            elif ra is not None and rb is not None:
                if p in just_synced_paths or self._same_content(ra, rb):
                    algo = ra.checksum_algo or rb.checksum_algo or checksum_algo
                    if algo and checksum_algo is None:
                        checksum_algo = algo
                    new_entries[p] = BaselineEntry(
                        rel_path=p,
                        size=ra.size,
                        checksum=ra.checksum or rb.checksum,
                        checksum_algo=algo,
                        partial_hash=ra.partial_hash or rb.partial_hash,
                        mtime_a=ra.mtime,
                        mtime_b=rb.mtime,
                        file_id_a=ra.file_id,
                        file_id_b=rb.file_id,
                    )
            else:
                # Present on only one side (e.g. extra file kept in TRANSFER mode,
                # or blocked deletion) -> do not falsely claim it is in sync.
                if p in new_entries and self.config.mode != SyncMode.TRANSFER:
                    # If it used to be in baseline and is now gone on one side without
                    # an error, only remove if deletion was intentionally skipped? Keep
                    # prior baseline if action was skipped so future runs still know.
                    pass

        pair_id = (
            self.baseline.pair_id
            if (self.baseline and self.baseline.pair_id)
            else f"{self._manifests['A'].root_id}::{self._manifests['B'].root_id}"
        )
        return BaselineState(
            pair_id=pair_id,
            origin_side=self.origin_side,
            checksum_algo=checksum_algo,
            synced_at=_utc_now_iso(),
            schema_version=SCHEMA_VERSION,
            entries=new_entries,
        )


# ---------------------------------------------------------------------------
# High-Level Convenience Facade & JSON Protocol Helper
# ---------------------------------------------------------------------------


class SyncEngine:
    """Stateless facade wrapping SyncSession for single-call or JSON-driven usage."""

    def analyze(
        self,
        manifest_a: SideManifest,
        manifest_b: SideManifest,
        config: Optional[SyncConfig] = None,
        baseline: Optional[BaselineState] = None,
        partial_hash_fn: Optional[
            Callable[[str, list[str]], Mapping[str, Optional[str]]]
        ] = None,
        full_hash_fn: Optional[
            Callable[[str, list[str]], Mapping[str, Optional[str]]]
        ] = None,
        checksum_algo: Optional[str] = None,
    ) -> AnalysisReport:
        session = SyncSession(manifest_a, manifest_b, config=config, baseline=baseline)
        if partial_hash_fn is not None or full_hash_fn is not None:
            session.resolve_hashes_with_callbacks(
                partial_hash_fn=partial_hash_fn,
                full_hash_fn=full_hash_fn,
                checksum_algo=checksum_algo,
            )
        return session.analyze()

    def plan(
        self,
        manifest_a: SideManifest,
        manifest_b: SideManifest,
        config: Optional[SyncConfig] = None,
        baseline: Optional[BaselineState] = None,
        partial_hash_fn: Optional[
            Callable[[str, list[str]], Mapping[str, Optional[str]]]
        ] = None,
        full_hash_fn: Optional[
            Callable[[str, list[str]], Mapping[str, Optional[str]]]
        ] = None,
        checksum_algo: Optional[str] = None,
    ) -> tuple[SyncSession, SyncPlan]:
        session = SyncSession(manifest_a, manifest_b, config=config, baseline=baseline)
        if partial_hash_fn is not None or full_hash_fn is not None:
            session.resolve_hashes_with_callbacks(
                partial_hash_fn=partial_hash_fn,
                full_hash_fn=full_hash_fn,
                checksum_algo=checksum_algo,
            )
        analysis = session.analyze()
        plan = session.build_plan(analysis)
        return session, plan


def plan_from_json_payload(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Pure JSON-in -> JSON-out entrypoint for cross-language / Android / RPC callers.

    Expects:
      {
        "manifest_a": {...},
        "manifest_b": {...},
        "config": {...},        # optional
        "baseline": {...},      # optional
        "require_hashes": true  # optional: if true and hashes are still missing, returns HashRequest
      }
    """
    ma = SideManifest.from_dict(payload["manifest_a"])
    mb = SideManifest.from_dict(payload["manifest_b"])
    cfg = SyncConfig.from_dict(payload["config"]) if payload.get("config") else SyncConfig()
    base = (
        BaselineState.from_dict(payload["baseline"])
        if payload.get("baseline")
        else None
    )
    session = SyncSession(ma, mb, config=cfg, baseline=base)
    if payload.get("require_hashes", False):
        req = session.next_hash_request()
        if not req.is_empty:
            return {"status": "hashes_needed", "hash_request": req.to_dict()}
    analysis = session.analyze()
    if payload.get("analyze_only", False):
        return {"status": "analyzed", "analysis": analysis.to_dict()}
    plan = session.build_plan(analysis)
    return {"status": "planned", "plan": plan.to_dict()}
