"""Verification, crash-recovery deduplication, and deferred audit logic."""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass
from typing import Any, Callable, Optional

try:
    from .state_db import MigrationStateDB, VERIFY_MODES, is_native_google_doc
except ImportError:
    from state_db import MigrationStateDB, VERIFY_MODES, is_native_google_doc

DRIVE_METADATA_FIELDS = "id,name,mimeType,size,md5Checksum,parents,trashed"


@dataclass
class VerificationResult:
    passed: bool
    status: str
    verified_method: str
    dest_md5: Optional[str] = None
    reason: str = ""


def compute_local_md5(file_path: str, chunk_size: int = 8 * 1024 * 1024) -> str:
    """Compute hex MD5 digest for a local file."""
    hasher = hashlib.md5()
    with open(file_path, "rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            hasher.update(chunk)
    return hasher.hexdigest()


def verify_drive_metadata(
    item: dict[str, Any],
    dest_meta: Optional[dict[str, Any]],
    verify_mode: str,
    expected_parent_id: Optional[str] = None,
) -> VerificationResult:
    """
    Evaluate Drive file metadata against an item according to verify_mode.

    Rules:
    - none: valid dest_id present -> COPIED_UNVERIFIED (verified_method='skipped')
    - size:
      - binary: dest_id exists + trashed == False + size matches -> VERIFIED (verified_method='size')
      - native Google Doc: dest_id exists + name + mimeType + parents + trashed == False -> VERIFIED ('metadata_only')
    - checksum:
      - binary: size + md5Checksum + trashed == False -> VERIFIED (verified_method='checksum')
      - native Google Doc: dest_id exists + name + mimeType + parents + trashed == False -> VERIFIED ('metadata_only')
    """
    if verify_mode not in VERIFY_MODES:
        raise ValueError(f"Unsupported verify_mode: {verify_mode}")

    if not dest_meta or not dest_meta.get("id"):
        return VerificationResult(
            passed=False,
            status="FAILED",
            verified_method="skipped" if verify_mode == "none" else verify_mode,
            reason="Missing destination metadata or dest_id.",
        )

    if verify_mode == "none":
        return VerificationResult(
            passed=True,
            status="COPIED_UNVERIFIED",
            verified_method="skipped",
            dest_md5=dest_meta.get("md5Checksum"),
            reason="HTTP 200 OK with valid dest_id (post-batch check skipped).",
        )

    if dest_meta.get("trashed", False):
        return VerificationResult(
            passed=False,
            status="FAILED",
            verified_method="metadata_only" if is_native_google_doc(item.get("mime_type")) else verify_mode,
            dest_md5=dest_meta.get("md5Checksum"),
            reason="Destination file is trashed.",
        )

    is_native = bool(item.get("is_native_doc")) or is_native_google_doc(item.get("mime_type"))
    if is_native:
        if dest_meta.get("name") != item.get("name"):
            return VerificationResult(
                passed=False,
                status="FAILED",
                verified_method="metadata_only",
                reason=f"Name mismatch: expected {item.get('name')!r}, got {dest_meta.get('name')!r}.",
            )
        if item.get("mime_type") and dest_meta.get("mimeType") != item.get("mime_type"):
            return VerificationResult(
                passed=False,
                status="FAILED",
                verified_method="metadata_only",
                reason=f"mimeType mismatch: expected {item.get('mime_type')!r}, got {dest_meta.get('mimeType')!r}.",
            )
        parent_id = expected_parent_id or item.get("dest_parent_id")
        if parent_id and parent_id not in (dest_meta.get("parents") or []):
            return VerificationResult(
                passed=False,
                status="FAILED",
                verified_method="metadata_only",
                reason=f"Parent mismatch: expected {parent_id!r} in {dest_meta.get('parents')}.",
            )
        return VerificationResult(
            passed=True,
            status="VERIFIED",
            verified_method="metadata_only",
            reason="Native Google Doc verified via metadata_only.",
        )

    # Binary file checks
    expected_size = item.get("size")
    actual_size_raw = dest_meta.get("size")
    if expected_size is not None:
        if actual_size_raw is None:
            return VerificationResult(
                passed=False,
                status="FAILED",
                verified_method=verify_mode,
                dest_md5=dest_meta.get("md5Checksum"),
                reason="Destination metadata missing size.",
            )
        if int(actual_size_raw) != int(expected_size):
            return VerificationResult(
                passed=False,
                status="FAILED",
                verified_method=verify_mode,
                dest_md5=dest_meta.get("md5Checksum"),
                reason=f"Size mismatch: expected {expected_size}, got {actual_size_raw}.",
            )

    if verify_mode == "size":
        return VerificationResult(
            passed=True,
            status="VERIFIED",
            verified_method="size",
            dest_md5=dest_meta.get("md5Checksum"),
            reason="Binary size verified.",
        )

    # verify_mode == 'checksum'
    expected_md5 = item.get("source_md5")
    actual_md5 = dest_meta.get("md5Checksum")
    if not expected_md5:
        return VerificationResult(
            passed=False,
            status="FAILED",
            verified_method="checksum",
            dest_md5=actual_md5,
            reason="Missing source_md5 for checksum verification.",
        )
    if not actual_md5:
        return VerificationResult(
            passed=False,
            status="FAILED",
            verified_method="checksum",
            reason="Destination metadata missing md5Checksum.",
        )
    if expected_md5.lower() != actual_md5.lower():
        return VerificationResult(
            passed=False,
            status="FAILED",
            verified_method="checksum",
            dest_md5=actual_md5,
            reason=f"MD5 mismatch: expected {expected_md5}, got {actual_md5}.",
        )
    return VerificationResult(
        passed=True,
        status="VERIFIED",
        verified_method="checksum",
        dest_md5=actual_md5,
        reason="Binary size + MD5 checksum verified.",
    )


def match_existing_dest_item(
    item: dict[str, Any],
    dest_entries: list[dict[str, Any]],
    verify_mode: str,
    dest_parent_id: Optional[str] = None,
) -> Optional[tuple[dict[str, Any], VerificationResult]]:
    """
    Crash Recovery / Pre-Copy Deduplication match against destination folder listing.

    - checksum: existing file matches only if name, mimeType (when present), and md5Checksum match
      (or metadata match for native Google Docs).
    - size: existing file matches if name, mimeType (when present), and size match.
    - none: existing file matches if name and mimeType (when present) exist in dest_parent_id.
    """
    if verify_mode not in VERIFY_MODES:
        raise ValueError(f"Unsupported verify_mode: {verify_mode}")

    is_native = bool(item.get("is_native_doc")) or is_native_google_doc(item.get("mime_type"))
    item_name = item.get("name")
    item_mime = item.get("mime_type")

    for entry in dest_entries:
        if entry.get("trashed", False):
            continue
        entry_name = entry.get("name") or entry.get("Name")
        if entry_name != item_name:
            continue

        entry_mime = entry.get("mimeType") or entry.get("MimeType")
        if item_mime and entry_mime and entry_mime != item_mime:
            continue

        if verify_mode == "none":
            dest_id = entry.get("id") or entry.get("ID") or entry.get("Path") or entry_name
            return (
                entry,
                VerificationResult(
                    passed=True,
                    status="COPIED_UNVERIFIED",
                    verified_method="skipped",
                    dest_md5=entry.get("md5Checksum"),
                    reason="Pre-copy deduplication match (name + mimeType) under none mode.",
                ),
            )

        # Native Google Docs under size/checksum
        if is_native:
            parents = entry.get("parents")
            if dest_parent_id and parents is not None and dest_parent_id not in parents:
                continue
            return (
                entry,
                VerificationResult(
                    passed=True,
                    status="VERIFIED",
                    verified_method="metadata_only",
                    reason="Pre-copy deduplication match for native Google Doc.",
                ),
            )

        # Binary size check (applies to both 'size' and 'checksum')
        entry_size = entry.get("size") if "size" in entry else entry.get("Size")
        if item.get("size") is not None:
            if entry_size is None or int(entry_size) != int(item["size"]):
                continue

        if verify_mode == "size":
            return (
                entry,
                VerificationResult(
                    passed=True,
                    status="VERIFIED",
                    verified_method="size",
                    dest_md5=entry.get("md5Checksum") or (entry.get("Hashes") or {}).get("md5"),
                    reason="Pre-copy deduplication match (name + mimeType + size).",
                ),
            )

        # verify_mode == 'checksum'
        entry_md5 = entry.get("md5Checksum") or (entry.get("Hashes") or {}).get("md5")
        source_md5 = item.get("source_md5")
        if source_md5 and entry_md5 and source_md5.lower() == entry_md5.lower():
            return (
                entry,
                VerificationResult(
                    passed=True,
                    status="VERIFIED",
                    verified_method="checksum",
                    dest_md5=entry_md5,
                    reason="Pre-copy deduplication match (name + mimeType + md5Checksum).",
                ),
            )

    return None


def verify_drive_batch(
    db: MigrationStateDB,
    drive_client: Any,
    batch_id: int,
    verify_mode: Optional[str] = None,
    is_audit: bool = False,
    use_folder_list: bool = False,
) -> dict[str, Any]:
    """
    Verify (or audit) a batch against Google Drive API v3.

    - In non-audit mode with verify_mode='none', skips all Drive API calls and marks DONE.
    - In audit mode (e.g. upgrading COPIED_UNVERIFIED -> VERIFIED under checksum/size),
      fetches missing source_md5 on demand when verify_mode='checksum' and checks dest_id.
    - Supports either per-item files.get(dest_id) or single paginated files.list per dest_parent_id.
    """
    batch = db.get_batch(batch_id)
    if not batch:
        raise ValueError(f"Batch {batch_id} not found.")

    active_mode = verify_mode or batch["verify_mode"]
    if active_mode not in VERIFY_MODES:
        raise ValueError(f"Unsupported verify_mode: {active_mode}")

    if active_mode == "none" and not is_audit:
        db.finalize_batch_if_ready(batch_id)
        return {"batch_id": batch_id, "verify_mode": active_mode, "checked": 0, "skipped": True}

    if not is_audit:
        db.update_batch_status(batch_id, "VERIFYING")

    items = db.get_batch_items(batch_id)
    if is_audit:
        target_items = [
            it for it in items if it["status"] in ("COPIED_UNVERIFIED", "COPIED", "FAILED")
        ]
    else:
        target_items = [
            it for it in items if it["status"] in ("COPIED", "COPIED_UNVERIFIED")
        ]

    # Cache folder listings if use_folder_list is requested
    folder_cache: dict[str, dict[str, dict[str, Any]]] = {}
    if use_folder_list:
        parent_ids = {it["dest_parent_id"] for it in target_items if it.get("dest_parent_id")}
        for pid in parent_ids:
            entries = drive_client.list_folder(pid)
            folder_cache[pid] = {e["id"]: e for e in entries if e.get("id")}

    checked = 0
    passed_count = 0
    failed_count = 0

    for item in target_items:
        checked += 1
        dest_id = item.get("dest_id")
        if not dest_id:
            failed_count += 1
            db.update_item_result(
                item["id"],
                status="FAILED",
                error_message="Cannot verify item without dest_id.",
            )
            continue

        # On-demand source_md5 backfill during deferred audit when original run skipped MD5
        source_md5 = item.get("source_md5")
        is_native = bool(item.get("is_native_doc")) or is_native_google_doc(item.get("mime_type"))
        if active_mode == "checksum" and not is_native and not source_md5:
            src_id = item.get("source_id")
            if src_id and os.path.isfile(src_id):
                source_md5 = compute_local_md5(src_id)
            elif src_id:
                src_meta = drive_client.get_file_metadata(src_id)
                source_md5 = src_meta.get("md5Checksum") if src_meta else None
            if source_md5:
                item = {**item, "source_md5": source_md5}

        dest_meta: Optional[dict[str, Any]] = None
        parent_id = item.get("dest_parent_id")
        if use_folder_list and parent_id in folder_cache:
            dest_meta = folder_cache[parent_id].get(dest_id)
        if dest_meta is None:
            dest_meta = drive_client.get_file_metadata(dest_id)

        result = verify_drive_metadata(
            item, dest_meta, verify_mode=active_mode, expected_parent_id=parent_id
        )
        if result.passed:
            passed_count += 1
            db.update_item_result(
                item["id"],
                status=result.status,
                dest_md5=result.dest_md5,
                source_md5=source_md5,
                verified_method=result.verified_method,
                clear_error=True,
            )
        else:
            failed_count += 1
            db.update_item_result(
                item["id"],
                status=result.status,
                dest_md5=result.dest_md5,
                source_md5=source_md5,
                verified_method=result.verified_method,
                error_message=result.reason,
            )

    if is_audit:
        # Update batch verify_mode to reflect the audited level once verified
        db.update_batch_status(
            batch_id,
            "VERIFYING",
            verify_mode=active_mode,
        )

    final_ok = db.finalize_batch_if_ready(batch_id)
    return {
        "batch_id": batch_id,
        "verify_mode": active_mode,
        "checked": checked,
        "passed": passed_count,
        "failed": failed_count,
        "batch_done": final_ok,
    }


def verify_rclone_batch(
    db: MigrationStateDB,
    rclone_runner: Any,
    batch_id: int,
    source_root: str,
    dest_root: str,
    verify_mode: Optional[str] = None,
    is_audit: bool = False,
    drive_server_side: bool = True,
    extra_args: Optional[list[str]] = None,
) -> dict[str, Any]:
    """
    Run post-batch rclone check --one-way (skipped completely under verify_mode='none').
    """
    batch = db.get_batch(batch_id)
    if not batch:
        raise ValueError(f"Batch {batch_id} not found.")

    active_mode = verify_mode or batch["verify_mode"]
    if active_mode not in VERIFY_MODES:
        raise ValueError(f"Unsupported verify_mode: {active_mode}")

    if active_mode == "none" and not is_audit:
        db.finalize_batch_if_ready(batch_id)
        return {"batch_id": batch_id, "verify_mode": active_mode, "checked": 0, "skipped": True}

    if not is_audit:
        db.update_batch_status(batch_id, "VERIFYING")

    items = db.get_batch_items(batch_id)
    check_items = [
        it
        for it in items
        if it["status"] in ("COPIED", "COPIED_UNVERIFIED", "FAILED")
    ]
    if not check_items:
        if is_audit:
            db.update_batch_status(batch_id, "VERIFYING", verify_mode=active_mode)
        final_ok = db.finalize_batch_if_ready(batch_id)
        return {
            "batch_id": batch_id,
            "verify_mode": active_mode,
            "checked": 0,
            "passed": 0,
            "failed": 0,
            "batch_done": final_ok,
        }

    rel_paths = [it["relative_path"] for it in check_items]
    check_res = rclone_runner.check_one_way(
        source_root=source_root,
        dest_root=dest_root,
        rel_paths=rel_paths,
        verify_mode=active_mode,
        drive_server_side=drive_server_side,
        extra_args=extra_args,
    )

    failed_paths = set(check_res.get("failed_paths", []))
    overall_ok = bool(check_res.get("returncode", 1) == 0)

    passed_count = 0
    failed_count = 0
    for item in check_items:
        rel = item["relative_path"]
        is_native = bool(item.get("is_native_doc")) or is_native_google_doc(item.get("mime_type"))
        method = "metadata_only" if is_native else active_mode
        if rel in failed_paths or (not overall_ok and not failed_paths):
            failed_count += 1
            db.update_item_result(
                item["id"],
                status="FAILED",
                verified_method=method,
                error_message=check_res.get("error_summary", "rclone check --one-way failed."),
            )
        else:
            passed_count += 1
            db.update_item_result(
                item["id"],
                status="VERIFIED",
                verified_method=method,
                clear_error=True,
            )

    if is_audit:
        db.update_batch_status(batch_id, "VERIFYING", verify_mode=active_mode)

    final_ok = db.finalize_batch_if_ready(batch_id)
    return {
        "batch_id": batch_id,
        "verify_mode": active_mode,
        "checked": len(check_items),
        "passed": passed_count,
        "failed": failed_count,
        "batch_done": final_ok,
    }
