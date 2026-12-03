"""Hybrid rclone migration engine with mode-aware flags, JSON log parsing, and one-way checks."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
from typing import Any, Optional

try:
    from .state_db import MigrationStateDB, VERIFY_MODES, is_native_google_doc
    from .verifier import match_existing_dest_item, verify_rclone_batch
except ImportError:
    from state_db import MigrationStateDB, VERIFY_MODES, is_native_google_doc
    from verifier import match_existing_dest_item, verify_rclone_batch


def is_remote_path(path: str) -> bool:
    """Return True if path looks like an rclone remote (e.g. 'gdrive:folder'), not a Windows drive."""
    if ":" not in path:
        return False
    prefix = path.split(":", 1)[0]
    # Single-letter prefix like C:\... is a local Windows drive, not an rclone remote
    return len(prefix) > 1


def build_rclone_copy_cmd(
    source_root: str,
    dest_root: str,
    files_from_path: str,
    verify_mode: str,
    rclone_config: Optional[str] = None,
    drive_server_side: bool = True,
    transfers: int = 5,
    checkers: int = 5,
    dry_run: bool = False,
    extra_args: Optional[list[str]] = None,
) -> list[str]:
    """Build rclone copy command flags dynamically based on verify_mode."""
    if verify_mode not in VERIFY_MODES:
        raise ValueError(f"Unsupported verify_mode: {verify_mode}")

    cmd = ["rclone"]
    if rclone_config:
        cmd.extend(["--config", rclone_config])
    cmd.extend(
        [
            "copy",
            source_root,
            dest_root,
            "--files-from",
            files_from_path,
            "--use-json-log",
            "--log-level",
            "INFO",
            "--transfers",
            str(transfers),
            "--checkers",
            str(checkers),
        ]
    )

    if drive_server_side and is_remote_path(source_root) and is_remote_path(dest_root):
        cmd.append("--drive-server-side-across-configs")

    if verify_mode == "size":
        cmd.append("--size-only")
    elif verify_mode == "none":
        cmd.extend(["--ignore-existing", "--no-check-dest"])

    if dry_run:
        cmd.append("--dry-run")
    if extra_args:
        cmd.extend(extra_args)
    return cmd


def build_rclone_check_cmd(
    source_root: str,
    dest_root: str,
    files_from_path: str,
    verify_mode: str,
    rclone_config: Optional[str] = None,
    drive_server_side: bool = True,
    checkers: int = 5,
    extra_args: Optional[list[str]] = None,
) -> list[str]:
    """Build rclone check --one-way command dynamically for checksum or size mode."""
    if verify_mode == "none":
        raise ValueError("rclone check must not be invoked when verify_mode='none'.")
    if verify_mode not in VERIFY_MODES:
        raise ValueError(f"Unsupported verify_mode: {verify_mode}")

    cmd = ["rclone"]
    if rclone_config:
        cmd.extend(["--config", rclone_config])
    cmd.extend(
        [
            "check",
            source_root,
            dest_root,
            "--one-way",
            "--files-from",
            files_from_path,
            "--use-json-log",
            "--log-level",
            "NOTICE",
            "--checkers",
            str(checkers),
        ]
    )
    if drive_server_side and is_remote_path(source_root) and is_remote_path(dest_root):
        cmd.append("--drive-server-side-across-configs")
    if verify_mode == "size":
        cmd.append("--size-only")
    if extra_args:
        cmd.extend(extra_args)
    return cmd


def parse_rclone_json_log(output_text: str) -> tuple[set[str], dict[str, str]]:
    """
    Parse rclone --use-json-log lines for transferred/checked objects and per-object errors.
    Returns (succeeded_objects, failed_object_reasons).
    """
    succeeded: set[str] = set()
    failed: dict[str, str] = {}
    for line in output_text.splitlines():
        line = line.strip()
        if not line or not line.startswith("{"):
            continue
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        obj = event.get("object")
        if not obj:
            continue
        level = (event.get("level") or "").lower()
        msg = event.get("msg") or ""
        if level == "error" or "error" in msg.lower() or "differ" in msg.lower():
            failed[obj] = msg
        elif "copied" in msg.lower() or "unchanged" in msg.lower() or "ok" in msg.lower():
            succeeded.add(obj)
    return succeeded, failed


class RcloneRunner:
    """Executes rclone CLI operations for listing, copying, and one-way checking."""

    def __init__(
        self,
        rclone_config: Optional[str] = None,
        transfers: int = 5,
        checkers: int = 5,
    ) -> None:
        self.rclone_config = rclone_config
        self.transfers = transfers
        self.checkers = checkers

    def _run(self, cmd: list[str]) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False,
        )

    def lsjson(self, root_path: str, include_hashes: bool = False) -> list[dict[str, Any]]:
        cmd = ["rclone"]
        if self.rclone_config:
            cmd.extend(["--config", self.rclone_config])
        cmd.extend(["lsjson", root_path, "--recursive", "--files-only"])
        if include_hashes:
            cmd.append("--hash")
        proc = self._run(cmd)
        if proc.returncode != 0:
            raise RuntimeError(f"rclone lsjson failed ({proc.returncode}): {proc.stderr.strip()}")
        data = json.loads(proc.stdout or "[]")
        return data

    def copy_manifest(
        self,
        source_root: str,
        dest_root: str,
        rel_paths: list[str],
        verify_mode: str,
        drive_server_side: bool = True,
        dry_run: bool = False,
        extra_args: Optional[list[str]] = None,
    ) -> dict[str, Any]:
        with tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False, encoding="utf-8") as tf:
            for rel in rel_paths:
                tf.write(rel + "\n")
            manifest_path = tf.name
        try:
            cmd = build_rclone_copy_cmd(
                source_root=source_root,
                dest_root=dest_root,
                files_from_path=manifest_path,
                verify_mode=verify_mode,
                rclone_config=self.rclone_config,
                drive_server_side=drive_server_side,
                transfers=self.transfers,
                checkers=self.checkers,
                dry_run=dry_run,
                extra_args=extra_args,
            )
            proc = self._run(cmd)
            combined = f"{proc.stdout}\n{proc.stderr}"
            succeeded, failed = parse_rclone_json_log(combined)
            return {
                "returncode": proc.returncode,
                "cmd": cmd,
                "succeeded": succeeded,
                "failed": failed,
                "stderr": proc.stderr,
            }
        finally:
            if os.path.exists(manifest_path):
                os.remove(manifest_path)

    def check_one_way(
        self,
        source_root: str,
        dest_root: str,
        rel_paths: list[str],
        verify_mode: str,
        drive_server_side: bool = True,
        extra_args: Optional[list[str]] = None,
    ) -> dict[str, Any]:
        with tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False, encoding="utf-8") as tf:
            for rel in rel_paths:
                tf.write(rel + "\n")
            manifest_path = tf.name
        try:
            cmd = build_rclone_check_cmd(
                source_root=source_root,
                dest_root=dest_root,
                files_from_path=manifest_path,
                verify_mode=verify_mode,
                rclone_config=self.rclone_config,
                drive_server_side=drive_server_side,
                checkers=self.checkers,
                extra_args=extra_args,
            )
            proc = self._run(cmd)
            combined = f"{proc.stdout}\n{proc.stderr}"
            _, failed = parse_rclone_json_log(combined)
            return {
                "returncode": proc.returncode,
                "cmd": cmd,
                "failed_paths": list(failed.keys()),
                "error_summary": proc.stderr.strip(),
            }
        finally:
            if os.path.exists(manifest_path):
                os.remove(manifest_path)


def crawl_rclone_source(
    runner: RcloneRunner,
    source_root: str,
    verify_mode: str,
) -> list[dict[str, Any]]:
    """Crawl an rclone remote (or path) via rclone lsjson."""
    entries = runner.lsjson(source_root, include_hashes=(verify_mode == "checksum"))
    discovered: list[dict[str, Any]] = []
    for entry in entries:
        rel_path = entry.get("Path") or entry.get("Name")
        name = entry.get("Name") or os.path.basename(rel_path)
        mime_type = entry.get("MimeType", "")
        is_native = is_native_google_doc(mime_type)
        hashes = entry.get("Hashes") or {}
        raw_size = entry.get("Size")
        norm_size = None if (raw_size is None or int(raw_size) < 0) else int(raw_size)
        source_md5 = hashes.get("md5") if (verify_mode == "checksum" and not is_native) else None
        discovered.append(
            {
                "relative_path": rel_path,
                "name": name,
                "mime_type": mime_type,
                "is_native_doc": is_native,
                "source_id": entry.get("ID") or f"{source_root.rstrip('/')}/{rel_path}",
                "source_parent_id": source_root,
                "size": norm_size,
                "source_md5": source_md5,
                "status": "PENDING",
            }
        )
    return discovered


def _dest_item_identifier(dest_root: str, rel_path: str, entry: Optional[dict[str, Any]] = None) -> str:
    if entry and entry.get("ID"):
        return str(entry["ID"])
    if is_remote_path(dest_root):
        sep = "" if dest_root.endswith(":") else "/"
        return f"{dest_root.rstrip('/')}{sep}{rel_path}"
    return os.path.join(dest_root, rel_path)


def run_rclone_batch(
    db: MigrationStateDB,
    runner: RcloneRunner,
    batch_id: int,
    source_root: str,
    dest_root: str,
    verify_mode: Optional[str] = None,
    strict_post_batch: bool = False,
    drive_server_side: bool = True,
    resume_dedup: bool = True,
    dry_run: bool = False,
    extra_args: Optional[list[str]] = None,
) -> dict[str, Any]:
    """
    Execute or resume a batch via the hybrid rclone path.
    """
    batch = db.get_batch(batch_id)
    if not batch:
        raise ValueError(f"Batch {batch_id} not found.")

    active_mode = verify_mode or batch["verify_mode"]
    if active_mode not in VERIFY_MODES:
        raise ValueError(f"Unsupported verify_mode: {active_mode}")

    was_running = batch["status"] == "RUNNING"
    db.update_batch_status(batch_id, "RUNNING", verify_mode=active_mode)

    items = db.get_batch_items(batch_id)
    deduped_count = 0

    # Pre-copy deduplication on resumed RUNNING batches (or before copy if enabled)
    dest_by_rel: dict[str, dict[str, Any]] = {}
    if resume_dedup and (was_running or any(it["status"] == "PENDING" for it in items)):
        try:
            dest_entries = runner.lsjson(dest_root, include_hashes=(active_mode == "checksum"))
            for e in dest_entries:
                rel = e.get("Path") or e.get("Name")
                if rel:
                    dest_by_rel[rel] = e
        except Exception:
            dest_by_rel = {}

    to_copy: list[dict[str, Any]] = []
    for item in items:
        if item["status"] in ("VERIFIED", "MANUAL_REVIEW"):
            continue
        if item["status"] == "COPIED_UNVERIFIED" and active_mode == "none":
            continue

        rel = item["relative_path"]
        existing = dest_by_rel.get(rel)
        if existing and resume_dedup and (was_running or item["status"] == "PENDING"):
            match = match_existing_dest_item(item, [existing], verify_mode=active_mode)
            if match is not None:
                entry, res = match
                deduped_count += 1
                db.update_item_result(
                    item["id"],
                    status=res.status,
                    dest_id=_dest_item_identifier(dest_root, rel, entry),
                    dest_md5=res.dest_md5,
                    verified_method=res.verified_method,
                    clear_error=True,
                )
                continue
        to_copy.append(item)

    if dry_run:
        if to_copy:
            runner.copy_manifest(
                source_root=source_root,
                dest_root=dest_root,
                rel_paths=[it["relative_path"] for it in to_copy],
                verify_mode=active_mode,
                drive_server_side=drive_server_side,
                dry_run=True,
                extra_args=extra_args,
            )
        db.update_batch_status(batch_id, "PLANNED")
        return {"batch_id": batch_id, "verify_mode": active_mode, "dry_run": True, "deduped": deduped_count}

    copied_count = 0
    failed_count = 0
    if to_copy:
        rel_paths = [it["relative_path"] for it in to_copy]
        copy_res = runner.copy_manifest(
            source_root=source_root,
            dest_root=dest_root,
            rel_paths=rel_paths,
            verify_mode=active_mode,
            drive_server_side=drive_server_side,
            dry_run=False,
            extra_args=extra_args,
        )
        rc = copy_res["returncode"]
        failed_map = copy_res["failed"]
        succeeded_set = copy_res["succeeded"]

        for item in to_copy:
            rel = item["relative_path"]
            if rel in failed_map or (rc != 0 and rel not in succeeded_set):
                failed_count += 1
                db.update_item_result(
                    item["id"],
                    status="FAILED",
                    error_message=failed_map.get(rel) or copy_res.get("stderr") or f"rclone copy exited {rc}",
                )
            else:
                copied_count += 1
                dest_id = _dest_item_identifier(dest_root, rel)
                if active_mode == "none":
                    db.update_item_result(
                        item["id"],
                        status="COPIED_UNVERIFIED",
                        dest_id=dest_id,
                        verified_method="skipped",
                        clear_error=True,
                    )
                elif strict_post_batch:
                    db.update_item_result(
                        item["id"],
                        status="COPIED",
                        dest_id=dest_id,
                        clear_error=True,
                    )
                else:
                    is_native = bool(item.get("is_native_doc")) or is_native_google_doc(item.get("mime_type"))
                    method = "metadata_only" if is_native else active_mode
                    db.update_item_result(
                        item["id"],
                        status="VERIFIED",
                        dest_id=dest_id,
                        verified_method=method,
                        clear_error=True,
                    )

    if active_mode == "none":
        batch_done = db.finalize_batch_if_ready(batch_id)
        return {
            "batch_id": batch_id,
            "verify_mode": active_mode,
            "copied": copied_count,
            "deduped": deduped_count,
            "failed": failed_count,
            "batch_done": batch_done,
        }

    if strict_post_batch:
        verify_res = verify_rclone_batch(
            db=db,
            rclone_runner=runner,
            batch_id=batch_id,
            source_root=source_root,
            dest_root=dest_root,
            verify_mode=active_mode,
            is_audit=False,
            drive_server_side=drive_server_side,
            extra_args=extra_args,
        )
        return {
            "batch_id": batch_id,
            "verify_mode": active_mode,
            "copied": copied_count,
            "deduped": deduped_count,
            "failed": failed_count,
            "verification": verify_res,
            "batch_done": verify_res["batch_done"],
        }

    db.update_batch_status(batch_id, "VERIFYING")
    batch_done = db.finalize_batch_if_ready(batch_id)
    return {
        "batch_id": batch_id,
        "verify_mode": active_mode,
        "copied": copied_count,
        "deduped": deduped_count,
        "failed": failed_count,
        "batch_done": batch_done,
    }
