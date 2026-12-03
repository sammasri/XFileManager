"""CLI and programmatic orchestrator for Google Drive / Shared Drive migrations."""

from __future__ import annotations

import argparse
import json
import os
from typing import Any, Optional

try:
    from .drive_engine import (
        DriveAPIClient,
        crawl_drive_source,
        crawl_local_source,
        run_drive_batch,
    )
    from .rclone_engine import (
        RcloneRunner,
        crawl_rclone_source,
        is_remote_path,
        run_rclone_batch,
    )
    from .state_db import (
        MigrationStateDB,
        ThrottledProgress,
        VERIFY_MODES,
        classify_google_doc,
        compute_job_baseline,
        resolve_verify_mode,
        split_items_into_batches,
    )
    from .verifier import verify_drive_batch, verify_rclone_batch
except ImportError:
    from drive_engine import (
        DriveAPIClient,
        crawl_drive_source,
        crawl_local_source,
        run_drive_batch,
    )
    from rclone_engine import (
        RcloneRunner,
        crawl_rclone_source,
        is_remote_path,
        run_rclone_batch,
    )
    from state_db import (
        MigrationStateDB,
        ThrottledProgress,
        VERIFY_MODES,
        classify_google_doc,
        compute_job_baseline,
        resolve_verify_mode,
        split_items_into_batches,
    )
    from verifier import verify_drive_batch, verify_rclone_batch


def detect_engine(source: str, dest: str, engine: str = "auto") -> str:
    """Resolve execution engine ('drive_api' or 'rclone')."""
    if engine and engine != "auto":
        if engine not in ("drive_api", "rclone"):
            raise ValueError(f"Unsupported engine '{engine}'. Choose 'auto', 'drive_api', or 'rclone'.")
        return engine
    if is_remote_path(source) or is_remote_path(dest):
        return "rclone"
    return "drive_api"


def chunk_items(items: list[dict[str, Any]], batch_size: int) -> list[list[dict[str, Any]]]:
    if batch_size <= 0:
        raise ValueError("batch_size must be > 0")
    return [items[i : i + batch_size] for i in range(0, len(items), batch_size)]


def summarize_plan_items(
    items: list[dict[str, Any]], engine: str, preserve_sharing: bool
) -> dict[str, Any]:
    """Summarize native Google Docs/Sheets/Slides, binary files, shared items, and warnings during Plan."""
    breakdown = {
        "documents": 0,
        "spreadsheets": 0,
        "presentations": 0,
        "other_native": 0,
        "binary_files": 0,
        "manual_review": 0,
        "shared_items": 0,
    }
    for it in items:
        if it.get("status") == "MANUAL_REVIEW":
            breakdown["manual_review"] += 1
        if it.get("permissions"):
            breakdown["shared_items"] += 1
        kind = classify_google_doc(it.get("mime_type"))
        if kind == "document":
            breakdown["documents"] += 1
        elif kind == "spreadsheet":
            breakdown["spreadsheets"] += 1
        elif kind == "presentation":
            breakdown["presentations"] += 1
        elif kind == "other_native":
            breakdown["other_native"] += 1
        else:
            breakdown["binary_files"] += 1

    warnings: list[str] = []
    native_total = (
        breakdown["documents"]
        + breakdown["spreadsheets"]
        + breakdown["presentations"]
        + breakdown["other_native"]
    )
    if engine == "rclone":
        if native_total > 0:
            warnings.append(
                f"Found {native_total} native Google Docs/Sheets/Slides. rclone exports them to Office formats rather than copying native Google Workspace files; use drive_api to preserve native format."
            )
        if preserve_sharing:
            warnings.append(
                "rclone does not replicate Google Drive email sharing permissions; use drive_api with --preserve-sharing to copy shares."
            )
    return {"breakdown": breakdown, "warnings": warnings}


def plan_migration(
    source: str,
    dest: str,
    db_path: str = "migration_state.db",
    engine: str = "auto",
    verify_mode: str = "auto",
    batch_size: int = 100,
    batch_size_limit: str = "",
    auto_split: bool = True,
    strict_post_batch: bool = False,
    drive_server_side: bool = True,
    preserve_sharing: bool = True,
    notify_shared_users: bool = False,
    credentials_file: Optional[str] = None,
    rclone_config: Optional[str] = None,
    drive_client: Optional[DriveAPIClient] = None,
    rclone_runner: Optional[RcloneRunner] = None,
    progress: Optional[ThrottledProgress] = None,
) -> dict[str, Any]:
    """Crawl source, prepare Google Docs/Sheets/Slides + sharing permissions, and create planned batches."""
    resolved_engine = detect_engine(source, dest, engine)
    is_local = os.path.exists(source) and not is_remote_path(source)
    resolved_mode = resolve_verify_mode(verify_mode, is_local_source=is_local)

    db = MigrationStateDB(db_path)
    if resolved_engine == "drive_api":
        client = drive_client or DriveAPIClient.from_credentials(credentials_file)
        if is_local:
            items = crawl_local_source(source, verify_mode=resolved_mode, progress=progress)
        else:
            items = crawl_drive_source(
                client, source, verify_mode=resolved_mode, preserve_sharing=preserve_sharing, progress=progress
            )
    else:
        runner = rclone_runner or RcloneRunner(rclone_config=rclone_config)
        if is_local:
            items = crawl_local_source(source, verify_mode=resolved_mode, progress=progress)
        else:
            if progress is not None:
                progress.update(phase="Preparing (rclone lsjson)", current=source, force=True)
            items = crawl_rclone_source(runner, source, verify_mode=resolved_mode)
            if progress is not None:
                progress.update(
                    phase="Preparing (rclone lsjson)",
                    items=len(items),
                    total_bytes=sum(int(i.get("size") or 0) for i in items),
                    current="complete",
                    force=True,
                )

    prep = summarize_plan_items(items, resolved_engine, preserve_sharing)
    chunks = split_items_into_batches(
        items,
        batch_size=batch_size,
        batch_size_limit=batch_size_limit,
        auto_split=auto_split,
    )
    baseline = compute_job_baseline(items, total_batches=len(chunks))

    job_options = {
        "verify_mode": resolved_mode,
        "batch_size": batch_size,
        "batch_size_limit": batch_size_limit,
        "auto_split": bool(auto_split),
        "strict_post_batch": bool(strict_post_batch),
        "drive_server_side": bool(drive_server_side),
        "preserve_sharing": bool(preserve_sharing),
        "notify_shared_users": bool(notify_shared_users),
        "baseline": baseline,
    }
    job_id = db.create_job(
        source_root=source,
        dest_root=dest,
        engine=resolved_engine,
        verify_mode=resolved_mode,
        is_local_source=is_local,
        options=job_options,
    )

    batches_created: list[int] = []
    for idx, chunk in enumerate(chunks, start=1):
        bid = db.create_batch(
            job_id=job_id,
            batch_number=idx,
            engine=resolved_engine,
            verify_mode=resolved_mode,
            source_root=source,
            dest_root=dest,
            status="PLANNED",
        )
        db.add_items(bid, chunk)
        batches_created.append(bid)

    return {
        "job_id": job_id,
        "engine": resolved_engine,
        "verify_mode": resolved_mode,
        "auto_split": bool(auto_split),
        "batch_size_limit": batch_size_limit,
        "preserve_sharing": bool(preserve_sharing),
        "total_items": len(items),
        "baseline": baseline,
        "preparation": prep,
        "batch_ids": batches_created,
    }


def apply_job_options_policy(
    db: MigrationStateDB,
    job: dict[str, Any],
    requested_options: dict[str, Any],
    override_job_settings: bool = False,
    update_job_settings: bool = False,
) -> dict[str, Any]:
    """
    Resolve effective job options against saved job['options']:
    - override_job_settings=False and update_job_settings=False: use saved job options.
    - override_job_settings=True and update_job_settings=False: use requested_options for this run only.
    - update_job_settings=True: apply requested_options and persist them permanently in the job.
    """
    saved = dict(job.get("options") or {})
    if "verify_mode" not in saved:
        saved["verify_mode"] = job.get("verify_mode", "checksum")

    if not override_job_settings and not update_job_settings:
        return saved

    merged = dict(saved)
    for k, v in requested_options.items():
        if v is not None:
            merged[k] = v

    if update_job_settings:
        db.update_job_options(
            job["id"],
            merged,
            verify_mode=merged.get("verify_mode"),
        )
    return merged


def execute_batches(
    db: MigrationStateDB,
    job_id: Optional[int] = None,
    verify_mode: Optional[str] = None,
    strict_post_batch: Optional[bool] = None,
    drive_server_side: Optional[bool] = None,
    preserve_sharing: Optional[bool] = None,
    notify_shared_users: Optional[bool] = None,
    override_job_settings: bool = False,
    update_job_settings: bool = False,
    single_batch: bool = False,
    export_json_path: Optional[str] = None,
    dry_run: bool = False,
    credentials_file: Optional[str] = None,
    rclone_config: Optional[str] = None,
    drive_client: Optional[DriveAPIClient] = None,
    rclone_runner: Optional[RcloneRunner] = None,
    progress: Optional[ThrottledProgress] = None,
) -> dict[str, Any]:
    """
    Run/resume batches sequentially, enforcing the Batch Advancement Gate:
    batch_N+1 starts only after batch_N reaches DONE.
    """
    target_job_id = job_id
    if target_job_id is None:
        latest = db.get_latest_job()
        if not latest:
            raise ValueError("No migration jobs found in state database.")
        target_job_id = latest["id"]

    job = db.get_job(target_job_id)
    if not job:
        raise ValueError(f"Job {target_job_id} not found.")

    effective_opts = apply_job_options_policy(
        db=db,
        job=job,
        requested_options={
            "verify_mode": verify_mode,
            "strict_post_batch": strict_post_batch,
            "drive_server_side": drive_server_side,
            "preserve_sharing": preserve_sharing,
            "notify_shared_users": notify_shared_users,
        },
        override_job_settings=override_job_settings,
        update_job_settings=update_job_settings,
    )
    eff_mode_override = effective_opts.get("verify_mode") if (override_job_settings or update_job_settings or verify_mode) else None
    eff_strict = bool(effective_opts.get("strict_post_batch", False))
    eff_server_side = bool(effective_opts.get("drive_server_side", True))
    eff_preserve_sharing = bool(effective_opts.get("preserve_sharing", True))
    eff_notify_users = bool(effective_opts.get("notify_shared_users", False))

    batches = db.list_batches(job_id=target_job_id)
    results: list[dict[str, Any]] = []
    halted_at_batch: Optional[int] = None

    for batch in batches:
        if batch["status"] == "DONE":
            ok, _ = db.can_advance_batch(batch["id"])
            if ok:
                continue

        active_mode = eff_mode_override or batch["verify_mode"]
        engine = batch["engine"]
        if engine == "drive_api":
            client = drive_client or DriveAPIClient.from_credentials(credentials_file)
            res = run_drive_batch(
                db=db,
                drive_client=client,
                batch_id=batch["id"],
                dest_root_id=batch["dest_root"] or job["dest_root"],
                verify_mode=active_mode,
                strict_post_batch=eff_strict,
                preserve_sharing=eff_preserve_sharing,
                notify_shared_users=eff_notify_users,
                resume_dedup=True,
                dry_run=dry_run,
                progress=progress,
            )
        else:
            runner = rclone_runner or RcloneRunner(rclone_config=rclone_config)
            res = run_rclone_batch(
                db=db,
                runner=runner,
                batch_id=batch["id"],
                source_root=batch["source_root"] or job["source_root"],
                dest_root=batch["dest_root"] or job["dest_root"],
                verify_mode=active_mode,
                strict_post_batch=eff_strict,
                drive_server_side=eff_server_side,
                resume_dedup=True,
                dry_run=dry_run,
            )
        results.append(res)

        if dry_run:
            if single_batch:
                break
            continue

        can_advance, reason = db.can_advance_batch(batch["id"])
        if not can_advance:
            halted_at_batch = batch["id"]
            results[-1]["gate_blocked_reason"] = reason
            break

        if single_batch:
            break

    exported_info = None
    if export_json_path:
        exported_info = db.export_to_json(json_path=export_json_path, job_id=target_job_id)

    consistency_report = db.get_consistency_report(target_job_id)

    return {
        "job_id": target_job_id,
        "effective_options": effective_opts,
        "batches_processed": results,
        "halted_at_batch": halted_at_batch,
        "exported_json": exported_info,
        "consistency_report": consistency_report,
    }


def run_migration(
    source: str,
    dest: str,
    db_path: str = "migration_state.db",
    engine: str = "auto",
    verify_mode: str = "auto",
    batch_size: int = 100,
    batch_size_limit: str = "",
    auto_split: bool = True,
    strict_post_batch: bool = False,
    drive_server_side: bool = True,
    preserve_sharing: bool = True,
    notify_shared_users: bool = False,
    single_batch: bool = False,
    export_json_path: Optional[str] = None,
    dry_run: bool = False,
    credentials_file: Optional[str] = None,
    rclone_config: Optional[str] = None,
    drive_client: Optional[DriveAPIClient] = None,
    rclone_runner: Optional[RcloneRunner] = None,
    progress: Optional[ThrottledProgress] = None,
) -> dict[str, Any]:
    """Plan and execute a migration end-to-end."""
    plan_info = plan_migration(
        source=source,
        dest=dest,
        db_path=db_path,
        engine=engine,
        verify_mode=verify_mode,
        batch_size=batch_size,
        batch_size_limit=batch_size_limit,
        auto_split=auto_split,
        strict_post_batch=strict_post_batch,
        drive_server_side=drive_server_side,
        preserve_sharing=preserve_sharing,
        notify_shared_users=notify_shared_users,
        credentials_file=credentials_file,
        rclone_config=rclone_config,
        drive_client=drive_client,
        rclone_runner=rclone_runner,
        progress=progress,
    )
    db = MigrationStateDB(db_path)
    exec_info = execute_batches(
        db=db,
        job_id=plan_info["job_id"],
        verify_mode=plan_info["verify_mode"],
        strict_post_batch=strict_post_batch,
        drive_server_side=drive_server_side,
        preserve_sharing=preserve_sharing,
        notify_shared_users=notify_shared_users,
        override_job_settings=True,
        single_batch=single_batch,
        export_json_path=export_json_path,
        dry_run=dry_run,
        credentials_file=credentials_file,
        rclone_config=rclone_config,
        drive_client=drive_client,
        rclone_runner=rclone_runner,
        progress=progress,
    )
    return {"plan": plan_info, "execution": exec_info}


def audit_batches(
    db_path: str = "migration_state.db",
    batch_id: Optional[int] = None,
    job_id: Optional[int] = None,
    all_unverified: bool = False,
    verify_mode: str = "checksum",
    use_folder_list: bool = False,
    drive_server_side: bool = True,
    credentials_file: Optional[str] = None,
    rclone_config: Optional[str] = None,
    drive_client: Optional[DriveAPIClient] = None,
    rclone_runner: Optional[RcloneRunner] = None,
) -> dict[str, Any]:
    """
    Standalone deferred audit command:
    Upgrades COPIED_UNVERIFIED (or failed/copied) batches to VERIFIED without blocking active transfers.
    """
    if verify_mode not in VERIFY_MODES or verify_mode == "none":
        raise ValueError("Audit --verify-mode must be 'checksum' or 'size'.")

    db = MigrationStateDB(db_path)
    target_batches: list[dict[str, Any]] = []
    if batch_id is not None:
        b = db.get_batch(batch_id)
        if not b:
            raise ValueError(f"Batch {batch_id} not found.")
        target_batches = [b]
    elif all_unverified:
        unverified = db.get_unverified_items()
        seen_ids = sorted({it["batch_id"] for it in unverified})
        target_batches = [b for bid in seen_ids if (b := db.get_batch(bid)) is not None]
    else:
        target_batches = db.list_batches(job_id=job_id)

    audit_results: list[dict[str, Any]] = []
    for batch in target_batches:
        if batch["engine"] == "drive_api":
            client = drive_client or DriveAPIClient.from_credentials(credentials_file)
            res = verify_drive_batch(
                db=db,
                drive_client=client,
                batch_id=batch["id"],
                verify_mode=verify_mode,
                is_audit=True,
                use_folder_list=use_folder_list,
            )
        else:
            runner = rclone_runner or RcloneRunner(rclone_config=rclone_config)
            res = verify_rclone_batch(
                db=db,
                rclone_runner=runner,
                batch_id=batch["id"],
                source_root=batch["source_root"],
                dest_root=batch["dest_root"],
                verify_mode=verify_mode,
                is_audit=True,
                drive_server_side=drive_server_side,
            )
        audit_results.append(res)

    return {"verify_mode": verify_mode, "audited_batches": audit_results}


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Google Drive / Shared Drive & rclone batch migration manager"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def _add_common_flags(p: argparse.ArgumentParser) -> None:
        p.add_argument("--db", default="migration_state.db", help="Path to SQLite state DB")
        p.add_argument(
            "--verify-mode",
            default="auto",
            choices=["auto", "checksum", "size", "none"],
            help="Verification mode (default: auto -> checksum for Drive-to-Drive, size for local-to-Drive)",
        )
        p.add_argument("--credentials", default=None, help="Google Service Account or OAuth JSON path")
        p.add_argument("--rclone-config", default=None, help="Path to rclone.conf")

    p_plan = sub.add_parser("plan", help="Crawl source and plan batches into SQLite")
    _add_common_flags(p_plan)
    p_plan.add_argument("--source", required=True, help="Source Drive folder ID, local path, or rclone remote:path")
    p_plan.add_argument("--dest", required=True, help="Destination Shared Drive/folder ID or rclone remote:path")
    p_plan.add_argument("--engine", default="auto", choices=["auto", "drive_api", "rclone"])
    p_plan.add_argument("--batch-size", type=int, default=100)
    p_plan.add_argument("--batch-size-limit", default="", help="Max bytes per batch, e.g. '50 GB'")
    p_plan.add_argument("--no-auto-split", action="store_true", help="Keep all items in a single batch")
    p_plan.add_argument("--no-preserve-sharing", action="store_true", help="Do not capture/replicate source email shares")
    p_plan.add_argument("--notify-shared-users", action="store_true", help="Send Drive notification emails when re-sharing")

    p_run = sub.add_parser("run", help="Plan (if --source/--dest given) and execute batches")
    _add_common_flags(p_run)
    p_run.add_argument("--source", default=None)
    p_run.add_argument("--dest", default=None)
    p_run.add_argument("--job-id", type=int, default=None)
    p_run.add_argument("--engine", default="auto", choices=["auto", "drive_api", "rclone"])
    p_run.add_argument("--batch-size", type=int, default=100)
    p_run.add_argument("--batch-size-limit", default="")
    p_run.add_argument("--no-auto-split", action="store_true")
    p_run.add_argument("--no-preserve-sharing", action="store_true")
    p_run.add_argument("--notify-shared-users", action="store_true")
    p_run.add_argument("--strict-post-batch", action="store_true")
    p_run.add_argument("--no-server-side", action="store_true")
    p_run.add_argument("--override-job-settings", action="store_true")
    p_run.add_argument("--update-job-settings", action="store_true")
    p_run.add_argument("--single-batch", action="store_true")
    p_run.add_argument("--export-json", default=None)
    p_run.add_argument("--dry-run", action="store_true")

    p_resume = sub.add_parser("resume", help="Resume an interrupted job with pre-copy deduplication")
    _add_common_flags(p_resume)
    p_resume.add_argument("--job-id", type=int, default=None)
    p_resume.add_argument("--no-preserve-sharing", action="store_true")
    p_resume.add_argument("--notify-shared-users", action="store_true")
    p_resume.add_argument("--strict-post-batch", action="store_true")
    p_resume.add_argument("--no-server-side", action="store_true")
    p_resume.add_argument("--override-job-settings", action="store_true")
    p_resume.add_argument("--update-job-settings", action="store_true")
    p_resume.add_argument("--single-batch", action="store_true")
    p_resume.add_argument("--export-json", default=None)
    p_resume.add_argument("--dry-run", action="store_true")

    p_audit = sub.add_parser("audit", help="Deferred verification of COPIED_UNVERIFIED batches")
    _add_common_flags(p_audit)
    p_audit.add_argument("--batch-id", type=int, default=None)
    p_audit.add_argument("--job-id", type=int, default=None)
    p_audit.add_argument("--all-unverified", action="store_true")
    p_audit.add_argument("--use-folder-list", action="store_true")
    p_audit.add_argument("--no-server-side", action="store_true")

    p_status = sub.add_parser("status", help="Show job, batch, and item verification summary")
    p_status.add_argument("--db", default="migration_state.db")
    p_status.add_argument("--job-id", type=int, default=None)

    p_report = sub.add_parser("report", help="Print data consistency report and error file documentation")
    p_report.add_argument("--db", default="migration_state.db")
    p_report.add_argument("--job-id", type=int, default=None)

    p_export = sub.add_parser("export-json", help="Export SQLite state to JSON for Colab notebook")
    p_export.add_argument("--db", default="migration_state.db")
    p_export.add_argument("--out", default="migration_state.json")
    p_export.add_argument("--job-id", type=int, default=None)

    p_import = sub.add_parser("import-json", help="Import JSON state from Colab into SQLite")
    p_import.add_argument("--db", default="migration_state.db")
    p_import.add_argument("--in", dest="json_in", required=True)
    p_import.add_argument("--replace", action="store_true")

    return parser


def main(argv: Optional[list[str]] = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    cli_progress = ThrottledProgress(interval_sec=2.0)

    if args.command == "plan":
        out = plan_migration(
            source=args.source,
            dest=args.dest,
            db_path=args.db,
            engine=args.engine,
            verify_mode=args.verify_mode,
            batch_size=args.batch_size,
            batch_size_limit=args.batch_size_limit,
            auto_split=not args.no_auto_split,
            preserve_sharing=not args.no_preserve_sharing,
            notify_shared_users=args.notify_shared_users,
            credentials_file=args.credentials,
            rclone_config=args.rclone_config,
            progress=cli_progress,
        )
    elif args.command == "run":
        if args.source and args.dest:
            out = run_migration(
                source=args.source,
                dest=args.dest,
                db_path=args.db,
                engine=args.engine,
                verify_mode=args.verify_mode,
                batch_size=args.batch_size,
                batch_size_limit=args.batch_size_limit,
                auto_split=not args.no_auto_split,
                strict_post_batch=args.strict_post_batch,
                drive_server_side=not args.no_server_side,
                preserve_sharing=not args.no_preserve_sharing,
                notify_shared_users=args.notify_shared_users,
                single_batch=args.single_batch,
                export_json_path=args.export_json,
                dry_run=args.dry_run,
                credentials_file=args.credentials,
                rclone_config=args.rclone_config,
                progress=cli_progress,
            )
        else:
            db = MigrationStateDB(args.db)
            override_mode = None if args.verify_mode == "auto" else args.verify_mode
            out = execute_batches(
                db=db,
                job_id=args.job_id,
                verify_mode=override_mode,
                strict_post_batch=args.strict_post_batch,
                drive_server_side=not args.no_server_side,
                preserve_sharing=(False if args.no_preserve_sharing else None),
                notify_shared_users=(True if args.notify_shared_users else None),
                override_job_settings=args.override_job_settings,
                update_job_settings=args.update_job_settings,
                single_batch=args.single_batch,
                export_json_path=args.export_json,
                dry_run=args.dry_run,
                credentials_file=args.credentials,
                rclone_config=args.rclone_config,
                progress=cli_progress,
            )
    elif args.command == "resume":
        db = MigrationStateDB(args.db)
        override_mode = None if args.verify_mode == "auto" else args.verify_mode
        out = execute_batches(
            db=db,
            job_id=args.job_id,
            verify_mode=override_mode,
            strict_post_batch=args.strict_post_batch,
            drive_server_side=not args.no_server_side,
            preserve_sharing=(False if args.no_preserve_sharing else None),
            notify_shared_users=(True if args.notify_shared_users else None),
            override_job_settings=args.override_job_settings,
            update_job_settings=args.update_job_settings,
            single_batch=args.single_batch,
            export_json_path=args.export_json,
            dry_run=args.dry_run,
            credentials_file=args.credentials,
            rclone_config=args.rclone_config,
            progress=cli_progress,
        )
    elif args.command == "audit":
        audit_mode = "checksum" if args.verify_mode == "auto" else args.verify_mode
        out = audit_batches(
            db_path=args.db,
            batch_id=args.batch_id,
            job_id=args.job_id,
            all_unverified=args.all_unverified,
            verify_mode=audit_mode,
            use_folder_list=args.use_folder_list,
            drive_server_side=not args.no_server_side,
            credentials_file=args.credentials,
            rclone_config=args.rclone_config,
        )
    elif args.command == "export-json":
        db = MigrationStateDB(args.db)
        out = db.export_to_json(json_path=args.out, job_id=args.job_id)
    elif args.command == "import-json":
        db = MigrationStateDB(args.db)
        out = db.import_from_json(json_path=args.json_in, replace=args.replace)
    elif args.command == "report":
        db = MigrationStateDB(args.db)
        out = db.get_consistency_report(job_id=args.job_id)
    else:  # status
        db = MigrationStateDB(args.db)
        out = db.get_summary(job_id=args.job_id)

    print(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
