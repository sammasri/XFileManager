"""Native Google Drive API v3 migration engine with inline and post-batch verification."""

from __future__ import annotations

import mimetypes
import os
from typing import Any, Optional

try:
    from .state_db import (
        FOLDER_MIME_TYPE,
        MigrationStateDB,
        SHORTCUT_MIME_TYPE,
        ThrottledProgress,
        VERIFY_MODES,
        is_native_google_doc,
    )
    from .verifier import (
        DRIVE_METADATA_FIELDS,
        compute_local_md5,
        match_existing_dest_item,
        verify_drive_batch,
        verify_drive_metadata,
    )
except ImportError:
    from state_db import (
        FOLDER_MIME_TYPE,
        MigrationStateDB,
        SHORTCUT_MIME_TYPE,
        ThrottledProgress,
        VERIFY_MODES,
        is_native_google_doc,
    )
    from verifier import (
        DRIVE_METADATA_FIELDS,
        compute_local_md5,
        match_existing_dest_item,
        verify_drive_batch,
        verify_drive_metadata,
    )

DRIVE_SCOPES = ["https://www.googleapis.com/auth/drive"]


class DriveAPIClient:
    """Thin wrapper around googleapiclient Drive v3 with Shared Drive support."""

    def __init__(self, service: Any) -> None:
        self.service = service
        self._folder_cache: dict[tuple[str, str], str] = {}

    @classmethod
    def from_credentials(
        cls,
        credentials_file: Optional[str] = None,
        token_file: str = "token.json",
    ) -> "DriveAPIClient":
        """Build a Drive v3 client from Service Account, OAuth file, or Colab auth."""
        try:
            from googleapiclient.discovery import build
        except ImportError as exc:
            raise RuntimeError(
                "google-api-python-client is required for the drive_api engine. "
                "Install with: pip install google-api-python-client google-auth-httplib2 google-auth-oauthlib"
            ) from exc

        creds = None
        if credentials_file and os.path.isfile(credentials_file):
            import json
            with open(credentials_file, "r", encoding="utf-8") as f:
                info = json.load(f)
            if info.get("type") == "service_account":
                from google.oauth2 import service_account

                creds = service_account.Credentials.from_service_account_info(
                    info, scopes=DRIVE_SCOPES
                )
            else:
                from google.auth.transport.requests import Request
                from google.oauth2.credentials import Credentials
                from google_auth_oauthlib.flow import InstalledAppFlow

                if os.path.exists(token_file):
                    creds = Credentials.from_authorized_user_file(token_file, DRIVE_SCOPES)
                if not creds or not creds.valid:
                    if creds and creds.expired and creds.refresh_token:
                        creds.refresh(Request())
                    else:
                        flow = InstalledAppFlow.from_client_secrets_file(
                            credentials_file, DRIVE_SCOPES
                        )
                        creds = flow.run_local_server(port=0)
                    with open(token_file, "w", encoding="utf-8") as tf:
                        tf.write(creds.to_json())
        else:
            # Try Google Colab auth or Application Default Credentials
            try:
                from google.colab import auth  # type: ignore
                import google.auth

                auth.authenticate_user()
                creds, _ = google.auth.default(scopes=DRIVE_SCOPES)
            except ImportError:
                import google.auth

                creds, _ = google.auth.default(scopes=DRIVE_SCOPES)

        service = build("drive", "v3", credentials=creds, cache_discovery=False)
        return cls(service)

    def get_file_metadata(self, file_id: str) -> Optional[dict[str, Any]]:
        return (
            self.service.files()
            .get(
                fileId=file_id,
                fields=DRIVE_METADATA_FIELDS,
                supportsAllDrives=True,
            )
            .execute()
        )

    def list_folder(self, folder_id: str, include_permissions: bool = False) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        page_token: Optional[str] = None
        query = f"'{folder_id}' in parents and trashed = false"
        extra_fields = ",shared,capabilities/canCopy"
        if include_permissions:
            extra_fields += ",permissions(id,type,role,emailAddress,domain,allowFileDiscovery,deleted)"
        while True:
            resp = (
                self.service.files()
                .list(
                    q=query,
                    fields=f"nextPageToken,files({DRIVE_METADATA_FIELDS}{extra_fields})",
                    pageSize=1000,
                    pageToken=page_token,
                    supportsAllDrives=True,
                    includeItemsFromAllDrives=True,
                )
                .execute()
            )
            results.extend(resp.get("files", []))
            page_token = resp.get("nextPageToken")
            if not page_token:
                break
        return results

    def list_permissions(self, file_id: str) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        page_token: Optional[str] = None
        while True:
            resp = (
                self.service.permissions()
                .list(
                    fileId=file_id,
                    fields="nextPageToken,permissions(id,type,role,emailAddress,domain,allowFileDiscovery,deleted)",
                    pageSize=100,
                    pageToken=page_token,
                    supportsAllDrives=True,
                )
                .execute()
            )
            results.extend(resp.get("permissions", []))
            page_token = resp.get("nextPageToken")
            if not page_token:
                break
        return results

    def create_permission(
        self,
        file_id: str,
        perm_body: dict[str, Any],
        send_notification_email: bool = False,
    ) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            "fileId": file_id,
            "body": perm_body,
            "fields": "id,type,role,emailAddress,domain",
            "supportsAllDrives": True,
        }
        if perm_body.get("type") in ("user", "group"):
            kwargs["sendNotificationEmail"] = bool(send_notification_email)
        return self.service.permissions().create(**kwargs).execute()

    def ensure_folder(self, parent_id: str, name: str) -> str:
        cache_key = (parent_id, name)
        if cache_key in self._folder_cache:
            return self._folder_cache[cache_key]

        escaped = name.replace("'", "\\'")
        query = (
            f"'{parent_id}' in parents and name = '{escaped}' "
            f"and mimeType = '{FOLDER_MIME_TYPE}' and trashed = false"
        )
        resp = (
            self.service.files()
            .list(
                q=query,
                fields="files(id,name)",
                pageSize=10,
                supportsAllDrives=True,
                includeItemsFromAllDrives=True,
            )
            .execute()
        )
        files = resp.get("files", [])
        if files:
            folder_id = files[0]["id"]
        else:
            created = (
                self.service.files()
                .create(
                    body={
                        "name": name,
                        "mimeType": FOLDER_MIME_TYPE,
                        "parents": [parent_id],
                    },
                    fields="id",
                    supportsAllDrives=True,
                )
                .execute()
            )
            folder_id = created["id"]
        self._folder_cache[cache_key] = folder_id
        return folder_id

    def copy_file(
        self, source_id: str, dest_parent_id: str, name: str
    ) -> dict[str, Any]:
        return (
            self.service.files()
            .copy(
                fileId=source_id,
                body={"name": name, "parents": [dest_parent_id]},
                fields=DRIVE_METADATA_FIELDS,
                supportsAllDrives=True,
            )
            .execute()
        )

    def upload_local_file(
        self,
        local_path: str,
        dest_parent_id: str,
        name: str,
        mime_type: Optional[str] = None,
    ) -> dict[str, Any]:
        from googleapiclient.http import MediaFileUpload

        guessed_mime = mime_type or mimetypes.guess_type(local_path)[0] or "application/octet-stream"
        media = MediaFileUpload(local_path, mimetype=guessed_mime, resumable=True)
        return (
            self.service.files()
            .create(
                body={"name": name, "parents": [dest_parent_id]},
                media_body=media,
                fields=DRIVE_METADATA_FIELDS,
                supportsAllDrives=True,
            )
            .execute()
        )


def extract_shareable_permissions(raw_permissions: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """
    Normalize source Drive permissions for replication on copied files.
    Skips deleted permissions and 'owner' (Shared Drives do not allow file-level owner creation).
    """
    normalized: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str]] = set()
    for p in raw_permissions or []:
        if p.get("deleted"):
            continue
        role = p.get("role")
        ptype = p.get("type")
        if not role or not ptype or role == "owner":
            continue
        if role in ("organizer", "fileOrganizer"):
            role = "writer"
        if role not in ("reader", "commenter", "writer"):
            continue

        if ptype in ("user", "group"):
            email = (p.get("emailAddress") or "").strip()
            if not email:
                continue
            key = (ptype, email.lower(), role)
            if key in seen:
                continue
            seen.add(key)
            normalized.append({"type": ptype, "role": role, "emailAddress": email})
        elif ptype == "domain":
            domain = (p.get("domain") or "").strip()
            if not domain:
                continue
            key = (ptype, domain.lower(), role)
            if key in seen:
                continue
            seen.add(key)
            entry = {"type": "domain", "role": role, "domain": domain}
            if "allowFileDiscovery" in p:
                entry["allowFileDiscovery"] = bool(p["allowFileDiscovery"])
            normalized.append(entry)
        elif ptype == "anyone":
            key = ("anyone", "", role)
            if key in seen:
                continue
            seen.add(key)
            entry = {"type": "anyone", "role": role}
            if "allowFileDiscovery" in p:
                entry["allowFileDiscovery"] = bool(p["allowFileDiscovery"])
            normalized.append(entry)
    return normalized


def apply_item_permissions(
    drive_client: DriveAPIClient,
    item: dict[str, Any],
    dest_id: str,
    notify_shared_users: bool = False,
) -> tuple[str, Optional[str]]:
    """
    Replicate captured source sharing permissions onto dest_id.
    Returns (permissions_status, permissions_error).
    """
    perms = item.get("permissions") or []
    if not perms:
        return "NONE", None

    existing_keys: set[tuple[str, str]] = set()
    try:
        for ep in drive_client.list_permissions(dest_id):
            ptype = ep.get("type") or ""
            ident = (ep.get("emailAddress") or ep.get("domain") or "").lower()
            existing_keys.add((ptype, ident))
    except Exception:
        pass

    errors: list[str] = []
    applied = 0
    for p in perms:
        ptype = p.get("type") or ""
        ident = (p.get("emailAddress") or p.get("domain") or "").lower()
        if (ptype, ident) in existing_keys:
            applied += 1
            continue
        try:
            drive_client.create_permission(
                dest_id, p, send_notification_email=notify_shared_users
            )
            applied += 1
            existing_keys.add((ptype, ident))
        except Exception as exc:
            errors.append(f"{ptype}:{ident or 'anyone'} -> {exc}")

    if not errors:
        return "APPLIED", None
    if applied > 0:
        return "PARTIAL", "; ".join(errors)
    return "FAILED", "; ".join(errors)


def crawl_drive_source(
    drive_client: DriveAPIClient,
    root_folder_id: str,
    verify_mode: str,
    preserve_sharing: bool = True,
    progress: Optional[ThrottledProgress] = None,
) -> list[dict[str, Any]]:
    """
    Recursively crawl a Google Drive / Shared Drive folder into item descriptors.
    Prepares native Google Docs/Sheets/Slides and optionally captures sharing permissions.
    """
    discovered: list[dict[str, Any]] = []
    folders_scanned = 0
    total_bytes = 0
    perm_calls = 0

    if progress is not None:
        progress.update(phase="Preparing (Drive)", folders=0, items=0, total_bytes=0, current="root", force=True)

    def _walk(folder_id: str, rel_prefix: str) -> None:
        nonlocal folders_scanned, total_bytes, perm_calls
        folders_scanned += 1
        if progress is not None:
            progress.update(
                phase="Preparing (Drive)",
                folders=folders_scanned,
                items=len(discovered),
                total_bytes=total_bytes,
                current=rel_prefix or "root",
                extra=f"perm_calls={perm_calls}" if preserve_sharing else "",
            )
        try:
            entries = drive_client.list_folder(folder_id, include_permissions=preserve_sharing)
        except TypeError:
            entries = drive_client.list_folder(folder_id)
        entries.sort(key=lambda e: (e.get("mimeType") != FOLDER_MIME_TYPE, e.get("name", "")))
        for entry in entries:
            name = entry["name"]
            mime_type = entry.get("mimeType", "")
            rel_path = f"{rel_prefix}/{name}" if rel_prefix else name

            if mime_type == FOLDER_MIME_TYPE:
                _walk(entry["id"], rel_path)
                continue

            if mime_type == SHORTCUT_MIME_TYPE:
                discovered.append(
                    {
                        "relative_path": rel_path,
                        "name": name,
                        "mime_type": mime_type,
                        "is_native_doc": False,
                        "source_id": entry["id"],
                        "source_parent_id": folder_id,
                        "size": None,
                        "source_md5": None,
                        "permissions": [],
                        "permissions_status": "NONE",
                        "status": "MANUAL_REVIEW",
                        "error_message": "Drive shortcut requires manual review.",
                    }
                )
                continue

            caps = entry.get("capabilities") or {}
            can_copy = caps.get("canCopy", True)
            is_native = is_native_google_doc(mime_type)
            size_val = int(entry["size"]) if entry.get("size") is not None else None
            if size_val:
                total_bytes += size_val
            # Under checksum, record source_md5 for binary files; under size/none, skip requirement
            source_md5 = (
                entry.get("md5Checksum")
                if (verify_mode == "checksum" and not is_native)
                else None
            )

            captured_perms: list[dict[str, Any]] = []
            if preserve_sharing:
                raw_perms = entry.get("permissions")
                if raw_perms is None and entry.get("shared"):
                    perm_calls += 1
                    try:
                        raw_perms = drive_client.list_permissions(entry["id"])
                    except Exception:
                        raw_perms = []
                captured_perms = extract_shareable_permissions(raw_perms or [])

            item_status = "PENDING" if can_copy else "MANUAL_REVIEW"
            err_msg = None if can_copy else "Source item has capabilities.canCopy=False."
            discovered.append(
                {
                    "relative_path": rel_path,
                    "name": name,
                    "mime_type": mime_type,
                    "is_native_doc": is_native,
                    "source_id": entry["id"],
                    "source_parent_id": folder_id,
                    "size": size_val,
                    "source_md5": source_md5,
                    "permissions": captured_perms,
                    "permissions_status": "PENDING" if captured_perms else "NONE",
                    "status": item_status,
                    "error_message": err_msg,
                }
            )
            if progress is not None:
                progress.update(
                    phase="Preparing (Drive)",
                    folders=folders_scanned,
                    items=len(discovered),
                    total_bytes=total_bytes,
                    current=rel_path,
                    extra=f"perm_calls={perm_calls}" if preserve_sharing else "",
                )

    _walk(root_folder_id, "")
    if progress is not None:
        progress.update(
            phase="Preparing (Drive)",
            folders=folders_scanned,
            items=len(discovered),
            total_bytes=total_bytes,
            current="complete",
            extra=f"perm_calls={perm_calls}" if preserve_sharing else "",
            force=True,
        )
    return discovered


def crawl_local_source(
    local_root: str,
    verify_mode: str,
    progress: Optional[ThrottledProgress] = None,
) -> list[dict[str, Any]]:
    """
    Crawl a local filesystem directory for local-to-Drive migration.
    Skips MD5 hashing unless verify_mode == 'checksum'.
    """
    discovered: list[dict[str, Any]] = []
    root_abs = os.path.abspath(local_root)
    folders_seen = 0
    if os.path.isfile(root_abs):
        files = [(os.path.dirname(root_abs), os.path.basename(root_abs), root_abs)]
    else:
        files = []
        for dirpath, dirnames, filenames in os.walk(root_abs):
            folders_seen += 1
            dirnames.sort()
            filenames.sort()
            for fname in filenames:
                fpath = os.path.join(dirpath, fname)
                rel = os.path.relpath(fpath, root_abs).replace("\\", "/")
                files.append((dirpath, rel, fpath))

    total_bytes = 0
    total_files = len(files)
    if progress is not None:
        progress.update(phase="Preparing (Local)", folders=folders_seen, items=0, total_bytes=0, done=0, total=total_files, force=True)

    for idx, (dirpath, rel, fpath) in enumerate(files, start=1):
        name = os.path.basename(fpath)
        mime_type = mimetypes.guess_type(fpath)[0] or "application/octet-stream"
        size_val = os.path.getsize(fpath)
        total_bytes += size_val
        source_md5 = compute_local_md5(fpath) if verify_mode == "checksum" else None
        discovered.append(
            {
                "relative_path": rel,
                "name": name,
                "mime_type": mime_type,
                "is_native_doc": False,
                "source_id": fpath,
                "source_parent_id": dirpath,
                "size": size_val,
                "source_md5": source_md5,
                "status": "PENDING",
            }
        )
        if progress is not None:
            progress.update(
                phase="Preparing (Local)",
                folders=folders_seen,
                items=idx,
                total_bytes=total_bytes,
                current=rel,
                done=idx,
                total=total_files,
            )
    if progress is not None:
        progress.update(
            phase="Preparing (Local)",
            folders=folders_seen,
            items=len(discovered),
            total_bytes=total_bytes,
            current="complete",
            done=len(discovered),
            total=total_files,
            force=True,
        )
    return discovered


def _resolve_dest_parent(
    drive_client: DriveAPIClient,
    dest_root_id: str,
    relative_path: str,
) -> str:
    parts = [p for p in relative_path.replace("\\", "/").split("/")[:-1] if p]
    curr = dest_root_id
    for folder_name in parts:
        curr = drive_client.ensure_folder(curr, folder_name)
    return curr


def run_drive_batch(
    db: MigrationStateDB,
    drive_client: DriveAPIClient,
    batch_id: int,
    dest_root_id: str,
    verify_mode: Optional[str] = None,
    strict_post_batch: bool = False,
    preserve_sharing: bool = True,
    notify_shared_users: bool = False,
    resume_dedup: bool = True,
    dry_run: bool = False,
    progress: Optional[ThrottledProgress] = None,
) -> dict[str, Any]:
    """
    Execute or resume a single batch using the Native Drive API v3 path.

    - Supports crash-recovery pre-copy deduplication per verify_mode.
    - Requests full metadata inline in files.copy/files.create (`DRIVE_METADATA_FIELDS`).
    - Under none: marks COPIED_UNVERIFIED (verified_method='skipped') and transitions
      directly from RUNNING -> DONE without running verifier.py.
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
    dest_folder_cache: dict[str, list[dict[str, Any]]] = {}

    copied_count = 0
    deduped_count = 0
    failed_count = 0
    permissions_applied = 0
    permissions_failed = 0
    processed_bytes = 0
    total_items = len(items)

    if progress is not None:
        progress.update(
            phase=f"Batch {batch.get('batch_number', batch_id)} ({active_mode})",
            items=0,
            total_bytes=0,
            done=0,
            total=total_items,
            force=True,
        )

    for idx, item in enumerate(items, start=1):
        if progress is not None:
            progress.update(
                phase=f"Batch {batch.get('batch_number', batch_id)} ({active_mode})",
                items=idx - 1,
                total_bytes=processed_bytes,
                current=item.get("relative_path", ""),
                done=idx - 1,
                total=total_items,
            )
        if item["status"] == "MANUAL_REVIEW":
            continue
        if item["status"] == "VERIFIED" or (item["status"] == "COPIED_UNVERIFIED" and active_mode == "none"):
            # Even if copy finished earlier, apply pending sharing permissions if requested
            if (
                not dry_run
                and preserve_sharing
                and item.get("dest_id")
                and item.get("permissions")
                and item.get("permissions_status") != "APPLIED"
            ):
                p_status, p_err = apply_item_permissions(
                    drive_client, item, item["dest_id"], notify_shared_users=notify_shared_users
                )
                if p_status == "APPLIED":
                    permissions_applied += 1
                elif p_status in ("PARTIAL", "FAILED"):
                    permissions_failed += 1
                db.update_item_result(
                    item["id"],
                    status=item["status"],
                    permissions_status=p_status,
                    permissions_error=p_err,
                    clear_permissions_error=(p_err is None),
                )
            continue

        rel_path = item["relative_path"]
        dest_parent_id = item.get("dest_parent_id") or _resolve_dest_parent(
            drive_client, dest_root_id, rel_path
        )

        # Crash recovery / pre-copy deduplication on resumed RUNNING batches (or PENDING items)
        if resume_dedup and (was_running or item["status"] == "PENDING"):
            if dest_parent_id not in dest_folder_cache:
                dest_folder_cache[dest_parent_id] = drive_client.list_folder(dest_parent_id)
            match = match_existing_dest_item(
                item,
                dest_folder_cache[dest_parent_id],
                verify_mode=active_mode,
                dest_parent_id=dest_parent_id,
            )
            if match is not None:
                entry, res = match
                deduped_count += 1
                matched_dest_id = entry.get("id")
                p_status = item.get("permissions_status")
                p_err = None
                if (
                    not dry_run
                    and preserve_sharing
                    and matched_dest_id
                    and item.get("permissions")
                    and p_status != "APPLIED"
                ):
                    p_status, p_err = apply_item_permissions(
                        drive_client, item, matched_dest_id, notify_shared_users=notify_shared_users
                    )
                    if p_status == "APPLIED":
                        permissions_applied += 1
                    elif p_status in ("PARTIAL", "FAILED"):
                        permissions_failed += 1
                db.update_item_result(
                    item["id"],
                    status=res.status,
                    dest_id=matched_dest_id,
                    dest_parent_id=dest_parent_id,
                    dest_md5=res.dest_md5,
                    verified_method=res.verified_method,
                    permissions_status=p_status,
                    permissions_error=p_err,
                    clear_permissions_error=(p_err is None),
                    clear_error=True,
                )
                processed_bytes += int(item.get("size") or 0)
                continue

        if dry_run:
            continue

        try:
            src_id = item["source_id"]
            if src_id and os.path.isfile(src_id):
                resp = drive_client.upload_local_file(
                    local_path=src_id,
                    dest_parent_id=dest_parent_id,
                    name=item["name"],
                    mime_type=item.get("mime_type"),
                )
            else:
                resp = drive_client.copy_file(
                    source_id=src_id,
                    dest_parent_id=dest_parent_id,
                    name=item["name"],
                )

            dest_id = resp.get("id")
            p_status = None
            p_err = None
            if preserve_sharing and dest_id and item.get("permissions"):
                p_status, p_err = apply_item_permissions(
                    drive_client, item, dest_id, notify_shared_users=notify_shared_users
                )
                if p_status == "APPLIED":
                    permissions_applied += 1
                elif p_status in ("PARTIAL", "FAILED"):
                    permissions_failed += 1

            if active_mode == "none":
                copied_count += 1
                db.update_item_result(
                    item["id"],
                    status="COPIED_UNVERIFIED",
                    dest_id=dest_id,
                    dest_parent_id=dest_parent_id,
                    dest_md5=resp.get("md5Checksum"),
                    verified_method="skipped",
                    permissions_status=p_status,
                    permissions_error=p_err,
                    clear_permissions_error=(p_err is None),
                    clear_error=True,
                )
            elif strict_post_batch:
                copied_count += 1
                db.update_item_result(
                    item["id"],
                    status="COPIED",
                    dest_id=dest_id,
                    dest_parent_id=dest_parent_id,
                    dest_md5=resp.get("md5Checksum"),
                    permissions_status=p_status,
                    permissions_error=p_err,
                    clear_permissions_error=(p_err is None),
                    clear_error=True,
                )
            else:
                # Inline zero-extra-API-call verification using the files.copy response
                res = verify_drive_metadata(
                    item,
                    resp,
                    verify_mode=active_mode,
                    expected_parent_id=dest_parent_id,
                )
                if res.passed:
                    copied_count += 1
                    db.update_item_result(
                        item["id"],
                        status=res.status,
                        dest_id=dest_id,
                        dest_parent_id=dest_parent_id,
                        dest_md5=res.dest_md5,
                        verified_method=res.verified_method,
                        permissions_status=p_status,
                        permissions_error=p_err,
                        clear_permissions_error=(p_err is None),
                        clear_error=True,
                    )
                else:
                    failed_count += 1
                    db.update_item_result(
                        item["id"],
                        status=res.status,
                        dest_id=dest_id,
                        dest_parent_id=dest_parent_id,
                        dest_md5=res.dest_md5,
                        verified_method=res.verified_method,
                        permissions_status=p_status,
                        permissions_error=p_err,
                        clear_permissions_error=(p_err is None),
                        error_message=res.reason,
                    )
        except Exception as exc:
            failed_count += 1
            db.update_item_result(
                item["id"],
                status="FAILED",
                dest_parent_id=dest_parent_id,
                error_message=str(exc),
            )
        else:
            processed_bytes += int(item.get("size") or 0)

    if dry_run:
        db.update_batch_status(batch_id, "PLANNED")
        return {
            "batch_id": batch_id,
            "verify_mode": active_mode,
            "dry_run": True,
            "deduped": deduped_count,
        }

    # Post-batch verification gate
    if active_mode == "none":
        # Transition directly from RUNNING -> DONE (skipping VERIFYING)
        batch_done = db.finalize_batch_if_ready(batch_id)
        return {
            "batch_id": batch_id,
            "verify_mode": active_mode,
            "copied": copied_count,
            "deduped": deduped_count,
            "failed": failed_count,
            "permissions_applied": permissions_applied,
            "permissions_failed": permissions_failed,
            "batch_done": batch_done,
        }

    if strict_post_batch:
        verify_res = verify_drive_batch(
            db,
            drive_client,
            batch_id=batch_id,
            verify_mode=active_mode,
            is_audit=False,
            use_folder_list=True,
        )
        return {
            "batch_id": batch_id,
            "verify_mode": active_mode,
            "copied": copied_count,
            "deduped": deduped_count,
            "failed": failed_count,
            "permissions_applied": permissions_applied,
            "permissions_failed": permissions_failed,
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
        "permissions_applied": permissions_applied,
        "permissions_failed": permissions_failed,
        "batch_done": batch_done,
    }
