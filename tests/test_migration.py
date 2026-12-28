"""Unit tests for Google Drive / Shared Drive migration modes, state DB, resume, and audit."""

from __future__ import annotations

import ast
import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path

from migration.drive_engine import (
    DriveAPIClient,
    crawl_local_source,
    run_drive_batch,
)
from migration import migrate
from migration.rclone_engine import (
    RcloneRunner,
    build_rclone_check_cmd,
    build_rclone_copy_cmd,
    run_rclone_batch,
)
from migration.state_db import (
    MigrationStateDB,
    ThrottledProgress,
    parse_size_limit,
    resolve_verify_mode,
    split_items_into_batches,
)
from migration.verifier import DRIVE_METADATA_FIELDS


class FakeDriveClient(DriveAPIClient):
    """In-memory mock of DriveAPIClient that records API calls and metadata fields."""

    def __init__(self, files_by_id: dict[str, dict], folders: dict[str, list[dict]], permissions_by_id: dict[str, list[dict]] | None = None) -> None:
        self.service = None
        self._folder_cache = {}
        self.files_by_id = dict(files_by_id)
        self.folders = {k: list(v) for k, v in folders.items()}
        self.permissions_by_id = {k: list(v) for k, v in (permissions_by_id or {}).items()}
        self.calls: list[tuple[str, dict]] = []
        self._next_id = 100

    def get_file_metadata(self, file_id: str):
        self.calls.append(("get_file_metadata", {"file_id": file_id, "fields": DRIVE_METADATA_FIELDS}))
        return self.files_by_id.get(file_id)

    def list_folder(self, folder_id: str, include_permissions: bool = False):
        self.calls.append(("list_folder", {"folder_id": folder_id, "include_permissions": include_permissions}))
        return list(self.folders.get(folder_id, []))

    def list_permissions(self, file_id: str):
        self.calls.append(("list_permissions", {"file_id": file_id}))
        return list(self.permissions_by_id.get(file_id, []))

    def create_permission(self, file_id: str, perm_body: dict, send_notification_email: bool = False):
        self.calls.append(("create_permission", {"file_id": file_id, "perm_body": dict(perm_body), "send_notification_email": send_notification_email}))
        created = {"id": f"perm_{len(self.permissions_by_id.get(file_id, [])) + 1}", **perm_body}
        self.permissions_by_id.setdefault(file_id, []).append(created)
        return created

    def ensure_folder(self, parent_id: str, name: str) -> str:
        key = (parent_id, name)
        if key in self._folder_cache:
            return self._folder_cache[key]
        for entry in self.folders.get(parent_id, []):
            if entry.get("name") == name and entry.get("mimeType") == "application/vnd.google-apps.folder":
                self._folder_cache[key] = entry["id"]
                return entry["id"]
        self._next_id += 1
        fid = f"folder_{self._next_id}"
        entry = {
            "id": fid,
            "name": name,
            "mimeType": "application/vnd.google-apps.folder",
            "parents": [parent_id],
            "trashed": False,
        }
        self.folders.setdefault(parent_id, []).append(entry)
        self.folders.setdefault(fid, [])
        self.files_by_id[fid] = entry
        self._folder_cache[key] = fid
        return fid

    def copy_file(self, source_id: str, dest_parent_id: str, name: str):
        self.calls.append(
            (
                "copy_file",
                {"source_id": source_id, "dest_parent_id": dest_parent_id, "name": name, "fields": DRIVE_METADATA_FIELDS},
            )
        )
        src = self.files_by_id[source_id]
        self._next_id += 1
        dest_id = f"dest_{self._next_id}"
        copied = {
            "id": dest_id,
            "name": name,
            "mimeType": src["mimeType"],
            "parents": [dest_parent_id],
            "trashed": False,
        }
        if "size" in src:
            copied["size"] = src["size"]
        if "md5Checksum" in src:
            copied["md5Checksum"] = src["md5Checksum"]
        self.files_by_id[dest_id] = copied
        self.folders.setdefault(dest_parent_id, []).append(copied)
        return copied


class FakeRcloneRunner(RcloneRunner):
    """Mock RcloneRunner recording commands and returning deterministic JSON-log responses."""

    def __init__(self, remote_entries: dict[str, list[dict]] | None = None) -> None:
        super().__init__(rclone_config="/tmp/rclone.conf")
        self.remote_entries = remote_entries or {}
        self.recorded_cmds: list[list[str]] = []
        self.fail_on_check_paths: list[str] = []
        self.fail_on_copy_paths: list[str] = []

    def lsjson(self, root_path: str, include_hashes: bool = False):
        return list(self.remote_entries.get(root_path, []))

    def copy_manifest(
        self,
        source_root: str,
        dest_root: str,
        rel_paths: list[str],
        verify_mode: str,
        drive_server_side: bool = True,
        dry_run: bool = False,
        extra_args=None,
    ):
        cmd = build_rclone_copy_cmd(
            source_root=source_root,
            dest_root=dest_root,
            files_from_path="manifest.txt",
            verify_mode=verify_mode,
            rclone_config=self.rclone_config,
            drive_server_side=drive_server_side,
            dry_run=dry_run,
            extra_args=extra_args,
        )
        self.recorded_cmds.append(cmd)
        failed = {p: "simulated copy error" for p in rel_paths if p in self.fail_on_copy_paths}
        succeeded = {p for p in rel_paths if p not in failed}
        return {
            "returncode": 1 if failed else 0,
            "cmd": cmd,
            "succeeded": succeeded,
            "failed": failed,
            "stderr": "error" if failed else "",
        }

    def check_one_way(
        self,
        source_root: str,
        dest_root: str,
        rel_paths: list[str],
        verify_mode: str,
        drive_server_side: bool = True,
        extra_args=None,
    ):
        cmd = build_rclone_check_cmd(
            source_root=source_root,
            dest_root=dest_root,
            files_from_path="manifest.txt",
            verify_mode=verify_mode,
            rclone_config=self.rclone_config,
            drive_server_side=drive_server_side,
            extra_args=extra_args,
        )
        self.recorded_cmds.append(cmd)
        failed = [p for p in rel_paths if p in self.fail_on_check_paths]
        return {
            "returncode": 1 if failed else 0,
            "cmd": cmd,
            "failed_paths": failed,
            "error_summary": "hash mismatch" if failed else "",
        }


def _legacy_v2_payload(jobs, batches, items):
    """Write state exactly like the previous notebook release (compact schema_version=2)."""
    statuses = ["PENDING", "COPIED", "VERIFIED", "COPIED_UNVERIFIED", "FAILED", "MANUAL_REVIEW", "DEFERRED_API"]
    vmethods = ["", "checksum", "size", "metadata_only", "skipped"]
    pstatuses = ["NONE", "PENDING", "APPLIED", "PARTIAL", "FAILED"]
    dirs, dir_map, mimes, mime_map, perms_tbl, perm_map = [""], {"": 0}, [""], {"": 0}, [], {}
    rows = []
    for it in items:
        rel = it["relative_path"]
        d_str, _, name = rel.rpartition("/")
        d_idx = dir_map.setdefault(d_str, len(dirs))
        if d_idx == len(dirs):
            dirs.append(d_str)
        m_str = it.get("mime_type") or ""
        m_idx = mime_map.setdefault(m_str, len(mimes))
        if m_idx == len(mimes):
            mimes.append(m_str)
        perms = it.get("permissions")
        p_idx = -1
        if perms:
            pkey = json.dumps(perms, sort_keys=True)
            p_idx = perm_map.setdefault(pkey, len(perms_tbl))
            if p_idx == len(perms_tbl):
                perms_tbl.append(perms)
        st_i = statuses.index(it.get("status", "PENDING"))
        vm_i = vmethods.index(it.get("verified_method") or "")
        pst = it.get("permissions_status") or ("PENDING" if p_idx >= 0 else "NONE")
        pst_i = pstatuses.index(pst)
        def_pst = 1 if p_idx >= 0 else 0
        row = [it["id"], it["batch_id"], d_idx, name, m_idx, int(bool(it.get("is_native_doc"))), it.get("source_id") or "", it.get("size"), it.get("source_md5") or "", p_idx]
        tail = [st_i, vm_i, pst_i, it.get("dest_id") or "", it.get("dest_parent_id") or "", it.get("dest_md5") or "", it.get("permissions_error") or "", it.get("error_message") or ""]
        if any([st_i != 0, vm_i != 0, pst_i != def_pst] + tail[3:]):
            while tail and tail[-1] == "":
                tail.pop()
            row.extend(tail)
        rows.append(row)
    return {
        "schema_version": 2,
        "exported_at": "2026-12-03T12:00:00+00:00",
        "jobs": jobs,
        "batches": [{k: b[k] for k in ("id", "job_id", "batch_number", "engine", "verify_mode", "status", "total_bytes", "item_count")} for b in batches],
        "tables": {"dirs": dirs, "mimes": mimes, "perms": perms_tbl, "statuses": statuses, "v_methods": vmethods, "p_statuses": pstatuses},
        "items_rows": rows,
    }


class MigrationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "migration_state.db")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_verify_mode_defaults(self) -> None:
        self.assertEqual(resolve_verify_mode("auto", is_local_source=False), "checksum")
        self.assertEqual(resolve_verify_mode("auto", is_local_source=True), "size")
        self.assertEqual(resolve_verify_mode("none", is_local_source=False), "none")
        with self.assertRaises(ValueError):
            resolve_verify_mode("invalid", is_local_source=False)

    def test_local_crawl_skips_md5_under_size_and_none(self) -> None:
        sample = Path(self.tmp.name) / "data.bin"
        sample.write_bytes(b"hello-world")
        items_size = crawl_local_source(self.tmp.name, verify_mode="size")
        items_none = crawl_local_source(self.tmp.name, verify_mode="none")
        items_chk = crawl_local_source(self.tmp.name, verify_mode="checksum")

        self.assertIsNone(items_size[0]["source_md5"])
        self.assertIsNone(items_none[0]["source_md5"])
        self.assertIsNotNone(items_chk[0]["source_md5"])

    def test_sqlite_schema_and_legacy_upgrade(self) -> None:
        legacy_db = os.path.join(self.tmp.name, "legacy.db")
        conn = sqlite3.connect(legacy_db)
        try:
            with conn:
                conn.executescript(
                    """
                    CREATE TABLE batches (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        job_id INTEGER,
                        batch_number INTEGER NOT NULL,
                        status TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL
                    );
                    CREATE TABLE items (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        batch_id INTEGER NOT NULL,
                        relative_path TEXT NOT NULL,
                        name TEXT NOT NULL,
                        mime_type TEXT,
                        source_id TEXT,
                        source_parent_id TEXT,
                        dest_id TEXT,
                        dest_parent_id TEXT,
                        size INTEGER,
                        status TEXT NOT NULL,
                        created_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL
                    );
                    """
                )
        finally:
            conn.close()
        db = MigrationStateDB(legacy_db)
        with db.connect() as conn:
            b_cols = {r["name"] for r in conn.execute("PRAGMA table_info(batches)").fetchall()}
            i_cols = {r["name"] for r in conn.execute("PRAGMA table_info(items)").fetchall()}
        self.assertIn("verify_mode", b_cols)
        self.assertIn("source_md5", i_cols)
        self.assertIn("dest_md5", i_cols)
        self.assertIn("verified_method", i_cols)

    def test_drive_checksum_inline_and_native_doc(self) -> None:
        files = {
            "f_bin": {
                "id": "f_bin",
                "name": "movie.mkv",
                "mimeType": "video/x-matroska",
                "size": "1024",
                "md5Checksum": "abc123",
                "parents": ["src_root"],
                "trashed": False,
            },
            "f_doc": {
                "id": "f_doc",
                "name": "Project Notes",
                "mimeType": "application/vnd.google-apps.document",
                "parents": ["src_root"],
                "trashed": False,
            },
        }
        folders = {"src_root": [files["f_bin"], files["f_doc"]], "dst_root": []}
        client = FakeDriveClient(files, folders)

        res = migrate.run_migration(
            source="src_root",
            dest="dst_root",
            db_path=self.db_path,
            engine="drive_api",
            verify_mode="checksum",
            batch_size=10,
            drive_client=client,
        )
        self.assertIsNone(res["execution"]["halted_at_batch"])

        db = MigrationStateDB(self.db_path)
        bid = res["plan"]["batch_ids"][0]
        batch = db.get_batch(bid)
        self.assertEqual(batch["status"], "DONE")
        self.assertEqual(batch["verify_mode"], "checksum")

        items = {it["name"]: it for it in db.get_batch_items(bid)}
        self.assertEqual(items["movie.mkv"]["status"], "VERIFIED")
        self.assertEqual(items["movie.mkv"]["verified_method"], "checksum")
        self.assertEqual(items["movie.mkv"]["dest_md5"], "abc123")
        self.assertEqual(items["Project Notes"]["status"], "VERIFIED")
        self.assertEqual(items["Project Notes"]["verified_method"], "metadata_only")
        # Inline verification means zero post-copy files.get calls
        self.assertFalse(any(c[0] == "get_file_metadata" for c in client.calls))

    def test_none_mode_and_deferred_audit_upgrade(self) -> None:
        files = {
            "f1": {
                "id": "f1",
                "name": "a.bin",
                "mimeType": "application/octet-stream",
                "size": "500",
                "md5Checksum": "md5_a",
                "parents": ["src_root"],
                "trashed": False,
            },
            "f2": {
                "id": "f2",
                "name": "b.bin",
                "mimeType": "application/octet-stream",
                "size": "700",
                "md5Checksum": "md5_b",
                "parents": ["src_root"],
                "trashed": False,
            },
        }
        folders = {"src_root": [files["f1"], files["f2"]], "dst_root": []}
        client = FakeDriveClient(files, folders)

        res = migrate.run_migration(
            source="src_root",
            dest="dst_root",
            db_path=self.db_path,
            engine="drive_api",
            verify_mode="none",
            batch_size=1,
            drive_client=client,
        )
        self.assertIsNone(res["execution"]["halted_at_batch"])
        self.assertEqual(len(res["plan"]["batch_ids"]), 2)

        db = MigrationStateDB(self.db_path)
        unverified = db.get_unverified_items()
        self.assertEqual(len(unverified), 2)
        self.assertTrue(all(it["verified_method"] == "skipped" for it in unverified))
        # source_md5 was skipped during initial none crawl
        self.assertTrue(all(it["source_md5"] is None for it in unverified))
        for bid in res["plan"]["batch_ids"]:
            self.assertEqual(db.get_batch(bid)["status"], "DONE")

        # Now run deferred audit on batch 1 with --verify-mode checksum
        audit_res = migrate.audit_batches(
            db_path=self.db_path,
            batch_id=res["plan"]["batch_ids"][0],
            verify_mode="checksum",
            drive_client=client,
        )
        self.assertTrue(audit_res["audited_batches"][0]["batch_done"])
        b1_items = db.get_batch_items(res["plan"]["batch_ids"][0])
        self.assertEqual(b1_items[0]["status"], "VERIFIED")
        self.assertEqual(b1_items[0]["verified_method"], "checksum")
        self.assertEqual(b1_items[0]["source_md5"], "md5_a")
        # Batch 2 remains COPIED_UNVERIFIED
        self.assertEqual(len(db.get_unverified_items()), 1)

    def test_batch_advancement_gate_blocks_on_failure(self) -> None:
        files = {
            "f1": {
                "id": "f1",
                "name": "bad.bin",
                "mimeType": "application/octet-stream",
                "size": "100",
                "md5Checksum": "good_md5",
                "parents": ["src_root"],
                "trashed": False,
            },
            "f2": {
                "id": "f2",
                "name": "next.bin",
                "mimeType": "application/octet-stream",
                "size": "200",
                "md5Checksum": "md5_2",
                "parents": ["src_root"],
                "trashed": False,
            },
        }
        folders = {"src_root": [files["f1"], files["f2"]], "dst_root": []}

        class CorruptingDriveClient(FakeDriveClient):
            def copy_file(self, source_id, dest_parent_id, name):
                resp = super().copy_file(source_id, dest_parent_id, name)
                if name == "bad.bin":
                    resp["md5Checksum"] = "corrupted_md5"
                return resp

        client = CorruptingDriveClient(files, folders)
        res = migrate.run_migration(
            source="src_root",
            dest="dst_root",
            db_path=self.db_path,
            engine="drive_api",
            verify_mode="checksum",
            batch_size=1,
            drive_client=client,
        )
        b1, b2 = res["plan"]["batch_ids"]
        self.assertEqual(res["execution"]["halted_at_batch"], b1)

        db = MigrationStateDB(self.db_path)
        self.assertEqual(db.get_batch(b1)["status"], "FAILED")
        self.assertEqual(db.get_batch(b2)["status"], "PLANNED")
        self.assertEqual(db.get_batch_items(b2)[0]["status"], "PENDING")

    def test_resume_deduplication_per_verify_mode(self) -> None:
        files = {
            "src_1": {
                "id": "src_1",
                "name": "match.bin",
                "mimeType": "application/octet-stream",
                "size": "100",
                "md5Checksum": "md5_expected",
                "parents": ["src_root"],
                "trashed": False,
            },
            "dst_existing": {
                "id": "dst_existing",
                "name": "match.bin",
                "mimeType": "application/octet-stream",
                "size": "100",
                "md5Checksum": "md5_different",
                "parents": ["dst_root"],
                "trashed": False,
            },
        }
        folders = {"src_root": [files["src_1"]], "dst_root": [files["dst_existing"]]}
        client = FakeDriveClient(files, folders)

        db = MigrationStateDB(self.db_path)
        jid = db.create_job("src_root", "dst_root", "drive_api", "checksum")
        bid = db.create_batch(jid, 1, "drive_api", "checksum", "src_root", "dst_root", status="RUNNING")
        db.add_items(
            bid,
            [
                {
                    "relative_path": "match.bin",
                    "name": "match.bin",
                    "mime_type": "application/octet-stream",
                    "source_id": "src_1",
                    "source_parent_id": "src_root",
                    "dest_parent_id": "dst_root",
                    "size": 100,
                    "source_md5": "md5_expected",
                    "status": "PENDING",
                }
            ],
        )

        # Under checksum: md5 mismatch means it must NOT dedup, so it re-copies
        res_chk = run_drive_batch(db, client, bid, "dst_root", verify_mode="checksum")
        self.assertEqual(res_chk["deduped"], 0)
        self.assertEqual(res_chk["copied"], 1)

        # Under size: matching name + mimeType + size DOES dedup without calling copy_file
        bid2 = db.create_batch(jid, 2, "drive_api", "size", "src_root", "dst_root", status="RUNNING")
        db.add_items(
            bid2,
            [
                {
                    "relative_path": "match.bin",
                    "name": "match.bin",
                    "mime_type": "application/octet-stream",
                    "source_id": "src_1",
                    "source_parent_id": "src_root",
                    "dest_parent_id": "dst_root",
                    "size": 100,
                    "status": "PENDING",
                }
            ],
        )
        res_size = run_drive_batch(db, client, bid2, "dst_root", verify_mode="size")
        self.assertEqual(res_size["deduped"], 1)
        self.assertEqual(res_size["copied"], 0)
        self.assertEqual(db.get_batch_items(bid2)[0]["verified_method"], "size")

    def test_rclone_flags_per_verify_mode(self) -> None:
        runner_chk = FakeRcloneRunner(
            {"gdrive:src": [{"Path": "a.txt", "Name": "a.txt", "Size": 10, "Hashes": {"md5": "aaa"}}]}
        )
        migrate.run_migration(
            source="gdrive:src",
            dest="sdrive:dst",
            db_path=self.db_path,
            engine="rclone",
            verify_mode="checksum",
            strict_post_batch=True,
            rclone_runner=runner_chk,
        )
        copy_cmd, check_cmd = runner_chk.recorded_cmds
        self.assertIn("--drive-server-side-across-configs", copy_cmd)
        self.assertNotIn("--size-only", copy_cmd)
        self.assertIn("check", check_cmd)
        self.assertIn("--one-way", check_cmd)

        # Size mode adds --size-only to both copy and check --one-way
        db2 = os.path.join(self.tmp.name, "size.db")
        runner_size = FakeRcloneRunner(
            {"gdrive:src": [{"Path": "a.txt", "Name": "a.txt", "Size": 10}]}
        )
        migrate.run_migration(
            source="gdrive:src",
            dest="sdrive:dst",
            db_path=db2,
            engine="rclone",
            verify_mode="size",
            strict_post_batch=True,
            rclone_runner=runner_size,
        )
        copy_sz, check_sz = runner_size.recorded_cmds
        self.assertIn("--size-only", copy_sz)
        self.assertIn("--size-only", check_sz)

        # None mode uses --ignore-existing --no-check-dest and skips check completely
        db3 = os.path.join(self.tmp.name, "none.db")
        runner_none = FakeRcloneRunner(
            {"gdrive:src": [{"Path": "a.txt", "Name": "a.txt", "Size": 10}]}
        )
        migrate.run_migration(
            source="gdrive:src",
            dest="sdrive:dst",
            db_path=db3,
            engine="rclone",
            verify_mode="none",
            strict_post_batch=True,
            rclone_runner=runner_none,
        )
        self.assertEqual(len(runner_none.recorded_cmds), 1)
        copy_none = runner_none.recorded_cmds[0]
        self.assertIn("--ignore-existing", copy_none)
        self.assertIn("--no-check-dest", copy_none)

    def test_xfilemanager_notebook_standalone_and_json_roundtrip(self) -> None:
        repo_root = Path(__file__).resolve().parent.parent
        nb_path = repo_root / "xfilemanager.ipynb"
        self.assertTrue(nb_path.exists())

        raw_text = nb_path.read_text(encoding="utf-8")
        for py_ref in ("migrate.py", "state_db.py", "verifier.py", "drive_engine.py", "rclone_engine.py"):
            self.assertNotIn(py_ref, raw_text)

        nb = json.loads(raw_text)
        self.assertGreaterEqual(len(nb["cells"]), 2)
        cell0_src = "".join(nb["cells"][0]["source"])
        self.assertIn("Upload_Job_JSON", cell0_src)
        self.assertIn("Migration_JSON_Path", cell0_src)

        second_cell_src = "".join(nb["cells"][1]["source"])
        self.assertIn("Drive & Shared Drive Migration", second_cell_src)
        self.assertIn("JsonMigrationState", second_cell_src)
        ast.parse(second_cell_src)

        # Verify SQLite -> JSON export -> notebook Status execution -> JSON -> SQLite import
        db = MigrationStateDB(self.db_path)
        jid = db.create_job("src_root", "dst_root", "drive_api", "none")
        bid = db.create_batch(jid, 1, "drive_api", "none", "src_root", "dst_root", status="DONE")
        db.add_items(
            bid,
            [
                {
                    "relative_path": "clip.mp4",
                    "name": "clip.mp4",
                    "mime_type": "video/mp4",
                    "source_id": "s1",
                    "dest_id": "d1",
                    "size": 4096,
                    "verified_method": "skipped",
                    "status": "COPIED_UNVERIFIED",
                }
            ],
        )
        json_path = os.path.join(self.tmp.name, "migration_state.json")
        exp = db.export_to_json(json_path)
        self.assertEqual(exp["items"], 1)

        # Execute notebook Cell 0 shared helpers + Cell 1 in Status mode against exported JSON
        cell0_src = "".join(nb["cells"][0]["source"])
        shared_start = cell0_src.index("# ---- Shared Migration Constants & Helpers")
        shared_end = cell0_src.index("# Assuming these helper functions/regexes exist in your environment")
        shared_block = cell0_src[shared_start:shared_end]
        shared_block = shared_block.replace("Upload_Job_JSON", "False")
        # Build clean namespace with stdlib imports used by shared block
        ns = {
            "os": os,
            "re": __import__("re"),
            "json": json,
            "hashlib": __import__("hashlib"),
            "mimetypes": __import__("mimetypes"),
            "subprocess": __import__("subprocess"),
            "tempfile": __import__("tempfile"),
            "datetime": __import__("datetime").datetime,
            "timezone": __import__("datetime").timezone,
            "colab_files": None,
            "Migration_JSON_Path": json_path,
        }
        # Only execute up to `migration_job_state = None`
        shared_defs_only = shared_block.split("migration_job_state = None")[0]
        exec(compile(shared_defs_only, "cell0_shared.py", "exec"), ns)
        exec(compile(second_cell_src, "cell1.py", "exec"), ns)
        self.assertEqual(len(ns["_state"].get_unverified_items()), 1)

        # Verify Drive cell (Cell 1) is cleanly separated from rclone
        self.assertNotIn("rclone", second_cell_src.lower())
        self.assertNotIn("Rclone_Config", second_cell_src)

        # Verify Rcl0ne Batch Migration cell (Cell 9) exists and has required controls
        rclone_cell_src = "".join(nb["cells"][9]["source"])
        self.assertIn("Rcl0ne Batch Migration", rclone_cell_src)
        self.assertIn("Auto_Split", rclone_cell_src)
        self.assertIn("Override_Job_Settings", rclone_cell_src)
        self.assertIn("Update_Job_Settings", rclone_cell_src)
        ast.parse(rclone_cell_src)
        exec(compile(rclone_cell_src, "cell8.py", "exec"), dict(ns))

        # Re-import JSON into a fresh SQLite database
        db2_path = os.path.join(self.tmp.name, "reimported.db")
        db2 = MigrationStateDB(db2_path)
        imp = db2.import_from_json(json_path)
        self.assertEqual(imp["items_imported"], 1)
        self.assertEqual(len(db2.get_unverified_items()), 1)

    def test_auto_split_and_single_batch_resume_with_options_policy(self) -> None:
        self.assertEqual(parse_size_limit("1 KB"), 1024)
        self.assertEqual(parse_size_limit("2 MB"), 2 * 1024 * 1024)
        items = [
            {"name": "f1", "size": 600},
            {"name": "f2", "size": 600},
            {"name": "f3", "size": 600},
        ]
        # Auto-split by 1000 bytes -> 3 batches of 1 file each
        split_by_bytes = split_items_into_batches(items, batch_size=100, batch_size_limit="1000 B", auto_split=True)
        self.assertEqual([len(b) for b in split_by_bytes], [1, 1, 1])
        # auto_split=False -> 1 single batch
        no_split = split_items_into_batches(items, batch_size=1, batch_size_limit="100 B", auto_split=False)
        self.assertEqual([len(b) for b in no_split], [3])

        files = {
            "f1": {"id": "f1", "name": "a.bin", "mimeType": "application/octet-stream", "size": "600", "md5Checksum": "m1", "parents": ["src"], "trashed": False},
            "f2": {"id": "f2", "name": "b.bin", "mimeType": "application/octet-stream", "size": "600", "md5Checksum": "m2", "parents": ["src"], "trashed": False},
        }
        client = FakeDriveClient(files, {"src": [files["f1"], files["f2"]], "dst": []})
        json_out = os.path.join(self.tmp.name, "checkpoint.json")

        # Plan & run ONLY batch 1 with auto_split by 1000 B, exporting JSON after batch 1
        res1 = migrate.run_migration(
            source="src",
            dest="dst",
            db_path=self.db_path,
            engine="drive_api",
            verify_mode="checksum",
            batch_size=100,
            batch_size_limit="1000 B",
            auto_split=True,
            single_batch=True,
            export_json_path=json_out,
            drive_client=client,
        )
        self.assertEqual(len(res1["plan"]["batch_ids"]), 2)
        self.assertEqual(len(res1["execution"]["batches_processed"]), 1)
        self.assertTrue(os.path.isfile(json_out))

        # Import ONLY from the downloaded checkpoint JSON into a brand new DB and resume batch 2
        fresh_db_path = os.path.join(self.tmp.name, "fresh.db")
        fresh_db = MigrationStateDB(fresh_db_path)
        fresh_db.import_from_json(json_out)

        # Temporary override (override_job_settings=True, update_job_settings=False)
        res2 = migrate.execute_batches(
            db=fresh_db,
            verify_mode="size",
            override_job_settings=True,
            update_job_settings=False,
            single_batch=True,
            export_json_path=json_out,
            drive_client=client,
        )
        self.assertEqual(res2["effective_options"]["verify_mode"], "size")
        # Saved job verify_mode must remain 'checksum'
        self.assertEqual(fresh_db.get_latest_job()["options"]["verify_mode"], "checksum")

        # Permanent update (update_job_settings=True)
        fresh_db2 = MigrationStateDB(fresh_db_path)
        res3 = migrate.execute_batches(
            db=fresh_db2,
            verify_mode="size",
            override_job_settings=True,
            update_job_settings=True,
            export_json_path=json_out,
            drive_client=client,
        )
        self.assertEqual(fresh_db2.get_latest_job()["options"]["verify_mode"], "size")
        exported_payload = json.loads(Path(json_out).read_text(encoding="utf-8"))
        self.assertEqual(exported_payload["jobs"][0]["options"]["verify_mode"], "size")

    def test_google_docs_sheets_slides_prep_and_sharing_replication(self) -> None:
        files = {
            "gdoc": {
                "id": "gdoc",
                "name": "Roadmap",
                "mimeType": "application/vnd.google-apps.document",
                "parents": ["src_root"],
                "trashed": False,
                "shared": True,
            },
            "gsheet": {
                "id": "gsheet",
                "name": "Budget",
                "mimeType": "application/vnd.google-apps.spreadsheet",
                "parents": ["src_root"],
                "trashed": False,
                "shared": True,
                "permissions": [
                    {"id": "p_owner", "type": "user", "role": "owner", "emailAddress": "owner@example.com"},
                    {"id": "p_edit", "type": "user", "role": "writer", "emailAddress": "alice@example.com"},
                    {"id": "p_view", "type": "group", "role": "reader", "emailAddress": "team@example.com"},
                ],
            },
            "gslide": {
                "id": "gslide",
                "name": "Pitch Deck",
                "mimeType": "application/vnd.google-apps.presentation",
                "parents": ["src_root"],
                "trashed": False,
                "shared": False,
            },
            "locked": {
                "id": "locked",
                "name": "Restricted Doc",
                "mimeType": "application/vnd.google-apps.document",
                "parents": ["src_root"],
                "trashed": False,
                "capabilities": {"canCopy": False},
            },
        }
        perms = {
            "gdoc": [
                {"id": "p1", "type": "user", "role": "owner", "emailAddress": "owner@example.com"},
                {"id": "p2", "type": "user", "role": "commenter", "emailAddress": "bob@example.com"},
            ]
        }
        folders = {
            "src_root": [files["gdoc"], files["gsheet"], files["gslide"], files["locked"]],
            "dst_root": [],
        }
        client = FakeDriveClient(files, folders, permissions_by_id=perms)

        plan_info = migrate.plan_migration(
            source="src_root",
            dest="dst_root",
            db_path=self.db_path,
            engine="drive_api",
            verify_mode="checksum",
            preserve_sharing=True,
            drive_client=client,
        )
        prep = plan_info["preparation"]
        self.assertEqual(prep["breakdown"]["documents"], 2)  # gdoc + locked
        self.assertEqual(prep["breakdown"]["spreadsheets"], 1)
        self.assertEqual(prep["breakdown"]["presentations"], 1)
        self.assertEqual(prep["breakdown"]["manual_review"], 1)
        self.assertEqual(prep["breakdown"]["shared_items"], 2)

        db = MigrationStateDB(self.db_path)
        items_by_name = {it["name"]: it for it in db.get_batch_items(plan_info["batch_ids"][0])}
        self.assertEqual(items_by_name["Restricted Doc"]["status"], "MANUAL_REVIEW")
        self.assertEqual(
            [p["emailAddress"] for p in items_by_name["Budget"]["permissions"]],
            ["alice@example.com", "team@example.com"],
        )
        self.assertEqual(
            [p["emailAddress"] for p in items_by_name["Roadmap"]["permissions"]],
            ["bob@example.com"],
        )

        # Export to JSON and confirm permissions are preserved in JSON too
        json_out = os.path.join(self.tmp.name, "shared_plan.json")
        db.export_to_json(json_out)
        exported = json.loads(Path(json_out).read_text(encoding="utf-8"))
        self.assertEqual(exported["schema_version"], 3)
        self.assertTrue(exported["tables"]["perms"])
        self.assertTrue(any(r[9] >= 0 for r in exported["items_rows"]))

        # Execute batch: copies Docs/Sheets/Slides natively and shares with emails
        exec_res = migrate.execute_batches(
            db=db,
            job_id=plan_info["job_id"],
            notify_shared_users=False,
            drive_client=client,
        )
        batch_res = exec_res["batches_processed"][0]
        self.assertEqual(batch_res["permissions_applied"], 2)
        self.assertEqual(batch_res["permissions_failed"], 0)

        after_by_name = {it["name"]: it for it in db.get_batch_items(plan_info["batch_ids"][0])}
        for doc_name in ("Roadmap", "Budget", "Pitch Deck"):
            self.assertEqual(after_by_name[doc_name]["status"], "VERIFIED")
            self.assertEqual(after_by_name[doc_name]["verified_method"], "metadata_only")

        self.assertEqual(after_by_name["Budget"]["permissions_status"], "APPLIED")
        budget_dest_id = after_by_name["Budget"]["dest_id"]
        self.assertEqual(
            {(p["emailAddress"], p["role"]) for p in client.permissions_by_id[budget_dest_id]},
            {("alice@example.com", "writer"), ("team@example.com", "reader")},
        )

        # Confirm rclone plan warns about native Google Docs & sharing
        rclone_runner = FakeRcloneRunner(
            {
                "gdrive:src": [
                    {
                        "Path": "Roadmap",
                        "Name": "Roadmap",
                        "MimeType": "application/vnd.google-apps.document",
                        "Size": -1,
                    }
                ]
            }
        )
        rc_plan = migrate.plan_migration(
            source="gdrive:src",
            dest="sdrive:dst",
            db_path=os.path.join(self.tmp.name, "rc.db"),
            engine="rclone",
            preserve_sharing=True,
            rclone_runner=rclone_runner,
        )
        self.assertEqual(rc_plan["preparation"]["breakdown"]["documents"], 1)
        self.assertTrue(len(rc_plan["preparation"]["warnings"]) >= 1)

        # Confirm notebook Cell 1 exposes Preserve_Sharing and Notify_Shared_Users
        nb_path = Path(__file__).resolve().parent.parent / "xfilemanager.ipynb"
        nb = json.loads(nb_path.read_text(encoding="utf-8"))
        cell1_src = "".join(nb["cells"][1]["source"])
        self.assertIn("Preserve_Sharing", cell1_src)
        self.assertIn("Notify_Shared_Users", cell1_src)

    def test_baseline_and_consistency_report_with_error_docs(self) -> None:
        files = {
            "f1": {"id": "f1", "name": "part1.bin", "mimeType": "application/octet-stream", "size": "1000", "md5Checksum": "m1", "parents": ["src"], "trashed": False},
            "f2": {"id": "f2", "name": "part2.bin", "mimeType": "application/octet-stream", "size": "1000", "md5Checksum": "m2", "parents": ["src"], "trashed": False},
        }
        client = FakeDriveClient(files, {"src": [files["f1"], files["f2"]], "dst": []})
        json_out = os.path.join(self.tmp.name, "report_state.json")

        # 1. Plan determines full size upfront (2000 B across 2 batches)
        plan_info = migrate.plan_migration(
            source="src",
            dest="dst",
            db_path=self.db_path,
            engine="drive_api",
            verify_mode="checksum",
            batch_size=1,
            drive_client=client,
        )
        self.assertEqual(plan_info["baseline"]["total_size_bytes"], 2000)
        self.assertEqual(plan_info["baseline"]["copyable_items"], 2)
        self.assertEqual(plan_info["baseline"]["planned_batches"], 2)

        # 2. Run batch 1 -> JSON includes IN_PROGRESS consistency report (50%)
        db = MigrationStateDB(self.db_path)
        res1 = migrate.execute_batches(
            db=db,
            job_id=plan_info["job_id"],
            single_batch=True,
            export_json_path=json_out,
            drive_client=client,
        )
        mid_report = res1["consistency_report"]
        self.assertEqual(mid_report["status"], "IN_PROGRESS")
        self.assertFalse(mid_report["is_final"])
        self.assertEqual(mid_report["expected"]["total_size_bytes"], 2000)
        self.assertEqual(mid_report["transferred"]["transferred_size_bytes"], 1000)
        self.assertEqual(mid_report["transferred"]["remaining_size_bytes"], 1000)
        self.assertEqual(mid_report["transferred"]["size_coverage_pct"], 50.0)
        self.assertEqual(mid_report["batches"]["next_batch_number"], 2)

        exported_mid = json.loads(Path(json_out).read_text(encoding="utf-8"))
        self.assertEqual(exported_mid["jobs"][0]["consistency_report"]["status"], "IN_PROGRESS")

        # 3. Run batch 2 -> Final consistency report is CONSISTENT_COMPLETE (100%)
        res2 = migrate.execute_batches(
            db=db,
            job_id=plan_info["job_id"],
            single_batch=True,
            export_json_path=json_out,
            drive_client=client,
        )
        final_report = res2["consistency_report"]
        self.assertEqual(final_report["status"], "CONSISTENT_COMPLETE")
        self.assertTrue(final_report["is_final"])
        self.assertTrue(final_report["is_consistent"])
        self.assertEqual(final_report["transferred"]["size_delta_bytes"], 0)
        self.assertEqual(final_report["transferred"]["size_coverage_pct"], 100.0)
        self.assertEqual(final_report["error_count"], 0)

        # 4. Verify error_files documentation when a file or permission fails
        err_db_path = os.path.join(self.tmp.name, "err.db")
        class FailingClient(FakeDriveClient):
            def copy_file(self, source_id, dest_parent_id, name):
                if name == "part2.bin":
                    raise RuntimeError("Quota exceeded on part2")
                return super().copy_file(source_id, dest_parent_id, name)

        err_client = FailingClient(files, {"src": [files["f1"], files["f2"]], "dst": []})
        err_res = migrate.run_migration(
            source="src",
            dest="dst",
            db_path=err_db_path,
            engine="drive_api",
            verify_mode="checksum",
            batch_size=2,
            export_json_path=json_out,
            drive_client=err_client,
        )
        err_report = err_res["execution"]["consistency_report"]
        self.assertEqual(err_report["status"], "COMPLETED_WITH_ISSUES")
        self.assertFalse(err_report["is_consistent"])
        self.assertEqual(err_report["error_count"], 1)
        self.assertEqual(err_report["error_files"][0]["name"], "part2.bin")
        self.assertIn("Quota exceeded", err_report["error_files"][0]["error_message"])

    def test_throttled_progress_during_plan_preparation(self) -> None:
        files = {
            f"f{i}": {
                "id": f"f{i}",
                "name": f"file_{i}.bin",
                "mimeType": "application/octet-stream",
                "size": "100",
                "md5Checksum": f"m{i}",
                "parents": ["src"],
                "trashed": False,
            }
            for i in range(10)
        }
        client = FakeDriveClient(files, {"src": list(files.values()), "dst": []})
        events: list[dict] = []
        # High interval ensures intermediate items are throttled while start & end (force=True) emit
        progress = ThrottledProgress(interval_sec=60.0, callback=events.append)

        migrate.plan_migration(
            source="src",
            dest="dst",
            db_path=self.db_path,
            engine="drive_api",
            verify_mode="checksum",
            drive_client=client,
            progress=progress,
        )
        self.assertEqual(len(events), 2)
        self.assertEqual(events[0]["items"], 0)
        self.assertEqual(events[-1]["items"], 10)
        self.assertEqual(events[-1]["total_bytes"], 1000)
        self.assertEqual(events[-1]["current"], "complete")

        # Verify notebook Cell 0 defines MigProgress and Cell 1/8 wire it
        nb_path = Path(__file__).resolve().parent.parent / "xfilemanager.ipynb"
        nb = json.loads(nb_path.read_text(encoding="utf-8"))
        self.assertIn("class MigProgress", "".join(nb["cells"][0]["source"]))
        self.assertIn("MigProgress", "".join(nb["cells"][1]["source"]))
        self.assertIn("MigProgress", "".join(nb["cells"][9]["source"]))

    def test_same_cell_auto_resume_hidden_ids_and_download_link(self) -> None:
        nb_path = Path(__file__).resolve().parent.parent / "xfilemanager.ipynb"
        nb = json.loads(nb_path.read_text(encoding="utf-8"))
        cell0_src = "".join(nb["cells"][0]["source"])
        cell1_src = "".join(nb["cells"][1]["source"])
        cell8_src = "".join(nb["cells"][9]["source"])

        # Batch_ID and Job_ID must NOT appear as #@param widgets in Cell 1 or Cell 8
        for src in (cell1_src, cell8_src):
            self.assertNotIn("Batch_ID = 0 #@param", src)
            self.assertNotIn("Job_ID = 0 #@param", src)
            self.assertNotIn("Download_After_Batch", src)
            self.assertIn("find_resumable_job", src)
            self.assertIn("render_migration_json_link", src)
            self.assertIn("[Verification]", src)

        # Build shared Cell 0 namespace and simulate a pre-existing 2-batch job in JSON
        shared_start = cell0_src.index("# ---- Shared Migration Constants & Helpers")
        shared_end = cell0_src.index("# Assuming these helper functions/regexes exist in your environment")
        shared_defs = cell0_src[shared_start:shared_end].split("migration_job_state = None")[0]

        json_path = os.path.join(self.tmp.name, "same_cell_state.json")
        auto_downloads = []

        class _FakeColabFiles:
            def download(self, p):
                auto_downloads.append(p)

        ns = {
            "os": os,
            "re": __import__("re"),
            "json": json,
            "hashlib": __import__("hashlib"),
            "mimetypes": __import__("mimetypes"),
            "subprocess": __import__("subprocess"),
            "tempfile": __import__("tempfile"),
            "datetime": __import__("datetime").datetime,
            "timezone": __import__("datetime").timezone,
            "colab_files": _FakeColabFiles(),
            "Migration_JSON_Path": json_path,
        }
        exec(compile(shared_defs, "cell0_shared.py", "exec"), ns)

        state = ns["JsonMigrationState"](json_path)
        item1 = {"relative_path": "a.bin", "name": "a.bin", "mime_type": "application/octet-stream", "source_id": "s1", "dest_id": "d1", "size": 100, "source_md5": "m1", "dest_md5": "m1", "verified_method": "checksum", "status": "VERIFIED"}
        item2 = {"relative_path": "b.bin", "name": "b.bin", "mime_type": "application/octet-stream", "source_id": "s2", "dest_id": "d2", "size": 200, "source_md5": "m2", "dest_md5": "m2", "verified_method": "checksum", "status": "VERIFIED"}
        baseline = ns["compute_job_baseline"]([item1, item2], total_batches=2)
        jid = state.create_job("src_id", "dst_id", "drive_api", "checksum", options={"verify_mode": "checksum", "baseline": baseline})
        b1 = state.create_batch(jid, 1, "drive_api", "checksum", "src_id", "dst_id", status="DONE")
        state.add_items(b1, [item1])
        b2 = state.create_batch(jid, 2, "drive_api", "checksum", "src_id", "dst_id", status="PLANNED")
        state.add_items(b2, [item2])

        # find_resumable_job must find the existing job even when Source & Destination are still filled in
        found = ns["find_resumable_job"](state, "drive_api", source="src_id", dest="dst_id")
        self.assertIsNotNone(found)
        self.assertEqual(found["id"], jid)

        # Executing Cell 1 in Run Next Batch with Source & Destination still filled must NOT re-plan a 2nd job
        cell1_mod = cell1_src.replace('Operation = "Status"', 'Operation = "Resume Job"').replace("Max_Batches = 0", "Max_Batches = 1").replace('Source = ""', 'Source = "src_id"').replace('Destination = ""', 'Destination = "dst_id"')
        # Stub _DriveAPIClient in cell1_mod so it runs cleanly without googleapiclient installed locally
        stub_cls = '''
class _DriveAPIClient:
    def __init__(self, creds_file=None):
        pass
'''
        cell1_mod = cell1_mod.replace("class _DriveAPIClient:", "class _UnusedDriveAPIClient:") + "\n"
        cell1_mod = cell1_mod.replace("class _UnusedDriveAPIClient:", stub_cls + "\nclass _UnusedDriveAPIClient:")
        exec(compile(cell1_mod, "cell1_resume.py", "exec"), dict(ns))

        reloaded = json.loads(Path(json_path).read_text(encoding="utf-8"))
        # Still only 1 job (no duplicate re-crawl), Batch 2 completed, and zero automatic browser downloads
        self.assertEqual(len(reloaded["jobs"]), 1)
        self.assertEqual(reloaded["jobs"][0]["consistency_report"]["status"], "CONSISTENT_COMPLETE")
        self.assertEqual(len(auto_downloads), 0)

    def test_transfer_method_dropdown_source_dir_vs_content(self) -> None:
        nb_path = Path(__file__).resolve().parent.parent / "xfilemanager.ipynb"
        nb = json.loads(nb_path.read_text(encoding="utf-8"))
        cell0_src = "".join(nb["cells"][0]["source"])
        cell1_src = "".join(nb["cells"][1]["source"])
        cell8_src = "".join(nb["cells"][9]["source"])

        shared_start = cell0_src.index("# ---- Shared Migration Constants & Helpers")
        shared_end = cell0_src.index("# Assuming these helper functions/regexes exist in your environment")
        shared_defs = cell0_src[shared_start:shared_end].split("migration_job_state = None")[0]

        ast.parse(shared_defs)
        ast.parse(cell1_src)
        ast.parse(cell8_src)

        for src in (cell1_src, cell8_src):
            self.assertIn('#@param ["SourceDir -> Dest/", "SourceDir Content -> Dest/"]', src)
            self.assertIn("Transfer_Method =", src)

        ns = {
            "os": os,
            "re": __import__("re"),
            "json": json,
            "hashlib": __import__("hashlib"),
            "mimetypes": __import__("mimetypes"),
            "subprocess": __import__("subprocess"),
            "tempfile": __import__("tempfile"),
            "datetime": __import__("datetime").datetime,
            "timezone": __import__("datetime").timezone,
            "colab_files": None,
            "Migration_JSON_Path": os.path.join(self.tmp.name, "tm_state.json"),
        }
        exec(compile(shared_defs, "cell0_shared.py", "exec"), ns)

        # Helper path tests for rclone remote & local paths
        self.assertEqual(ns["extract_rclone_source_dir_name"]("gdrive:Team/FolderA/"), "FolderA")
        self.assertEqual(ns["extract_rclone_source_dir_name"]("gdrive:"), "gdrive")
        self.assertEqual(ns["join_rclone_target"]("sdrive:", "FolderA"), "sdrive:FolderA")
        self.assertEqual(ns["join_rclone_target"]("sdrive:DestRoot/", "FolderA"), "sdrive:DestRoot/FolderA")

        # Local crawl under both modes
        local_src = os.path.join(self.tmp.name, "FolderA")
        os.makedirs(os.path.join(local_src, "Sub"), exist_ok=True)
        Path(os.path.join(local_src, "Sub", "a.bin")).write_bytes(b"hello")

        content_items = ns["crawl_local_source_items"](local_src, "size", include_source_dir=False)
        self.assertEqual([i["relative_path"] for i in content_items], ["Sub/a.bin"])

        dir_items = ns["crawl_local_source_items"](local_src, "size", include_source_dir=True)
        self.assertEqual([i["relative_path"] for i in dir_items], ["FolderA/Sub/a.bin"])

        # Cell 1 Drive Plan under "SourceDir -> Dest/" keeps Dest/<SourceDir>/... prefix
        json_drive = os.path.join(self.tmp.name, "drive_dir_state.json")
        stub_cls = '''
class _DriveAPIClient:
    def __init__(self, creds_file=None):
        pass
    def get_meta(self, fid):
        return {"id": fid, "name": "FolderA", "mimeType": "application/vnd.google-apps.folder"}
    def list_folder(self, fid, include_permissions=False):
        if fid == "src_folder_id":
            return [{"id": "f1", "name": "doc.bin", "mimeType": "application/octet-stream", "size": "5", "md5Checksum": "abc", "parents": ["src_folder_id"], "trashed": False}]
        return []
'''
        c1_plan = (
            cell1_src.replace('Operation = "Status"', 'Operation = "Plan"')
            .replace('Transfer_Method = "SourceDir Content -> Dest/"', 'Transfer_Method = "SourceDir -> Dest/"')
            .replace('Source = ""', 'Source = "src_folder_id"')
            .replace('Destination = ""', 'Destination = "dst_folder_id"')
            .replace('State_JSON = ""', f'State_JSON = {json.dumps(json_drive)}')
        )
        c1_plan = c1_plan.replace("class _DriveAPIClient:", stub_cls + "\nclass _UnusedDriveAPIClient:")
        exec(compile(c1_plan, "cell1_plan_dir.py", "exec"), dict(ns))
        saved_drive = json.loads(Path(json_drive).read_text(encoding="utf-8"))
        self.assertEqual(saved_drive["schema_version"], 4)
        self.assertEqual(saved_drive["jobs"][0]["options"]["transfer_method"], "SourceDir -> Dest/")
        hydrated_drive = ns["JsonMigrationState"](json_drive)
        self.assertEqual(hydrated_drive.data["items"][0]["relative_path"], "FolderA/doc.bin")

        # Cell 8 rclone Plan under "SourceDir -> Dest/" resolves batch dest_root to remote:Dest/FolderA
        json_rclone = os.path.join(self.tmp.name, "rclone_dir_state.json")
        c8_plan = (
            cell8_src.replace('Operation = "Status"', 'Operation = "Plan"')
            .replace('Transfer_Method = "SourceDir Content -> Dest/"', 'Transfer_Method = "SourceDir -> Dest/"')
            .replace('Source = ""', f'Source = {json.dumps(local_src)}')
            .replace('Destination = ""', 'Destination = "sdrive:Dest"')
            .replace('State_JSON = ""', f'State_JSON = {json.dumps(json_rclone)}')
        )
        exec(compile(c8_plan, "cell8_plan_dir.py", "exec"), dict(ns))
        saved_rc = json.loads(Path(json_rclone).read_text(encoding="utf-8"))
        self.assertEqual(saved_rc["schema_version"], 4)
        self.assertEqual(saved_rc["jobs"][0]["dest_root"], "sdrive:Dest")
        self.assertEqual(saved_rc["jobs"][0]["options"]["transfer_method"], "SourceDir -> Dest/")
        self.assertEqual(saved_rc["batches"][0]["dest_root"], "sdrive:Dest/FolderA")
        hydrated_rc = ns["JsonMigrationState"](json_rclone)
        self.assertEqual(hydrated_rc.data["items"][0]["relative_path"], "Sub/a.bin")

        # Cell 1 "Plan and Start" plans and keeps running batches until the job is done
        self.assertIn('"Plan and Start"', cell1_src)
        json_ps = os.path.join(self.tmp.name, "plan_and_start_state.json")
        ps_stub_cls = '''
class _DriveAPIClient:
    def __init__(self, creds_file=None):
        pass
    def list_folder(self, fid, include_permissions=False):
        if fid == "src_ps":
            return [
                {"id": "f1", "name": "f1.bin", "mimeType": "application/octet-stream", "size": "10", "md5Checksum": "m1", "parents": ["src_ps"], "trashed": False},
                {"id": "f2", "name": "f2.bin", "mimeType": "application/octet-stream", "size": "10", "md5Checksum": "m2", "parents": ["src_ps"], "trashed": False},
            ]
        return []
    def copy_file(self, src_id, dst_parent_id, name):
        m = "m1" if src_id == "f1" else "m2"
        return {"id": f"dst_{src_id}", "name": name, "mimeType": "application/octet-stream", "size": "10", "md5Checksum": m, "parents": [dst_parent_id], "trashed": False}
'''
        c1_ps = (
            cell1_src.replace('Operation = "Status"', 'Operation = "Plan and Start"')
            .replace('Transfer_Method = "SourceDir -> Dest/"', 'Transfer_Method = "SourceDir Content -> Dest/"')
            .replace("Batch_Size = 100", "Batch_Size = 1")
            .replace('Source = ""', 'Source = "src_ps"')
            .replace('Destination = ""', 'Destination = "dst_ps"')
            .replace('State_JSON = ""', f'State_JSON = {json.dumps(json_ps)}')
            .replace("class _DriveAPIClient:", ps_stub_cls + "\nclass _UnusedDriveAPIClient:")
        )
        exec(compile(c1_ps, "cell1_plan_and_start.py", "exec"), dict(ns))
        ps_state = json.loads(Path(json_ps).read_text(encoding="utf-8"))
        self.assertEqual(len(ps_state["jobs"]), 1)
        self.assertEqual([b["status"] for b in ps_state["batches"]], ["DONE", "DONE"])
        self.assertEqual(ps_state["jobs"][0]["consistency_report"]["status"], "CONSISTENT_COMPLETE")
        self.assertEqual(ps_state["jobs"][0]["totals"]["runs"], 2)
        self.assertEqual([r["batch_number"] for r in ps_state["jobs"][0]["run_log"]], [1, 2])

    def test_cell1_resolves_colab_drive_paths_urls_and_retries(self) -> None:
        nb_path = Path(__file__).resolve().parent.parent / "xfilemanager.ipynb"
        nb = json.loads(nb_path.read_text(encoding="utf-8"))
        cell0_src = "".join(nb["cells"][0]["source"])
        cell1_src = "".join(nb["cells"][1]["source"])
        ast.parse(cell1_src)

        shared_start = cell0_src.index("# ---- Shared Migration Constants & Helpers")
        shared_end = cell0_src.index("# Assuming these helper functions/regexes exist in your environment")
        shared_defs = cell0_src[shared_start:shared_end].split("migration_job_state = None")[0]

        ns = {
            "os": os,
            "re": __import__("re"),
            "json": json,
            "hashlib": __import__("hashlib"),
            "mimetypes": __import__("mimetypes"),
            "subprocess": __import__("subprocess"),
            "tempfile": __import__("tempfile"),
            "datetime": __import__("datetime").datetime,
            "timezone": __import__("datetime").timezone,
            "colab_files": None,
            "Migration_JSON_Path": os.path.join(self.tmp.name, "resolve_state.json"),
        }
        exec(compile(shared_defs, "cell0_shared.py", "exec"), ns)

        # Extract Cell 1 class & helper defs up to `_default_json =`
        cell1_defs = cell1_src.split('_default_json = globals().get')[0]
        exec(compile(cell1_defs, "cell1_defs.py", "exec"), ns)

        self.assertEqual(
            ns["_extract_drive_url_id"]("https://drive.google.com/drive/u/0/folders/1AbC_dEf-123?usp=sharing"),
            "1AbC_dEf-123",
        )
        self.assertEqual(
            ns["_parse_mounted_drive_path"]("/content/drive/MyDrive/ملفات غراس الخير"),
            ("mydrive", ["ملفات غراس الخير"]),
        )
        self.assertEqual(
            ns["_parse_mounted_drive_path"]("/content/drive/Shareddrives/Team Archive/2026"),
            ("shared", ["Team Archive", "2026"]),
        )

        class _FakeReq:
            def __init__(self, fn):
                self._fn = fn
            def execute(self):
                return self._fn()

        class _FakeDrivesApi:
            def list(self, pageSize=100, pageToken=None):
                return _FakeReq(lambda: {"drives": [{"id": "0ADrive123", "name": "Team Archive"}]})

        class _FakeFilesApi:
            def __init__(self):
                self.calls = 0
            def list(self, q="", fields="", pageSize=10, pageToken=None, supportsAllDrives=True, includeItemsFromAllDrives=True):
                def _run():
                    self.calls += 1
                    if "'root' in parents" in q and "name =" not in q:
                        return {
                            "files": [
                                {
                                    "id": "sc_arabic",
                                    "name": "ملفات غراس الخير\u200f ",
                                    "mimeType": "application/vnd.google-apps.shortcut",
                                    "shortcutDetails": {"targetId": "1ArabicFolderId", "targetMimeType": "application/vnd.google-apps.folder"},
                                },
                                {"id": "other_1", "name": "OtherFolder", "mimeType": "application/vnd.google-apps.folder"},
                            ]
                        }
                    if "sharedWithMe = true" in q:
                        return {"files": [{"id": "1SharedMeId", "name": "SharedOnly", "mimeType": "application/vnd.google-apps.folder"}]}
                    if "'0ADrive123' in parents" in q and "2026" in q:
                        return {"files": [{"id": "1Sub2026Id", "name": "2026", "mimeType": "application/vnd.google-apps.folder"}]}
                    return {"files": []}
                return _FakeReq(_run)

        class _FakeAboutApi:
            def get(self, fields=""):
                return _FakeReq(lambda: {"user": {"emailAddress": "tester@example.com"}})

        class _FakeSvc:
            def __init__(self):
                self._files = _FakeFilesApi()
                self._drives = _FakeDrivesApi()
                self._about = _FakeAboutApi()
            def files(self):
                return self._files
            def drives(self):
                return self._drives
            def about(self):
                return self._about

        client = object.__new__(ns["_DriveAPIClient"])
        client.svc = _FakeSvc()
        client._fcache = {}

        # Resolves shortcut even with RTL mark + trailing space via Unicode normalization
        self.assertEqual(client.resolve_target_id("/content/drive/MyDrive/ملفات غراس الخير"), "1ArabicFolderId")
        # Falls back to Shared with me when not under MyDrive root
        self.assertEqual(client.resolve_target_id("/content/drive/MyDrive/SharedOnly"), "1SharedMeId")
        self.assertEqual(client.resolve_target_id("/content/drive/MyDrive"), "root")
        self.assertEqual(client.resolve_target_id("/content/drive/Shareddrives/Team Archive/2026"), "1Sub2026Id")
        self.assertEqual(client.resolve_target_id("https://drive.google.com/drive/folders/1XYZ789"), "1XYZ789")
        self.assertEqual(client.resolve_target_id("raw_folder_id_01"), "raw_folder_id_01")
        with self.assertRaises(ValueError) as ctx:
            client.resolve_target_id("/content/drive/MyDrive/NoSuchFolder")
        self.assertIn("tester@example.com", str(ctx.exception))
        self.assertIn("OtherFolder", str(ctx.exception))

        # Verify _exec retries transient 403 userRateLimitExceeded
        attempts = {"n": 0}
        class _FakeResp:
            status = 403
        class _RateErr(Exception):
            resp = _FakeResp()
        def _flaky():
            attempts["n"] += 1
            if attempts["n"] < 2:
                raise _RateErr("userRateLimitExceeded")
            return {"ok": True}
        ns["_mig_time"].sleep = lambda _s: None
        self.assertEqual(client._exec(_FakeReq(_flaky)), {"ok": True})
        self.assertEqual(attempts["n"], 2)

    def test_v3_state_upgrades_previous_v2_file_and_rejects_v1(self) -> None:
        nb_path = Path(__file__).resolve().parent.parent / "xfilemanager.ipynb"
        nb = json.loads(nb_path.read_text(encoding="utf-8"))
        cell0_src = "".join(nb["cells"][0]["source"])
        cell1_src = "".join(nb["cells"][1]["source"])

        shared_start = cell0_src.index("# ---- Shared Migration Constants & Helpers")
        shared_end = cell0_src.index("# Assuming these helper functions/regexes exist in your environment")
        shared_defs = cell0_src[shared_start:shared_end].split("migration_job_state = None")[0]

        ns = {
            "os": os,
            "re": __import__("re"),
            "json": json,
            "hashlib": __import__("hashlib"),
            "mimetypes": __import__("mimetypes"),
            "subprocess": __import__("subprocess"),
            "tempfile": __import__("tempfile"),
            "datetime": __import__("datetime").datetime,
            "timezone": __import__("datetime").timezone,
            "colab_files": None,
            "drive": None,
        }
        exec(compile(shared_defs, "cell0_shared.py", "exec"), ns)

        # Build a realistic legacy schema_version=1 verbose JSON at Batch 4 (batches 1..4 DONE, batch 5 PLANNED)
        perms = [
            {"type": "user", "role": "writer", "emailAddress": "editor1@example.com"},
            {"type": "user", "role": "writer", "emailAddress": "editor2@example.com"},
            {"type": "group", "role": "reader", "emailAddress": "archive@example.com"},
        ]
        v1_items = []
        v1_batches = []
        iid = 1
        for bnum in range(1, 6):
            done_b = bnum <= 4
            v1_batches.append({
                "id": bnum,
                "job_id": 1,
                "batch_number": bnum,
                "engine": "drive_api",
                "verify_mode": "checksum",
                "status": "DONE" if done_b else "PLANNED",
                "source_root": "1SrcFolderId",
                "dest_root": "1DstFolderId",
                "total_bytes": 100 * 1024,
                "item_count": 100,
                "error_message": None,
                "created_at": "2026-12-03T12:00:00+00:00",
                "updated_at": "2026-12-03T12:00:00+00:00",
            })
            for k in range(100):
                fname = f"vid_{bnum}_{k:03d}.mp4"
                v1_items.append({
                    "id": iid,
                    "batch_id": bnum,
                    "relative_path": f"ملفات غراس الخير/مجلد فرعي طويل للاختبار/{fname}",
                    "name": fname,
                    "mime_type": "video/mp4",
                    "is_native_doc": 0,
                    "source_id": f"1SrcItemId_{iid:05d}_abcdefghijk",
                    "source_parent_id": "1SrcSubId",
                    "dest_id": f"1DstItemId_{iid:05d}_abcdefghijk" if done_b else None,
                    "dest_parent_id": "1DstSubId" if done_b else None,
                    "size": 1024,
                    "source_md5": "d41d8cd98f00b204e9800998ecf8427e",
                    "dest_md5": "d41d8cd98f00b204e9800998ecf8427e" if done_b else None,
                    "verified_method": "checksum" if done_b else None,
                    "status": "VERIFIED" if done_b else "PENDING",
                    "permissions": perms,
                    "permissions_status": "APPLIED" if done_b else "PENDING",
                    "permissions_error": None,
                    "error_message": None,
                    "created_at": "2026-12-03T12:00:00+00:00",
                    "updated_at": "2026-12-03T12:00:00+00:00",
                })
                iid += 1

        baseline = ns["compute_job_baseline"](v1_items, total_batches=5)
        legacy_job = {
            "id": 1,
            "source_root": "1SrcFolderId",
            "dest_root": "1DstFolderId",
            "engine": "drive_api",
            "verify_mode": "checksum",
            "is_local_source": 0,
            "options": {"verify_mode": "checksum", "transfer_method": "SourceDir -> Dest/", "preserve_sharing": False},
            "baseline": baseline,
        }
        v1_payload = {
            "schema_version": 1,
            "exported_at": "2026-12-03T12:00:00+00:00",
            "jobs": [{
                "id": 1,
                "source_root": "1SrcFolderId",
                "dest_root": "1DstFolderId",
                "engine": "drive_api",
                "verify_mode": "checksum",
                "is_local_source": 0,
                "options": {"verify_mode": "checksum", "transfer_method": "SourceDir -> Dest/", "preserve_sharing": False, "baseline": baseline},
                "baseline": baseline,
            }],
            "batches": v1_batches,
            "items": v1_items,
        }
        v1_path = os.path.join(self.tmp.name, "v1_migration_state.json")
        Path(v1_path).write_text(json.dumps(v1_payload, indent=2, ensure_ascii=False), encoding="utf-8")
        with self.assertRaises(ValueError):
            ns["JsonMigrationState"](v1_path)

        state_path = os.path.join(self.tmp.name, "batch4_migration_state.json")
        Path(state_path).write_text(json.dumps(_legacy_v2_payload([legacy_job], v1_batches, v1_items), ensure_ascii=False), encoding="utf-8")
        legacy_state = ns["JsonMigrationState"](state_path)
        self.assertEqual(legacy_state.loaded_schema_version, 2)
        self.assertEqual(len(legacy_state.data["items"]), 500)
        self.assertEqual(legacy_state.data["items"][0]["relative_path"], v1_items[0]["relative_path"])
        self.assertEqual(legacy_state.data["items"][0]["permissions"], perms)
        self.assertIsNone(legacy_state.data["items"][0]["xfer"])

        stub_cls = '''
class _DriveAPIClient:
    def __init__(self, creds_file=None):
        self._fcache = {}
    def ensure_folder(self, parent_id, name):
        return f"dir_{name}"
    def list_folder(self, fid, include_permissions=False):
        return []
    def copy_file(self, src_id, dst_parent_id, name):
        return {
            "id": f"dst_{src_id}",
            "name": name,
            "mimeType": "video/mp4",
            "size": "1024",
            "md5Checksum": "d41d8cd98f00b204e9800998ecf8427e",
            "parents": [dst_parent_id],
            "trashed": False,
        }
'''
        c1_run5 = (
            cell1_src.replace('Operation = "Status"', 'Operation = "Resume Job"').replace("Max_Batches = 0", "Max_Batches = 1")
            .replace('Source = ""', 'Source = "/content/drive/MyDrive/ملفات غراس الخير"')
            .replace('Destination = ""', 'Destination = "/content/drive/Shareddrives/Team/Migration"')
            .replace("Preserve_Sharing = True", "Preserve_Sharing = False")
            .replace('State_JSON = ""', f'State_JSON = {json.dumps(state_path)}')
            .replace("class _DriveAPIClient:", stub_cls + "\nclass _UnusedDriveAPIClient:")
        )
        ns["Migration_JSON_Path"] = state_path
        exec(compile(c1_run5, "cell1_batch5.py", "exec"), dict(ns))

        raw_v4 = json.loads(Path(state_path).read_text(encoding="utf-8"))
        self.assertEqual(raw_v4["schema_version"], 4)
        self.assertIn("items_rows", raw_v4)
        self.assertEqual(len(raw_v4["tables"]["perms"]), 1)
        self.assertEqual(raw_v4["tables"]["xfer"], ["", "copied", "existing"])
        self.assertTrue(raw_v4["jobs"][0]["uid"])
        self.assertEqual(raw_v4["jobs"][0]["totals"]["copied_items"], 100)

        report_path = ns["default_report_path_for_state"](state_path)
        self.assertTrue(os.path.isfile(report_path))
        report_json = json.loads(Path(report_path).read_text(encoding="utf-8"))
        self.assertEqual(report_json["report_type"], "FINAL_JOB_REPORT")
        self.assertEqual(report_json["consistency_report"]["status"], "CONSISTENT_COMPLETE")
        self.assertEqual(report_json["consistency_report"]["transferred"]["verified_items"], 500)
        cr = report_json["consistency_report"]
        self.assertEqual(cr["origin"]["copied"]["items"], 100)
        self.assertEqual(cr["origin"]["unrecorded"]["items"], 400)
        self.assertEqual(cr["checks"]["passed"]["checksum"]["items"], 500)
        self.assertEqual(cr["checks"]["passed"]["checksum"]["bytes"], 500 * 1024)
        self.assertEqual(cr["checks"]["failed_by_reason"], {})
        self.assertTrue(cr["checks"]["size_matches_baseline"])
        self.assertEqual(cr["throughput"]["copied_items"], 100)
        self.assertEqual(report_json["run_summary"]["copied_bytes"], 100 * 1024)

        imp_db = MigrationStateDB(os.path.join(self.tmp.name, "imported_v3.db"))
        imp_res = imp_db.import_from_json(state_path, replace=True)
        self.assertEqual(imp_res["items_imported"], 500)

    def test_rsync_hybrid_mode_defers_docs_and_sharing_to_end(self) -> None:
        nb_path = Path(__file__).resolve().parent.parent / "xfilemanager.ipynb"
        nb = json.loads(nb_path.read_text(encoding="utf-8"))
        cell0_src = "".join(nb["cells"][0]["source"])
        cell1_src = "".join(nb["cells"][1]["source"])

        shared_start = cell0_src.index("# ---- Shared Migration Constants & Helpers")
        shared_end = cell0_src.index("# Assuming these helper functions/regexes exist in your environment")
        shared_defs = cell0_src[shared_start:shared_end].split("migration_job_state = None")[0]

        src_mount = os.path.join(self.tmp.name, "src_mount", "FolderA")
        dst_mount = os.path.join(self.tmp.name, "dst_mount")
        os.makedirs(os.path.join(src_mount, "Sub"), exist_ok=True)
        os.makedirs(dst_mount, exist_ok=True)
        Path(os.path.join(src_mount, "Sub", "one.bin")).write_bytes(b"12345")
        Path(os.path.join(src_mount, "two.bin")).write_bytes(b"12345678")

        import shutil
        real_subprocess = __import__("subprocess")

        class _FakeSubprocess:
            CalledProcessError = real_subprocess.CalledProcessError
            PIPE = real_subprocess.PIPE
            @staticmethod
            def run(cmd, **kwargs):
                if cmd and cmd[0] == "rsync":
                    m_idx = cmd.index("--files-from")
                    mfile = cmd[m_idx + 1]
                    s_dir = cmd[-2]
                    d_dir = cmd[-1]
                    for rel in Path(mfile).read_text(encoding="utf-8").splitlines():
                        rel = rel.strip()
                        if not rel:
                            continue
                        sp = os.path.join(s_dir, rel)
                        dp = os.path.join(d_dir, rel)
                        os.makedirs(os.path.dirname(dp), exist_ok=True)
                        shutil.copy2(sp, dp)
                    class _Res:
                        returncode = 0
                        stdout = ""
                        stderr = ""
                    return _Res()
                return real_subprocess.run(cmd, **kwargs)

        ns = {
            "os": os,
            "re": __import__("re"),
            "json": json,
            "hashlib": __import__("hashlib"),
            "mimetypes": __import__("mimetypes"),
            "subprocess": _FakeSubprocess,
            "tempfile": __import__("tempfile"),
            "datetime": __import__("datetime").datetime,
            "timezone": __import__("datetime").timezone,
            "colab_files": None,
            "drive": None,
        }
        exec(compile(shared_defs, "cell0_shared.py", "exec"), ns)

        state_path = os.path.join(self.tmp.name, "rsync_hybrid_state.json")
        state = ns["JsonMigrationState"](state_path)
        items = [
            {
                "relative_path": "FolderA/Sub/one.bin",
                "name": "one.bin",
                "mime_type": "application/octet-stream",
                "is_native_doc": 0,
                "source_id": "id_one",
                "size": 5,
                "permissions": [{"type": "user", "role": "writer", "emailAddress": "alice@example.com"}],
                "status": "PENDING",
            },
            {
                "relative_path": "FolderA/Sheet1",
                "name": "Sheet1",
                "mime_type": "application/vnd.google-apps.spreadsheet",
                "is_native_doc": 1,
                "source_id": "id_sheet",
                "size": None,
                "permissions": [{"type": "user", "role": "reader", "emailAddress": "bob@example.com"}],
                "status": "PENDING",
            },
            {
                "relative_path": "FolderA/two.bin",
                "name": "two.bin",
                "mime_type": "application/octet-stream",
                "is_native_doc": 0,
                "source_id": "id_two",
                "size": 8,
                "permissions": [{"type": "user", "role": "writer", "emailAddress": "alice@example.com"}],
                "status": "PENDING",
            },
        ]
        baseline = ns["compute_job_baseline"](items, total_batches=2)
        with state.batch_transaction():
            jid = state.create_job(
                "src_drive_id",
                "dst_drive_id",
                "drive_api",
                "size",
                options={
                    "verify_mode": "size",
                    "transfer_method": "SourceDir -> Dest/",
                    "preserve_sharing": True,
                    "source_mount_path": src_mount,
                    "dest_mount_path": dst_mount,
                    "baseline": baseline,
                },
            )
            b1 = state.create_batch(jid, 1, "drive_api", "size", "src_drive_id", "dst_drive_id")
            state.add_items(b1, items[:2])  # one.bin + Sheet1
            b2 = state.create_batch(jid, 2, "drive_api", "size", "src_drive_id", "dst_drive_id")
            state.add_items(b2, items[2:])  # two.bin

        api_events = {"copies": [], "perms": []}

        stub_cls = '''
class _DriveAPIClient:
    def __init__(self, creds_file=None):
        self._fcache = {}
    def ensure_folder(self, parent_id, name):
        return f"{parent_id}/{name}"
    def copy_file(self, src_id, dst_parent_id, name):
        _api_events["copies"].append((src_id, dst_parent_id, name))
        return {"id": f"copied_{src_id}", "name": name, "mimeType": "application/vnd.google-apps.spreadsheet", "parents": [dst_parent_id], "trashed": False}
    def list_folder(self, fid, include_permissions=False):
        if fid.endswith("FolderA/Sub"):
            return [{"id": "drv_one", "name": "one.bin", "mimeType": "application/octet-stream", "size": "5"}]
        if fid.endswith("FolderA"):
            return [{"id": "drv_two", "name": "two.bin", "mimeType": "application/octet-stream", "size": "8"}]
        return []
    def list_permissions(self, fid):
        return []
    def create_permission(self, fid, perm_body, send_notification_email=False):
        _api_events["perms"].append((fid, perm_body["emailAddress"], perm_body["role"]))
        return {"id": "p1"}
'''
        ns["_api_events"] = api_events
        ns["Migration_JSON_Path"] = state_path

        # Step 1: Run Batch 1 in rsync hybrid mode -> copies one.bin via rsync, defers Sheet1, makes ZERO Google API calls!
        c1_b1 = (
            cell1_src.replace('Operation = "Status"', 'Operation = "Resume Job"').replace("Max_Batches = 0", "Max_Batches = 1")
            .replace('Copy_Method = "Drive API (Default)"', 'Copy_Method = "rsync + Drive API (Docs & Sharing at End)"')
            .replace('State_JSON = ""', f'State_JSON = {json.dumps(state_path)}')
            .replace("class _DriveAPIClient:", stub_cls + "\nclass _UnusedDriveAPIClient:")
        )
        exec(compile(c1_b1, "cell1_rsync_b1.py", "exec"), dict(ns))
        self.assertEqual(len(api_events["copies"]), 0)
        self.assertEqual(len(api_events["perms"]), 0)
        st_after_b1 = ns["JsonMigrationState"](state_path)
        self.assertEqual([b["status"] for b in st_after_b1.list_batches(jid)], ["DONE", "PLANNED"])
        self.assertEqual(len(st_after_b1.get_deferred_api_items(jid)), 1)

        # Step 2: Run Batch 2 (final batch) -> copies two.bin via rsync AND automatically runs Grouped Google API Pass at the end!
        exec(compile(c1_b1, "cell1_rsync_b2.py", "exec"), dict(ns))
        self.assertEqual(len(api_events["copies"]), 1)
        self.assertEqual(api_events["copies"][0][0], "id_sheet")
        self.assertEqual(
            set(api_events["perms"]),
            {
                ("copied_id_sheet", "bob@example.com", "reader"),
                ("drv_one", "alice@example.com", "writer"),
                ("drv_two", "alice@example.com", "writer"),
            },
        )
        st_final = ns["JsonMigrationState"](state_path)
        self.assertEqual(st_final.get_consistency_report(jid)["status"], "CONSISTENT_COMPLETE")

    def test_override_and_update_rebatches_pending_items(self) -> None:
        nb_path = Path(__file__).resolve().parent.parent / "xfilemanager.ipynb"
        nb = json.loads(nb_path.read_text(encoding="utf-8"))
        cell0_src = "".join(nb["cells"][0]["source"])
        cell1_src = "".join(nb["cells"][1]["source"])

        shared_start = cell0_src.index("# ---- Shared Migration Constants & Helpers")
        shared_end = cell0_src.index("# Assuming these helper functions/regexes exist in your environment")
        shared_defs = cell0_src[shared_start:shared_end].split("migration_job_state = None")[0]

        ns = {
            "os": os,
            "re": __import__("re"),
            "json": json,
            "hashlib": __import__("hashlib"),
            "mimetypes": __import__("mimetypes"),
            "subprocess": __import__("subprocess"),
            "tempfile": __import__("tempfile"),
            "datetime": __import__("datetime").datetime,
            "timezone": __import__("datetime").timezone,
            "colab_files": None,
            "drive": None,
        }
        exec(compile(shared_defs, "cell0_shared.py", "exec"), ns)

        # Create 10 batches of 100 items: Batches 1..4 DONE (400 items), Batches 5..10 PLANNED (600 items)
        state_path = os.path.join(self.tmp.name, "rebatch_state.json")
        state = ns["JsonMigrationState"](state_path)
        all_items = []
        for idx in range(1, 1001):
            done_flag = idx <= 400
            all_items.append({
                "relative_path": f"FolderA/f_{idx:04d}.bin",
                "name": f"f_{idx:04d}.bin",
                "mime_type": "application/octet-stream",
                "is_native_doc": 0,
                "source_id": f"src_{idx}",
                "dest_id": f"dst_{idx}" if done_flag else None,
                "size": 100,
                "source_md5": "m1",
                "dest_md5": "m1" if done_flag else None,
                "verified_method": "checksum" if done_flag else None,
                "status": "VERIFIED" if done_flag else "PENDING",
            })
        baseline = ns["compute_job_baseline"](all_items, total_batches=10)
        with state.batch_transaction():
            jid = state.create_job(
                "1Src",
                "1Dst",
                "drive_api",
                "checksum",
                options={"verify_mode": "checksum", "auto_split": True, "batch_size": 100, "batch_size_limit": "", "preserve_sharing": False, "baseline": baseline},
            )
            for bnum in range(1, 11):
                bid = state.create_batch(jid, bnum, "drive_api", "checksum", "1Src", "1Dst", status="DONE" if bnum <= 4 else "PLANNED")
                state.add_items(bid, all_items[(bnum - 1) * 100 : bnum * 100])

        stub_cls = '''
class _DriveAPIClient:
    def __init__(self, creds_file=None):
        self._fcache = {}
    def ensure_folder(self, parent_id, name):
        return f"dir_{name}"
    def list_folder(self, fid, include_permissions=False):
        return []
    def copy_file(self, src_id, dst_parent_id, name):
        return {"id": f"d_{src_id}", "name": name, "mimeType": "application/octet-stream", "size": "100", "md5Checksum": "m1", "parents": [dst_parent_id], "trashed": False}
'''
        ns["Migration_JSON_Path"] = state_path

        # 1) Config_Source "0 - Job file" with Batch_Size=250: form settings are ignored,
        # batch 5 runs at the saved 100-item size and saved options stay 100.
        c1_job_file = (
            cell1_src.replace('Operation = "Status"', 'Operation = "Resume Job"').replace("Max_Batches = 0", "Max_Batches = 1")
            .replace("Batch_Size = 100", "Batch_Size = 250")
            .replace("Preserve_Sharing = True", "Preserve_Sharing = False")
            .replace('State_JSON = ""', f'State_JSON = {json.dumps(state_path)}')
            .replace("class _DriveAPIClient:", stub_cls + "\nclass _UnusedDriveAPIClient:")
        )
        exec(compile(c1_job_file, "cell1_job_file.py", "exec"), dict(ns))
        st1 = ns["JsonMigrationState"](state_path)
        self.assertEqual(st1.get_job(jid)["options"]["batch_size"], 100)
        b_after_job_file = st1.list_batches(jid)
        self.assertEqual([b["item_count"] for b in b_after_job_file], [100] * 10)
        self.assertEqual([b["status"] for b in b_after_job_file[:6]], ["DONE"] * 5 + ["PLANNED"])

        # 2) Config_Source "1 - Settings below" with Batch_Size=600, Batch_Size_Limit="200gb":
        # saves the options and re-packs the remaining 500 items into one batch (#6/6).
        c1_update_perm = (
            cell1_src.replace('Operation = "Status"', 'Operation = "Resume Job"').replace("Max_Batches = 0", "Max_Batches = 1")
            .replace("Batch_Size = 100", "Batch_Size = 600")
            .replace('Batch_Size_Limit = ""', 'Batch_Size_Limit = "200gb"')
            .replace('Config_Source = "Job file"', 'Config_Source = "Settings below"')
            .replace("Preserve_Sharing = True", "Preserve_Sharing = False")
            .replace('State_JSON = ""', f'State_JSON = {json.dumps(state_path)}')
            .replace("class _DriveAPIClient:", stub_cls + "\nclass _UnusedDriveAPIClient:")
        )
        exec(compile(c1_update_perm, "cell1_update.py", "exec"), dict(ns))
        st2 = ns["JsonMigrationState"](state_path)
        self.assertEqual(st2.get_job(jid)["options"]["batch_size"], 600)
        self.assertEqual(st2.get_job(jid)["options"]["batch_size_limit"], "200gb")
        b_final = st2.list_batches(jid)
        self.assertEqual([b["item_count"] for b in b_final], [100, 100, 100, 100, 100, 500])
        self.assertEqual([b["status"] for b in b_final], ["DONE"] * 6)
        self.assertEqual(st2.get_consistency_report(jid)["status"], "CONSISTENT_COMPLETE")

    def test_live_total_progress_and_post_batch_transfer_report(self) -> None:
        import io
        from contextlib import redirect_stdout

        nb_path = Path(__file__).resolve().parent.parent / "xfilemanager.ipynb"
        nb = json.loads(nb_path.read_text(encoding="utf-8"))
        cell0_src = "".join(nb["cells"][0]["source"])
        cell1_src = "".join(nb["cells"][1]["source"])
        cell8_src = "".join(nb["cells"][9]["source"])

        shared_start = cell0_src.index("# ---- Shared Migration Constants & Helpers")
        shared_end = cell0_src.index("# Assuming these helper functions/regexes exist in your environment")
        shared_defs = cell0_src[shared_start:shared_end].split("migration_job_state = None")[0]

        ast.parse(shared_defs)
        ast.parse(cell1_src)
        ast.parse(cell8_src)

        ns = {
            "os": os,
            "re": __import__("re"),
            "json": json,
            "hashlib": __import__("hashlib"),
            "mimetypes": __import__("mimetypes"),
            "subprocess": __import__("subprocess"),
            "tempfile": __import__("tempfile"),
            "datetime": __import__("datetime").datetime,
            "timezone": __import__("datetime").timezone,
            "colab_files": None,
            "Migration_JSON_Path": os.path.join(self.tmp.name, "prog_state.json"),
        }
        exec(compile(shared_defs, "cell0_shared.py", "exec"), ns)

        # 1) MigProgress.set_overall renders Total Job progress in plain-text mode
        prog = ns["MigProgress"](interval_sec=0.0)
        prog._use_html = False
        prog.set_overall(
            prior_items=500,
            job_total_items=2000,
            prior_bytes=1024 * 1024,
            job_total_bytes=4 * 1024 * 1024,
            batch_target_bytes=1024 * 1024,
            batch_num=2,
            total_batches=4,
            session_prior_bytes=512 * 1024,
            batch_pre_bytes=0,
        )
        buf = io.StringIO()
        with redirect_stdout(buf):
            prog.update("Drive Batch 2", items=250, total_bytes=512 * 1024, done=250, total=500, force=True)
        out_txt = buf.getvalue()
        self.assertIn("Total: 1.50 MB/4.00 MB (37.5%)", out_txt)
        self.assertIn("Rem: 2.50 MB", out_txt)
        self.assertIn("Items: 750/2,000", out_txt)
        self.assertIn("Session: 1.00 MB", out_txt)

        # 2) Build a 3-batch job (Batch 1 DONE, Batch 2 & 3 PLANNED) and run a single batch with Cell 1
        state_path = os.path.join(self.tmp.name, "live_prog_state.json")
        state = ns["JsonMigrationState"](state_path)
        all_items = [
            {
                "relative_path": f"dir/f_{i}.bin",
                "name": f"f_{i}.bin",
                "mime_type": "application/octet-stream",
                "source_id": f"s_{i}",
                "dest_id": f"d_{i}" if i < 2 else None,
                "size": 1000,
                "source_md5": "m1",
                "dest_md5": "m1" if i < 2 else None,
                "verified_method": "checksum" if i < 2 else None,
                "status": "VERIFIED" if i < 2 else "PENDING",
            }
            for i in range(6)
        ]
        baseline = ns["compute_job_baseline"](all_items, total_batches=3)
        with state.batch_transaction():
            jid = state.create_job(
                "1Src", "1Dst", "drive_api", "checksum",
                options={"verify_mode": "checksum", "batch_size": 2, "auto_split": True, "preserve_sharing": False, "baseline": baseline},
            )
            state.get_job(jid)["baseline"] = baseline
            for bnum in range(1, 4):
                bid = state.create_batch(jid, bnum, "drive_api", "checksum", "1Src", "1Dst", status="DONE" if bnum == 1 else "PLANNED")
                state.add_items(bid, all_items[(bnum - 1) * 2 : bnum * 2])

        class _FakeHandle:
            def __init__(self, html_str, box_sink):
                box_sink.append(html_str)
            def update(self, html_str):
                rendered_boxes.append(html_str)

        rendered_boxes = []

        class _HtmlMigProgress(ns["MigProgress"]):
            def __init__(self, interval_sec=2.0, enabled=True):
                super().__init__(interval_sec=0.0, enabled=enabled)
                self._use_html = True
                self._HTML = lambda s: s
                self._display = lambda s, display_id=True: _FakeHandle(s, rendered_boxes)

        ns_run = dict(ns)
        ns_run["MigProgress"] = _HtmlMigProgress
        ns_run["Migration_JSON_Path"] = state_path

        stub_cls = '''
class _DriveAPIClient:
    def __init__(self, creds_file=None):
        self._fcache = {}
    def ensure_folder(self, parent_id, name):
        return f"dir_{name}"
    def list_folder(self, fid, include_permissions=False):
        return []
    def copy_file(self, src_id, dst_parent_id, name):
        return {"id": f"d_{src_id}", "name": name, "mimeType": "application/octet-stream", "size": "1000", "md5Checksum": "m1", "parents": [dst_parent_id], "trashed": False}
'''
        c1_run_next = (
            cell1_src.replace('Operation = "Status"', 'Operation = "Resume Job"').replace("Max_Batches = 0", "Max_Batches = 1")
            .replace("Preserve_Sharing = True", "Preserve_Sharing = False")
            .replace('State_JSON = ""', f'State_JSON = {json.dumps(state_path)}')
            .replace("class _DriveAPIClient:", stub_cls + "\nclass _UnusedDriveAPIClient:")
        )
        ns_old = {k: v for k, v in ns_run.items() if k != "XFM_HELPERS_VERSION"}
        with self.assertRaises(RuntimeError):
            exec(compile(c1_run_next, "cell1_outdated_helpers.py", "exec"), ns_old)

        run_buf = io.StringIO()
        with redirect_stdout(run_buf):
            exec(compile(c1_run_next, "cell1_live_prog.py", "exec"), ns_run)

        run_out = run_buf.getvalue()
        self.assertTrue(len(rendered_boxes) >= 2)
        final_html = rendered_boxes[-1]
        self.assertIn("Batch #2/3:", final_html)
        self.assertIn("Total Job:", final_html)
        self.assertIn("3.91 KB / 5.86 KB (<b>66.67%</b>)", final_html)
        self.assertIn("Remaining: <b>1.95 KB</b>", final_html)
        self.assertIn("Items: <b>4 / 6</b>", final_html)
        self.assertIn("Session: <b>1.95 KB</b>", final_html)
        self.assertEqual(ns_run["_MIG_SESSION_BYTES"], 2000)
        self.assertIn("[Transfer Report] Batches: 2 / 3 done (1 remaining)", run_out)
        self.assertIn("[Transfer Report] Next batch: #3 / 3 (2 items, 1.95 KB)", run_out)
        self.assertIn("[Transfer Report] This run: 1.95 KB in 2 files", run_out)
        self.assertIn("[Transfer Report] Checks passed: MD5 4 (3.91 KB)", run_out)
        self.assertIn("[Transfer Report] Checks failed: 0", run_out)
        self.assertIn("[Transfer Report] Copied this session: 1.95 KB", run_out)


if __name__ == "__main__":
    unittest.main()
