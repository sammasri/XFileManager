"""End-to-end tests for Cell 1's Analyze Changes, Analyze and Resync, and Resync Changes."""

from __future__ import annotations

import gzip
import io
import json
import os
import re
import sys
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from pathlib import Path

NB_PATH = Path(__file__).resolve().parent.parent / "xfilemanager.ipynb"


class FakeResyncDrive:
    """In-memory Google Drive supporting copy, rename, move, trash, and .xfilemanager state."""

    store: dict[str, dict] = {}
    copy_error = None
    copy_hook = None
    list_folder_calls: list[str] = []
    copy_calls: list[tuple[str, str, str]] = []
    move_calls: list[tuple[str, str, str | None, str | None]] = []
    rename_calls: list[tuple[str, str]] = []
    trash_calls: list[str] = []
    _lock = threading.Lock()
    _seq = [0]

    @classmethod
    def reset(cls) -> None:
        cls.store = {}
        cls.copy_error = None
        cls.copy_hook = None
        cls.list_folder_calls = []
        cls.copy_calls = []
        cls.move_calls = []
        cls.rename_calls = []
        cls.trash_calls = []
        cls._seq = [0]

    @classmethod
    def add(
        cls,
        name: str,
        parent: str | None,
        mime: str = "application/octet-stream",
        size: int | None = None,
        md5: str | None = None,
        data: bytes | None = None,
        props: dict | None = None,
        fid: str | None = None,
        modified_time: str | None = None,
        trashed: bool = False,
    ) -> str:
        with cls._lock:
            cls._seq[0] += 1
            fid = fid or f"id{cls._seq[0]}"
            mtime = modified_time or f"2026-12-06T00:00:{cls._seq[0] % 60:02d}Z"
        cls.store[fid] = {
            "id": fid,
            "name": name,
            "mimeType": mime,
            "parents": [parent] if parent else [],
            "size": str(size) if size is not None else None,
            "md5Checksum": md5,
            "trashed": trashed,
            "data": data,
            "appProperties": dict(props or {}),
            "modifiedTime": mtime,
            "ownedByMe": True,
        }
        return fid

    def __init__(self, creds_file=None) -> None:
        self.throttle_cb = None
        self._fresh: set[str] = set()

    def _get_auth_email(self) -> str:
        return "me@example.com"

    def get_my_drive_root_id(self) -> str:
        return "MYDRIVE"

    def list_permissions(self, fid: str) -> list:
        return []

    def _meta(self, f: dict) -> dict:
        return {k: v for k, v in f.items() if k != "data" and v is not None}

    def _children(self, fid: str) -> list[dict]:
        return [f for f in self.store.values() if fid in f["parents"] and not f["trashed"]]

    def resolve_target_id(self, value: str) -> str:
        return value

    def list_folder(self, fid: str, include_permissions: bool = False) -> list[dict]:
        self.list_folder_calls.append(fid)
        return [self._meta(f) for f in self._children(fid)]

    def list_dest_entries(self, fid: str) -> list[dict]:
        return [self._meta(f) for f in self._children(fid)]

    def get_meta(self, fid: str, include_permissions: bool = False) -> dict:
        return self._meta(self.store[fid])

    def is_fresh_folder(self, fid: str) -> bool:
        return fid in self._fresh

    def create_folder(self, parent_id: str, name: str) -> str:
        fid = self.add(name, parent_id, mime="application/vnd.google-apps.folder")
        self._fresh.add(fid)
        return fid

    def ensure_folder(self, parent_id: str, name: str) -> str:
        for f in self._children(parent_id):
            if f["name"] == name and f["mimeType"] == "application/vnd.google-apps.folder":
                return f["id"]
        return self.create_folder(parent_id, name)

    def copy_file(self, src_id: str, dst_parent_id: str, name: str) -> dict:
        if FakeResyncDrive.copy_hook:
            FakeResyncDrive.copy_hook(name)
        if self.copy_error:
            raise RuntimeError(self.copy_error)
        src = self.store[src_id]
        FakeResyncDrive.copy_calls.append((src_id, dst_parent_id, name))
        fid = self.add(
            name,
            dst_parent_id,
            mime=src["mimeType"],
            size=int(src["size"]) if src["size"] is not None else None,
            md5=src["md5Checksum"],
            modified_time=src["modifiedTime"],
        )
        return self._meta(self.store[fid])

    def rename_file(self, file_id: str, new_name: str) -> dict:
        FakeResyncDrive.rename_calls.append((file_id, new_name))
        self.store[file_id]["name"] = new_name
        return self._meta(self.store[file_id])

    def move_file(
        self,
        file_id: str,
        new_parent_id: str,
        old_parent_id: str | None = None,
        new_name: str | None = None,
    ) -> dict:
        FakeResyncDrive.move_calls.append((file_id, new_parent_id, old_parent_id, new_name))
        f = self.store[file_id]
        f["parents"] = [new_parent_id]
        if new_name:
            f["name"] = new_name
        return self._meta(f)

    def trash_file(self, file_id: str) -> dict:
        FakeResyncDrive.trash_calls.append(file_id)
        self.store[file_id]["trashed"] = True
        return {"id": file_id, "trashed": True}

    def find_files(self, q: str, fields: str = "id,name") -> list[dict]:
        parent = re.search(r"'([^']+)' in parents", q).group(1)
        name = re.search(r"name = '([^']*)'", q)
        mime = re.search(r"mimeType = '([^']*)'", q)
        out = []
        for f in self._children(parent):
            if name and f["name"] != name.group(1):
                continue
            if mime and f["mimeType"] != mime.group(1):
                continue
            out.append(self._meta(f))
        return out

    def upload_bytes(
        self,
        parent_id: str,
        name: str,
        data: bytes,
        mime_type: str,
        file_id: str | None = None,
        app_properties: dict | None = None,
    ) -> dict:
        if file_id:
            self.store[file_id]["data"] = data
            self.store[file_id]["size"] = str(len(data))
            return {"id": file_id}
        fid = self.add(name, parent_id, mime=mime_type, size=len(data), data=data, props=app_properties)
        return {"id": fid}

    def download_bytes(self, file_id: str) -> bytes:
        return self.store[file_id]["data"]


class Cell1ResyncTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        FakeResyncDrive.reset()
        nb = json.loads(NB_PATH.read_text(encoding="utf-8"))
        cell0 = "".join(nb["cells"][0]["source"])
        self.cell1 = "".join(nb["cells"][1]["source"])
        start = cell0.index("# ---- Shared Migration Constants & Helpers")
        end = cell0.index("# Assuming these helper functions/regexes exist in your environment")
        shared = cell0[start:end].split("migration_job_state = None")[0]
        self.ns = {
            "os": os,
            "re": re,
            "sys": sys,
            "json": json,
            "hashlib": __import__("hashlib"),
            "mimetypes": __import__("mimetypes"),
            "subprocess": __import__("subprocess"),
            "tempfile": tempfile,
            "datetime": __import__("datetime").datetime,
            "timezone": __import__("datetime").timezone,
            "colab_files": None,
            "drive": None,
            "_FakeDriveBase": FakeResyncDrive,
        }
        exec(compile(shared, "cell0_shared.py", "exec"), self.ns)
        self.state_path = os.path.join(self.tmp.name, "migration_state.json")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _run(
        self,
        operation: str,
        source: str = "SRC",
        destination: str = "DST",
        transfer_method: str = "SourceDir Content -> Dest/",
        extra: dict[str, str] | None = None,
        dry_run: bool = False,
        max_batches: int = 0,
    ) -> tuple[dict, str]:
        src = (
            self.cell1.replace('Operation = "Status"', f'Operation = "{operation}"')
            .replace('Source = ""', f"Source = {json.dumps(source)}")
            .replace('Destination = ""', f"Destination = {json.dumps(destination)}")
            .replace('Transfer_Method = "SourceDir -> Dest/"', f'Transfer_Method = "{transfer_method}"')
            .replace("Preserve_Sharing = True", "Preserve_Sharing = False")
            .replace("Dry_Run = False", f"Dry_Run = {dry_run}")
            .replace("Max_Batches = 0", f"Max_Batches = {max_batches}")
            .replace("Copy_Workers = 20", "Copy_Workers = 4")
            .replace('State_JSON = ""', f"State_JSON = {json.dumps(self.state_path)}")
            .replace(
                "class _DriveAPIClient:",
                "class _DriveAPIClient(_FakeDriveBase):\n    pass\n\nclass _UnusedDriveAPIClient:",
            )
        )
        for old, new in (extra or {}).items():
            src = src.replace(old, new)
        ns = dict(self.ns)
        buf = io.StringIO()
        with redirect_stdout(buf):
            exec(compile(src, f"cell1_{operation}.py", "exec"), ns)
        return ns, buf.getvalue()

    def _dest_map(self, root: str = "DST") -> dict[str, dict]:
        out: dict[str, dict] = {}

        def walk(fid: str, prefix: str) -> None:
            for f in FakeResyncDrive.store.values():
                if f["trashed"] or fid not in f["parents"]:
                    continue
                if f["name"] == ".xfilemanager":
                    continue
                rel = f"{prefix}/{f['name']}" if prefix else f["name"]
                if f["mimeType"] == "application/vnd.google-apps.folder":
                    walk(f["id"], rel)
                else:
                    out[rel] = f

        walk(root, "")
        return out

    def _hidden_files(self, dest: str = "DST") -> dict[str, dict]:
        folders = [
            f for f in FakeResyncDrive.store.values()
            if f["name"] == ".xfilemanager" and dest in f["parents"] and not f["trashed"]
        ]
        self.assertEqual(len(folders), 1)
        return {
            f["name"]: f for f in FakeResyncDrive.store.values()
            if folders[0]["id"] in f["parents"] and not f["trashed"]
        }

    def _setup_completed_job(self, transfer_method: str = "SourceDir Content -> Dest/") -> dict[str, str]:
        FakeResyncDrive.add("MySource", None, mime="application/vnd.google-apps.folder", fid="SRC")
        FakeResyncDrive.add("MyDest", None, mime="application/vnd.google-apps.folder", fid="DST")
        sub = FakeResyncDrive.add("Sub", "SRC", mime="application/vnd.google-apps.folder", fid="SRC_SUB")
        ids = {
            "unchanged": FakeResyncDrive.add("keep.bin", "SRC", size=100, md5="md5_keep"),
            "src_upd": FakeResyncDrive.add("upd.bin", "SRC", size=200, md5="md5_upd_v0"),
            "conflict": FakeResyncDrive.add("both.txt", "SRC", size=300, md5="md5_both_v0"),
            "dst_only": FakeResyncDrive.add("dest_edit.txt", "SRC", size=400, md5="md5_dest_v0"),
            "to_move": FakeResyncDrive.add("clip.mp4", sub, size=5000, md5="md5_clip"),
            "gdoc": FakeResyncDrive.add(
                "Notes", "SRC", mime="application/vnd.google-apps.document", modified_time="2026-12-06T01:00:00Z"
            ),
        }
        self._run("Plan and Start", transfer_method=transfer_method)
        FakeResyncDrive.copy_calls.clear()
        FakeResyncDrive.move_calls.clear()
        FakeResyncDrive.rename_calls.clear()
        FakeResyncDrive.trash_calls.clear()
        FakeResyncDrive.list_folder_calls.clear()
        return ids

    def test_incomplete_job_is_rejected_for_resync_actions(self) -> None:
        FakeResyncDrive.add("MySource", None, mime="application/vnd.google-apps.folder", fid="SRC")
        FakeResyncDrive.add("MyDest", None, mime="application/vnd.google-apps.folder", fid="DST")
        FakeResyncDrive.add("a.bin", "SRC", size=10, md5="m1")
        self._run("Plan")  # Planned only, not completed!
        for op in ("Analyze Changes", "Analyze and Resync", "Resync Changes"):
            with self.assertRaises(ValueError) as ctx:
                self._run(op)
            self.assertIn("not completed", str(ctx.exception))

    def test_analyze_saves_sync_state_and_resync_executes_without_recrawling(self) -> None:
        ids = self._setup_completed_job()
        dmap_before = self._dest_map()

        # Mutate Source & Destination after initial job completed:
        # 1. Added new file on Source
        FakeResyncDrive.add("brand_new.bin", "SRC", size=777, md5="md5_new")
        # 2. Updated on Source only (A_ONLY_MODIFIED)
        FakeResyncDrive.store[ids["src_upd"]]["md5Checksum"] = "md5_upd_v1"
        FakeResyncDrive.store[ids["src_upd"]]["size"] = "250"
        # 3. Conflict: edited on BOTH Source & Destination (BOTH_MODIFIED)
        FakeResyncDrive.store[ids["conflict"]]["md5Checksum"] = "md5_both_src_v1"
        FakeResyncDrive.store[dmap_before["both.txt"]["id"]]["md5Checksum"] = "md5_both_dst_v1"
        # 4. Edited on Destination ONLY (B_ONLY_MODIFIED)
        FakeResyncDrive.store[dmap_before["dest_edit.txt"]["id"]]["md5Checksum"] = "md5_dest_edited"
        # 5. Moved & renamed on Source (Sub/clip.mp4 -> Videos/final_clip.mp4)
        vids = FakeResyncDrive.add("Videos", "SRC", mime="application/vnd.google-apps.folder")
        FakeResyncDrive.store[ids["to_move"]]["parents"] = [vids]
        FakeResyncDrive.store[ids["to_move"]]["name"] = "final_clip.mp4"
        # 6. Extra file added on Destination (must NOT be deleted!)
        FakeResyncDrive.add("local_extra.txt", "DST", size=99, md5="md5_extra")
        # 7. Native Google Doc updated on Source only
        FakeResyncDrive.store[ids["gdoc"]]["modifiedTime"] = "2026-12-20T12:00:00Z"

        # Step 1: Analyze Changes (must NOT mutate Drive, MUST save sync_state beside job_state!)
        _, out_an = self._run("Analyze Changes")
        self.assertEqual(FakeResyncDrive.copy_calls, [])
        self.assertEqual(FakeResyncDrive.move_calls, [])
        self.assertEqual(FakeResyncDrive.rename_calls, [])
        self.assertEqual(FakeResyncDrive.trash_calls, [])
        self.assertIn("Analyze Changes", out_an)

        hidden = self._hidden_files()
        sync_names = [n for n in hidden if n.startswith("sync_state_") and n.endswith(".json.gz")]
        self.assertEqual(len(sync_names), 1)
        saved_sync = json.loads(gzip.decompress(hidden[sync_names[0]]["data"]).decode("utf-8"))
        self.assertEqual(saved_sync["status"], "ANALYZED")

        # Also check local sync_state file next to migration_state.json
        local_sync_files = [f for f in os.listdir(self.tmp.name) if f.startswith("sync_state_")]
        self.assertEqual(len(local_sync_files), 1)

        # Clear crawl call tracker to verify Resync Changes does NOT re-crawl Source!
        FakeResyncDrive.list_folder_calls.clear()

        # Step 2: Resync Changes (executes directly from saved sync_state!)
        _, out_rs = self._run("Resync Changes")
        self.assertEqual(FakeResyncDrive.list_folder_calls, [])
        self.assertIn("Resync Changes", out_rs)

        dmap_after = self._dest_map()
        # 1. Added file copied
        self.assertEqual(dmap_after["brand_new.bin"]["md5Checksum"], "md5_new")
        # 2. A_ONLY_MODIFIED updated cleanly (old dest trashed, single new file at upd.bin)
        self.assertEqual(dmap_after["upd.bin"]["md5Checksum"], "md5_upd_v1")
        self.assertIn(dmap_before["upd.bin"]["id"], FakeResyncDrive.trash_calls)
        # 3. BOTH_MODIFIED default keeps BOTH versions (destination renamed, source copied to both.txt!)
        self.assertEqual(dmap_after["both.txt"]["md5Checksum"], "md5_both_src_v1")
        conflict_copies = [k for k in dmap_after if k.startswith("both.conflict-B-") and k.endswith(".txt")]
        self.assertEqual(len(conflict_copies), 1)
        self.assertEqual(dmap_after[conflict_copies[0]]["md5Checksum"], "md5_both_dst_v1")
        # 4. B_ONLY_MODIFIED default keeps Destination edit untouched!
        self.assertEqual(dmap_after["dest_edit.txt"]["md5Checksum"], "md5_dest_edited")
        # 5. Identical moved file was MOVED server-side (same Drive ID, NOT copied!)
        self.assertIn("Videos/final_clip.mp4", dmap_after)
        self.assertNotIn("Sub/clip.mp4", dmap_after)
        self.assertEqual(dmap_after["Videos/final_clip.mp4"]["id"], dmap_before["Sub/clip.mp4"]["id"])
        self.assertNotIn(ids["to_move"], [c[0] for c in FakeResyncDrive.copy_calls])
        # 6. Extra file on Destination untouched
        self.assertIn("local_extra.txt", dmap_after)
        # 7. Native Google Doc updated
        self.assertEqual(dmap_after["Notes"]["modifiedTime"], "2026-12-20T12:00:00Z")

        # Verify sync_state marked COMPLETED and baseline updated
        saved_after = json.loads(gzip.decompress(self._hidden_files()[sync_names[0]]["data"]).decode("utf-8"))
        self.assertEqual(saved_after["status"], "COMPLETED")
        self.assertEqual(saved_after["baseline"]["entries"]["upd.bin"]["checksum"], "md5_upd_v1")
        self.assertEqual(saved_after["baseline"]["entries"]["brand_new.bin"]["checksum"], "md5_new")

    def test_analyze_and_resync_and_custom_conflict_options(self) -> None:
        ids = self._setup_completed_job()
        dmap = self._dest_map()
        # Edit both.txt on both sides, and edit dest_edit.txt on Dest only
        FakeResyncDrive.store[ids["conflict"]]["md5Checksum"] = "md5_both_src"
        FakeResyncDrive.store[dmap["both.txt"]["id"]]["md5Checksum"] = "md5_both_dst"
        FakeResyncDrive.store[dmap["dest_edit.txt"]["id"]]["md5Checksum"] = "md5_dest_mod"

        self._run(
            "Analyze and Resync",
            extra={
                'Resync_Both_Modified = "Keep both (rename destination, copy source)"': 'Resync_Both_Modified = "Overwrite destination with source"',
                'Resync_Dest_Only_Modified = "Keep destination untouched"': 'Resync_Dest_Only_Modified = "Keep both (rename destination, copy source)"',
            },
        )
        dmap2 = self._dest_map()
        # Overwrite destination with source -> no conflict copy for both.txt
        self.assertEqual(dmap2["both.txt"]["md5Checksum"], "md5_both_src")
        self.assertEqual([k for k in dmap2 if "both.conflict" in k], [])
        # Keep both for dest_edit.txt -> canonical restored to source, dest edit renamed!
        self.assertEqual(dmap2["dest_edit.txt"]["md5Checksum"], "md5_dest_v0")
        b_edits = [k for k in dmap2 if k.startswith("dest_edit.b-edited-") and k.endswith(".txt")]
        self.assertEqual(len(b_edits), 1)
        self.assertEqual(dmap2[b_edits[0]]["md5Checksum"], "md5_dest_mod")

    def test_source_dir_subtree_scoping_never_snatches_unrelated_sibling_folder(self) -> None:
        self._setup_completed_job(transfer_method="SourceDir -> Dest/")
        # Create an unrelated sibling folder in DST holding a file with the SAME MD5 as a new file in SRC
        sibling = FakeResyncDrive.add("OtherProject", "DST", mime="application/vnd.google-apps.folder")
        sib_file = FakeResyncDrive.add("precious.bin", sibling, size=999, md5="md5_shared_twin")
        FakeResyncDrive.add("new_in_src.bin", "SRC", size=999, md5="md5_shared_twin")

        self._run("Analyze and Resync", transfer_method="SourceDir -> Dest/")
        dmap = self._dest_map()
        # Sibling project's file MUST remain untouched in OtherProject/!
        self.assertIn("OtherProject/precious.bin", dmap)
        self.assertEqual(dmap["OtherProject/precious.bin"]["id"], sib_file)
        # New file was copied into MySource/new_in_src.bin (NOT moved out of OtherProject!)
        self.assertIn("MySource/new_in_src.bin", dmap)
        self.assertNotEqual(dmap["MySource/new_in_src.bin"]["id"], sib_file)

    def test_resync_without_prior_sync_state_errors_cleanly_and_quota_resume_works(self) -> None:
        self._setup_completed_job()
        with self.assertRaises(ValueError) as ctx:
            self._run("Resync Changes")
        self.assertIn("Analyze Changes", str(ctx.exception))

        # Add 2 new files; fail second with storageQuotaExceeded, then resume with Resync Changes!
        FakeResyncDrive.add("first.bin", "SRC", size=50, md5="m_first")
        FakeResyncDrive.add("second.bin", "SRC", size=60, md5="m_second")
        self._run("Analyze Changes")

        def _quota_on_second(name: str) -> None:
            if name == "second.bin":
                raise RuntimeError("storageQuotaExceeded")

        FakeResyncDrive.copy_hook = _quota_on_second
        self._run("Resync Changes")
        FakeResyncDrive.copy_hook = None

        dmap_mid = self._dest_map()
        self.assertIn("first.bin", dmap_mid)
        self.assertNotIn("second.bin", dmap_mid)

        # Resume Resync Changes: should copy ONLY second.bin!
        FakeResyncDrive.copy_calls.clear()
        self._run("Resync Changes")
        self.assertEqual([c[2] for c in FakeResyncDrive.copy_calls], ["second.bin"])
        self.assertIn("second.bin", self._dest_map())

    def test_second_round_resync_uses_saved_sync_state_baseline(self) -> None:
        self._setup_completed_job()
        # Round 1: add a brand-new file and resync
        new_src_id = FakeResyncDrive.add("round1.txt", "SRC", size=100, md5="md5_r1_v0")
        self._run("Analyze and Resync")
        dmap1 = self._dest_map()
        self.assertEqual(dmap1["round1.txt"]["md5Checksum"], "md5_r1_v0")

        # Round 2: edit round1.txt on Destination ONLY -> should be recognized as B_ONLY_MODIFIED
        # via prior_sync_state baseline (NOT initial collision!) and kept untouched by default!
        FakeResyncDrive.store[dmap1["round1.txt"]["id"]]["md5Checksum"] = "md5_r1_dest_edit"
        _, out2 = self._run("Analyze and Resync")
        self.assertIn("Baseline: prior_sync_state", out2)
        self.assertIn("dest_only_modified=1", out2)
        dmap2 = self._dest_map()
        self.assertEqual(dmap2["round1.txt"]["md5Checksum"], "md5_r1_dest_edit")
        self.assertEqual([k for k in dmap2 if "round1.conflict" in k], [])

        # Round 3: edit round1.txt on Source as well (without changing Dest) -> BOTH_MODIFIED!
        FakeResyncDrive.store[new_src_id]["md5Checksum"] = "md5_r1_src_edit"
        _, out3 = self._run("Analyze and Resync")
        self.assertIn("both_modified_conflicts=1", out3)
        dmap3 = self._dest_map()
        self.assertEqual(dmap3["round1.txt"]["md5Checksum"], "md5_r1_src_edit")
        self.assertEqual(len([k for k in dmap3 if k.startswith("round1.conflict-B-")]), 1)

    def test_sync_engine_github_download_loader_fallback(self) -> None:
        from unittest import mock

        se_src = (Path(__file__).resolve().parent.parent / "migration" / "sync_engine.py").read_bytes()

        class _FakeResp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return se_src

        # Extract and test _load_sync_engine_module with local import blocked
        self._setup_completed_job()
        ns, _ = self._run("Status")
        loader = ns["_load_sync_engine_module"]
        ns.pop("_XFM_SYNC_ENGINE_MOD", None)
        loader.__globals__.pop("_XFM_SYNC_ENGINE_MOD", None)

        real_import = __import__

        def _block_local_se(name, *args, **kwargs):
            if name == "migration" or name == "migration.sync_engine":
                raise ImportError("blocked for remote download test")
            return real_import(name, *args, **kwargs)

        with mock.patch("builtins.__import__", side_effect=_block_local_se):
            with mock.patch("urllib.request.urlopen", return_value=_FakeResp()) as m_open:
                mod = loader()
                self.assertTrue(hasattr(mod, "SyncSession"))
                self.assertEqual(m_open.call_count, 1)
                # Second call hits globals cache -> no extra HTTP fetch!
                mod2 = loader()
                self.assertIs(mod, mod2)
                self.assertEqual(m_open.call_count, 1)

    def test_dest_moved_report_do_nothing_and_source_moved_edit_action_without_recrawl(self) -> None:
        ids = self._setup_completed_job()
        dmap_before = self._dest_map()

        # 1) Move keep.bin inside DESTINATION (keep.bin -> DestArchive/keep_moved.bin), keep on Source!
        d_arch = FakeResyncDrive.add("DestArchive", "DST", mime="application/vnd.google-apps.folder")
        dst_keep_id = dmap_before["keep.bin"]["id"]
        FakeResyncDrive.store[dst_keep_id]["parents"] = [d_arch]
        FakeResyncDrive.store[dst_keep_id]["name"] = "keep_moved.bin"

        # 2) Move Sub/clip.mp4 inside SOURCE (Sub/clip.mp4 -> NewSrc/clip_v2.mp4)
        s_new = FakeResyncDrive.add("NewSrc", "SRC", mime="application/vnd.google-apps.folder")
        FakeResyncDrive.store[ids["to_move"]]["parents"] = [s_new]
        FakeResyncDrive.store[ids["to_move"]]["name"] = "clip_v2.mp4"

        # Run Analyze Changes with defaults:
        #   - Resync_Dest_Moved_Files = "Report moved file in destination and do nothing"
        #   - Resync_Source_Moved_Files = "Move in destination to match source"
        _, out_an = self._run("Analyze Changes")
        self.assertIn("source_moved=1, dest_moved=1", out_an)
        self.assertIn("[Moved in Destination] keep.bin -> DestArchive/keep_moved.bin", out_an)
        self.assertIn("[Moved in Source] Sub/clip.mp4 -> NewSrc/clip_v2.mp4", out_an)

        # Now user EDITS Resync_Source_Moved_Files to "Report moved file in source and do nothing"
        # and runs Resync Changes -> should re-plan from saved sync_state WITHOUT re-crawling Source,
        # and perform ZERO moves and ZERO copies for both files!
        FakeResyncDrive.list_folder_calls.clear()
        _, out_rs = self._run(
            "Resync Changes",
            extra={
                'Resync_Source_Moved_Files = "Move in destination to match source"': 'Resync_Source_Moved_Files = "Report moved file in source and do nothing"',
            },
        )
        self.assertEqual(FakeResyncDrive.list_folder_calls, [])
        self.assertIn("re-building plan from saved sync_state without re-crawling", out_rs)
        self.assertEqual(FakeResyncDrive.copy_calls, [])
        self.assertEqual(FakeResyncDrive.move_calls, [])
        dmap_after = self._dest_map()
        # Both files stayed untouched at their existing Destination locations!
        self.assertIn("DestArchive/keep_moved.bin", dmap_after)
        self.assertNotIn("keep.bin", dmap_after)
        self.assertIn("Sub/clip.mp4", dmap_after)
        self.assertNotIn("NewSrc/clip_v2.mp4", dmap_after)

    def test_ask_every_time_widget_and_save_changes_pdf_toggle(self) -> None:
        import importlib.util

        ids = self._setup_completed_job()
        dmap_before = self._dest_map()

        # Conflict on both.txt + Source move on Sub/clip.mp4
        FakeResyncDrive.store[ids["conflict"]]["md5Checksum"] = "md5_src_c2"
        FakeResyncDrive.store[dmap_before["both.txt"]["id"]]["md5Checksum"] = "md5_dst_c2"
        s_new = FakeResyncDrive.add("MovedDir", "SRC", mime="application/vnd.google-apps.folder")
        FakeResyncDrive.store[ids["to_move"]]["parents"] = [s_new]
        FakeResyncDrive.store[ids["to_move"]]["name"] = "moved_clip.mp4"

        has_pdf_libs = all(
            importlib.util.find_spec(m) for m in ("reportlab", "arabic_reshaper", "bidi")
        )

        # Hook interactive widget prompt to simulate user selecting per-file actions + English PDF
        asked_capture = []
        pdf_builds = []

        hook_code = """
_orig_build_changes_pdf = _xfm_build_changes_pdf
def _hooked_build_changes_pdf(job, sync_payload, language="English", out_path="", json_path="", limit=200, fonts=None):
    _TEST_PDF_BUILDS.append({"language": language, "out_path": out_path})
    if _TEST_HAS_PDF_LIBS:
        return _orig_build_changes_pdf(job, sync_payload, language=language, out_path=out_path, json_path=json_path, limit=limit, fonts=fonts)
    with open(out_path, "wb") as _pf:
        _pf.write(b"%PDF-changes-fake")
    return out_path
_xfm_build_changes_pdf = _hooked_build_changes_pdf

def _hooked_ask_decisions(ask_items, save_pdf, submit_label, on_submit):
    _TEST_ASKED.append((ask_items, save_pdf, submit_label))
    # Choose 'keep_dest_only' for both.txt and 'move' for MovedDir/moved_clip.mp4, and default 'English' PDF!
    on_submit({"both.txt": "keep_dest_only", "MovedDir/moved_clip.mp4": "move"}, "English")
    return "widget_ok"
_xfm_ask_resync_decisions = _hooked_ask_decisions
"""
        self.ns["_TEST_ASKED"] = asked_capture
        self.ns["_TEST_PDF_BUILDS"] = pdf_builds
        self.ns["_TEST_HAS_PDF_LIBS"] = has_pdf_libs
        try:
            _, out = self._run(
                "Analyze and Resync",
                extra={
                    'Resync_Both_Modified = "Keep both (rename destination, copy source)"': 'Resync_Both_Modified = "Ask every time"',
                    'Resync_Source_Moved_Files = "Move in destination to match source"': 'Resync_Source_Moved_Files = "Ask every time"',
                    "Save_Changes_PDF = False": "Save_Changes_PDF = True",
                    'if Operation == "Plan":': hook_code + '\nif Operation == "Plan":',
                },
            )
        finally:
            self.ns.pop("_TEST_ASKED", None)
            self.ns.pop("_TEST_PDF_BUILDS", None)
            self.ns.pop("_TEST_HAS_PDF_LIBS", None)

        # Widget received both items + Save_Changes_PDF=True
        self.assertEqual(len(asked_capture), 1)
        items_asked, save_pdf_flag, btn_lbl = asked_capture[0]
        self.assertTrue(save_pdf_flag)
        self.assertEqual(btn_lbl, "Apply Choices & Resync")
        self.assertEqual({it["key"] for it in items_asked}, {"both.txt", "MovedDir/moved_clip.mp4"})

        # Verify user's per-file choices were executed!
        dmap_after = self._dest_map()
        # 'keep_dest_only' kept Destination's md5_dst_c2 without renaming or overwriting!
        self.assertEqual(dmap_after["both.txt"]["md5Checksum"], "md5_dst_c2")
        self.assertEqual([k for k in dmap_after if "both.conflict" in k], [])
        # 'move' moved Sub/clip.mp4 -> MovedDir/moved_clip.mp4 server-side!
        self.assertIn("MovedDir/moved_clip.mp4", dmap_after)
        self.assertNotIn("Sub/clip.mp4", dmap_after)

        # Verify Changes PDF was created in English, uploaded to .xfilemanager, and download link printed!
        self.assertEqual(len(pdf_builds), 1)
        self.assertEqual(pdf_builds[0]["language"], "English")
        pdf_out = pdf_builds[0]["out_path"]
        self.assertTrue(pdf_out.endswith("_en.pdf"))
        self.assertTrue(os.path.isfile(pdf_out))
        with open(pdf_out, "rb") as pf:
            self.assertEqual(pf.read(5), b"%PDF-")
        self.assertIn("Download Comparison PDF Report", out)
        self.assertIn("comparison_report_", os.path.basename(pdf_out))
        hidden = self._hidden_files()
        self.assertIn(os.path.basename(pdf_out), hidden)
        self.assertEqual(hidden[os.path.basename(pdf_out)]["mimeType"], "application/pdf")

    def test_changes_pdf_bilingual_strings_and_default_english_headless(self) -> None:
        self._setup_completed_job()
        FakeResyncDrive.add("added_for_pdf.bin", "SRC", size=123, md5="m_pdf_add")
        hook_code = """
def _fake_en_pdf(job, sp, language="English", out_path="", json_path="", limit=200, fonts=None):
    with open(out_path, "wb") as _f:
        _f.write(b"%PDF-en")
    return out_path
_xfm_build_changes_pdf = _fake_en_pdf
"""
        ns, out = self._run(
            "Analyze Changes",
            extra={
                "Save_Changes_PDF = False": "Save_Changes_PDF = True",
                'if Operation == "Plan":': hook_code + '\nif Operation == "Plan":',
            },
        )
        for k, pair in ns["_XFM_CHANGES_PDF_STRINGS"].items():
            self.assertEqual(len(pair), 2, k)
            self.assertTrue(all(pair), k)
        # Headless fallback defaults to English (_en.pdf)
        self.assertIn("_en.pdf", out)
        self.assertIn("Download Comparison PDF Report", out)

    def test_resolve_drive_endpoints_preserves_swm_inline_filters(self) -> None:
        ns, _ = self._run("Status")
        raw = "swm:d:sharedby<alice@example.com>:-<تقييم أول اسبوع من ديسمبر, أرشيف المنصة_البث التجريبي>"
        ns["Destination"] = "/content/drive/Shareddrives/Monitoring"
        fake = FakeResyncDrive()
        fake.resolve_target_id = lambda p: "0AHJ8IB6awItrUk9PVA"
        ns["_get_run_client"] = lambda creds=None: fake
        src_out, dst_out, _ = ns["_resolve_drive_endpoints"](raw, "/content/drive/Shareddrives/Monitoring")
        self.assertIn("sharedby<alice@example.com>", src_out)
        self.assertIn("تقييم أول اسبوع من ديسمبر", src_out)
        self.assertEqual(dst_out, "0AHJ8IB6awItrUk9PVA")

    def test_non_matching_folders_compare_identical_items_and_reveal_parsed_input(self) -> None:
        # Source has 2 folders [SrcA, SrcB]; Destination has 2 totally different folders [DstX, DstY].
        s_root = FakeResyncDrive.add("SrcRoot", None, mime="application/vnd.google-apps.folder", fid="S_ROOT")
        s_a = FakeResyncDrive.add("SrcA", s_root, mime="application/vnd.google-apps.folder")
        s_b = FakeResyncDrive.add("SrcB", s_root, mime="application/vnd.google-apps.folder")
        FakeResyncDrive.add("shared_doc.pdf", s_a, size=500, md5="m_identical_1")
        FakeResyncDrive.add("only_src.bin", s_b, size=200, md5="m_only_s")

        d_root = FakeResyncDrive.add("DstRoot", None, mime="application/vnd.google-apps.folder", fid="D_ROOT")
        d_x = FakeResyncDrive.add("DstX", d_root, mime="application/vnd.google-apps.folder")
        d_y = FakeResyncDrive.add("DstY", d_root, mime="application/vnd.google-apps.folder")
        FakeResyncDrive.add("renamed_copy.pdf", d_x, size=500, md5="m_identical_1")
        FakeResyncDrive.add("only_dst.bin", d_y, size=300, md5="m_only_d")

        # Test via Analyze Changes with SourceDir -> Dest/ (where previously DstX/DstY were dropped!)
        ns, out = self._run(
            "Analyze Changes",
            source="S_ROOT",
            destination="D_ROOT",
            extra={
                'Transfer_Method = "SourceDir Content -> Dest/"': 'Transfer_Method = "SourceDir -> Dest/"',
            },
        )
        self.assertIn("Comparison Report", out)
        self.assertIn("No matching folder names", out)
        self.assertIn("SrcRoot", out)
        self.assertIn("DstX", out)
        self.assertIn("DstY", out)
        # Verify the identical file was discovered as a cross-location match!
        self.assertIn("renamed_copy.pdf", out)
        self.assertIn("shared_doc.pdf", out)
        self.assertEqual(ns["_spayload"]["comparison_info"]["comparison_mode"], "identical_only_diff_paths")
        self.assertTrue(ns["_spayload"]["comparison_info"]["scope_fallback_full_dest"])

    def test_empty_source_reports_empty_source_not_completed(self) -> None:
        FakeResyncDrive.add("EmptySrc", None, mime="application/vnd.google-apps.folder", fid="EMPTY_S")
        FakeResyncDrive.add("SomeDst", None, mime="application/vnd.google-apps.folder", fid="SOME_D")
        ns, out = self._run("Analyze Changes", source="EMPTY_S", destination="SOME_D")
        self.assertEqual(ns["_spayload"]["status"], "EMPTY_SOURCE")
        self.assertNotEqual(ns["_spayload"]["status"], "COMPLETED")
        self.assertIn("No files or folders matched the parsed Source input/filters", out)
        self.assertEqual(ns["_XFM_CHANGES_PDF_STRINGS"]["title"][0], "Comparison Report")

    def test_cell0_install_pdf_requirements_flag_and_helper(self) -> None:
        nb = json.loads(NB_PATH.read_text(encoding="utf-8"))
        cell0 = "".join(nb["cells"][0]["source"])
        self.assertIn("Install_PDF_Requirements = True", cell0)
        self.assertIn("def xfm_install_pdf_requirements(", cell0)
        self.assertIn("xfm_install_pdf_requirements()", cell0)

    def test_from_scratch_analysis_and_resync_all_three_unregistered_cases(self) -> None:
        # Case 1: Brand-new Source & Destination with NO prior transfer job at all!
        FakeResyncDrive.add("ScratchSrc", None, mime="application/vnd.google-apps.folder", fid="S_A")
        FakeResyncDrive.add("ScratchDst", None, mime="application/vnd.google-apps.folder", fid="D_A")
        FakeResyncDrive.add("same.bin", "S_A", size=100, md5="m_same")
        FakeResyncDrive.add("same.bin", "D_A", size=100, md5="m_same")
        FakeResyncDrive.add("added.bin", "S_A", size=200, md5="m_add")
        FakeResyncDrive.add("collide.txt", "S_A", size=300, md5="m_col_src")
        FakeResyncDrive.add("collide.txt", "D_A", size=350, md5="m_col_dst")
        s_sub = FakeResyncDrive.add("Organized", "S_A", mime="application/vnd.google-apps.folder")
        FakeResyncDrive.add("twin.mp4", s_sub, size=900, md5="m_twin")
        FakeResyncDrive.add("old_twin.mp4", "D_A", size=900, md5="m_twin")

        _, out1 = self._run("Analyze Changes", source="S_A", destination="D_A")
        self.assertIn("running analysis from scratch", out1)
        self.assertIn("Baseline: from_scratch", out1)

        FakeResyncDrive.list_folder_calls.clear()
        self._run("Resync Changes", source="S_A", destination="D_A")
        self.assertEqual(FakeResyncDrive.list_folder_calls, [])
        dmap1 = self._dest_map("D_A")
        self.assertEqual(dmap1["same.bin"]["md5Checksum"], "m_same")
        self.assertEqual(dmap1["added.bin"]["md5Checksum"], "m_add")
        # Collision without baseline kept BOTH versions safely!
        self.assertEqual(dmap1["collide.txt"]["md5Checksum"], "m_col_src")
        self.assertEqual(len([k for k in dmap1 if k.startswith("collide.conflict-B-")]), 1)
        # Cross-location identical twin moved into Organized/twin.mp4!
        self.assertIn("Organized/twin.mp4", dmap1)
        self.assertNotIn("old_twin.mp4", dmap1)

        # Case 2 & Case 3: Establish a registered completed job (SRC -> DST) so it sits BOTH
        # in local migration_state.json memory AND inside DST/.xfilemanager/job_state_*.json.gz!
        self._setup_completed_job()
        old_hidden = dict(self._hidden_files("DST"))
        old_job_states = [n for n in old_hidden if n.startswith("job_state_")]
        self.assertEqual(len(old_job_states), 1)

        # Case 2: Memory has (SRC -> DST), user passes completely different (S_B -> D_B)
        FakeResyncDrive.add("OtherSrc", None, mime="application/vnd.google-apps.folder", fid="S_B")
        FakeResyncDrive.add("OtherDst", None, mime="application/vnd.google-apps.folder", fid="D_B")
        FakeResyncDrive.add("fresh_b.txt", "S_B", size=42, md5="m_fb")
        _, out2 = self._run("Analyze and Resync", source="S_B", destination="D_B")
        self.assertIn("running analysis from scratch", out2)
        self.assertEqual(self._dest_map("D_B")["fresh_b.txt"]["md5Checksum"], "m_fb")

        # Case 3: Destination DST has transfer job data from SRC, but user passes NEW_SRC -> DST!
        FakeResyncDrive.add("NewSourceForSameDest", None, mime="application/vnd.google-apps.folder", fid="NEW_SRC")
        FakeResyncDrive.add("from_new_src.bin", "NEW_SRC", size=555, md5="m_new_src")
        _, out3 = self._run("Analyze and Resync", source="NEW_SRC", destination="DST")
        self.assertIn("running analysis from scratch", out3)
        dmap_dst = self._dest_map("DST")
        self.assertEqual(dmap_dst["from_new_src.bin"]["md5Checksum"], "m_new_src")
        # Previous transfer job's job_state file in DST/.xfilemanager is still preserved intact!
        self.assertIn(old_job_states[0], self._hidden_files("DST"))


if __name__ == "__main__":
    unittest.main()
