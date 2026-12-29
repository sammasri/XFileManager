import gzip
import io
import json
import os
import re
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from pathlib import Path

NB_PATH = Path(__file__).resolve().parent.parent / "xfilemanager.ipynb"


class FakeDrive:
    """In-memory Drive shared by every client instance a cell creates."""

    store = {}
    copy_error = None
    copy_hook = None
    dest_list_calls = []
    _lock = threading.Lock()
    _seq = [0]

    @classmethod
    def reset(cls):
        cls.store = {}
        cls.copy_error = None
        cls.copy_hook = None
        cls.dest_list_calls = []
        cls._seq = [0]

    @classmethod
    def add(cls, name, parent, mime="application/octet-stream", size=None, md5=None, data=None, props=None, fid=None,
            owned=None, shared=False, owners=None, sharing_user=None, permissions=None, drive_id=None, shortcut_target=None, shortcut_mime=None, trashed=False):
        with cls._lock:
            cls._seq[0] += 1
            fid = fid or f"id{cls._seq[0]}"
        sd = {"targetId": shortcut_target} if shortcut_target is not None else None
        if sd is not None and shortcut_mime is not None:
            sd["targetMimeType"] = shortcut_mime
        cls.store[fid] = {
            "id": fid, "name": name, "mimeType": mime, "parents": [parent] if parent else [],
            "size": str(size) if size is not None else None, "md5Checksum": md5, "trashed": trashed,
            "data": data, "appProperties": props or {}, "modifiedTime": f"2026-12-06T00:00:{cls._seq[0] % 60:02d}Z",
            "ownedByMe": owned, "sharedWithMe": shared or None,
            "owners": owners, "sharingUser": sharing_user, "permissions": permissions,
            "driveId": drive_id, "shortcutDetails": sd, "shared": bool(permissions) or bool(shared),
        }
        return fid

    def __init__(self, creds_file=None):
        self.throttle_cb = None
        self._fresh = set()

    def _get_auth_email(self):
        return "me@example.com"

    def get_my_drive_root_id(self):
        return "MYDRIVE"

    def list_permissions(self, fid):
        return list((self.store.get(fid) or {}).get("permissions") or [])

    def _meta(self, f):
        return {k: v for k, v in f.items() if k != "data" and v is not None}

    def _children(self, fid):
        return [f for f in self.store.values() if fid in f["parents"] and not f["trashed"]]

    def resolve_target_id(self, value):
        return value

    def list_folder(self, fid, include_permissions=False):
        return [self._meta(f) for f in self._children(fid)]

    def list_shared_with_me(self, include_permissions=False):
        return [self._meta(f) for f in self.store.values() if f.get("sharedWithMe") and not f["trashed"]]

    def list_dest_entries(self, fid):
        self.dest_list_calls.append(fid)
        return self.list_folder(fid)

    def get_meta(self, fid, include_permissions=False):
        return self._meta(self.store[fid])

    def is_fresh_folder(self, fid):
        return fid in self._fresh

    def create_folder(self, parent_id, name):
        fid = self.add(name, parent_id, mime="application/vnd.google-apps.folder")
        self._fresh.add(fid)
        return fid

    def ensure_folder(self, parent_id, name):
        for f in self._children(parent_id):
            if f["name"] == name and f["mimeType"] == "application/vnd.google-apps.folder":
                return f["id"]
        return self.create_folder(parent_id, name)

    def copy_file(self, src_id, dst_parent_id, name):
        if FakeDrive.copy_hook:
            FakeDrive.copy_hook(name)
        if self.copy_error:
            raise RuntimeError(self.copy_error)
        src = self.store[src_id]
        fid = self.add(name, dst_parent_id, mime=src["mimeType"], size=src["size"], md5=src["md5Checksum"])
        return self._meta(self.store[fid])

    def create_shortcut(self, dst_parent_id, name, target_id):
        if self.copy_error:
            raise RuntimeError(self.copy_error)
        t = self.store.get(target_id) or {}
        fid = self.add(
            name, dst_parent_id,
            mime="application/vnd.google-apps.shortcut",
            shortcut_target=target_id,
            shortcut_mime=t.get("mimeType"),
        )
        return self._meta(self.store[fid])

    def find_files(self, q, fields="id,name"):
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

    def upload_bytes(self, parent_id, name, data, mime_type, file_id=None, app_properties=None):
        if file_id:
            self.store[file_id]["data"] = data
            self.store[file_id]["size"] = str(len(data))
            return {"id": file_id}
        fid = self.add(name, parent_id, mime=mime_type, size=len(data), data=data, props=app_properties)
        return {"id": fid}

    def download_bytes(self, file_id):
        return self.store[file_id]["data"]


class DestinationStateTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        FakeDrive.reset()
        nb = json.loads(NB_PATH.read_text(encoding="utf-8"))
        cell0 = "".join(nb["cells"][0]["source"])
        self.cell1 = "".join(nb["cells"][1]["source"])
        start = cell0.index("# ---- Shared Migration Constants & Helpers")
        end = cell0.index("# Assuming these helper functions/regexes exist in your environment")
        shared = cell0[start:end].split("migration_job_state = None")[0]
        self.ns = {
            "os": os, "re": re, "json": json, "hashlib": __import__("hashlib"), "mimetypes": __import__("mimetypes"),
            "subprocess": __import__("subprocess"), "tempfile": tempfile,
            "datetime": __import__("datetime").datetime, "timezone": __import__("datetime").timezone,
            "colab_files": None, "drive": None, "_FakeDriveBase": FakeDrive,
        }
        exec(compile(shared, "cell0_shared.py", "exec"), self.ns)
        self.state_path = os.path.join(self.tmp.name, "migration_state.json")

    def tearDown(self):
        self.tmp.cleanup()

    def _source_tree(self, n_files=5):
        FakeDrive.add("SRC", None, mime="application/vnd.google-apps.folder", fid="SRC")
        FakeDrive.add("DST", None, mime="application/vnd.google-apps.folder", fid="DST")
        sub = FakeDrive.add("Sub", "SRC", mime="application/vnd.google-apps.folder")
        deep = FakeDrive.add("Deep", sub, mime="application/vnd.google-apps.folder")
        hidden = FakeDrive.add(".xfilemanager", "SRC", mime="application/vnd.google-apps.folder")
        FakeDrive.add("old_state.json.gz", hidden, size=3, md5="h")
        parents = ["SRC", sub, deep]
        for i in range(n_files):
            FakeDrive.add(f"f{i}.bin", parents[i % 3], size=1000 * (i + 1), md5=f"m{i}")

    def _run(self, operation, source="SRC", destination="DST", batch_size=2, workers=4, extra=None, max_batches=0):
        src = (
            self.cell1.replace('Operation = "Status"', f'Operation = "{operation}"')
            .replace('Source = ""', f'Source = {json.dumps(source)}')
            .replace('Destination = ""', f'Destination = {json.dumps(destination)}')
            .replace('Transfer_Method = "SourceDir -> Dest/"', 'Transfer_Method = "SourceDir Content -> Dest/"')
            .replace("Batch_Size = 100", f"Batch_Size = {batch_size}")
            .replace("Copy_Workers = 20", f"Copy_Workers = {workers}")
            .replace("Max_Batches = 0", f"Max_Batches = {max_batches}")
            .replace("Preserve_Sharing = True", "Preserve_Sharing = False")
            .replace('State_JSON = ""', f"State_JSON = {json.dumps(self.state_path)}")
            .replace("class _DriveAPIClient:", "class _DriveAPIClient(_FakeDriveBase):\n    pass\n\nclass _UnusedDriveAPIClient:")
        )
        for old, new in (extra or {}).items():
            src = src.replace(old, new)
        ns = dict(self.ns)
        buf = io.StringIO()
        with redirect_stdout(buf):
            exec(compile(src, f"cell1_{operation}.py", "exec"), ns)
        return ns, buf.getvalue()

    def _hidden_files(self, dest="DST"):
        folders = [f for f in FakeDrive.store.values() if f["name"] == ".xfilemanager" and dest in f["parents"]]
        self.assertEqual(len(folders), 1)
        return {f["name"]: f for f in FakeDrive.store.values() if folders[0]["id"] in f["parents"]}

    def _dest_files(self):
        out = []

        def walk(fid, prefix):
            for f in FakeDrive.store.values():
                if fid in f["parents"]:
                    rel = f"{prefix}/{f['name']}" if prefix else f["name"]
                    if f["mimeType"] == "application/vnd.google-apps.folder":
                        if f["name"] != ".xfilemanager":
                            walk(f["id"], rel)
                    else:
                        out.append(rel)

        walk("DST", "")
        return sorted(out)

    def _mixed_owner_tree(self):
        FakeDrive.add("SRC", None, mime="application/vnd.google-apps.folder", fid="SRC", owned=False)
        FakeDrive.add("DST", None, mime="application/vnd.google-apps.folder", fid="DST")
        theirs = FakeDrive.add("Theirs", "SRC", mime="application/vnd.google-apps.folder", owned=False)
        FakeDrive.add("mine.bin", "SRC", size=100, md5="a", owned=True)
        FakeDrive.add("other.bin", "SRC", size=200, md5="b", owned=False)
        FakeDrive.add("mine_deep.bin", theirs, size=300, md5="c", owned=True)
        FakeDrive.add("other_deep.bin", theirs, size=400, md5="d", owned=False)
        FakeDrive.add("Doc", theirs, mime="application/vnd.google-apps.document", owned=False)
        FakeDrive.add("no_owner_info.bin", "SRC", size=50, md5="e")

    def test_owned_by_me_filter_copies_only_my_files_and_keeps_the_filter_on_the_job(self):
        self._mixed_owner_tree()
        ns, out = self._run("Plan and Start", extra={'Owned_By = ""': 'Owned_By = " me , , " '})
        self.assertEqual(self._dest_files(), ["Theirs/mine_deep.bin", "mine.bin", "no_owner_info.bin"])
        job = ns["_state"].get_latest_job()
        self.assertEqual(job["options"]["owner_filter"], "Owned by me")
        self.assertEqual(job["options"]["owned_by"], "me")
        self.assertEqual(job["options"]["not_owned_skipped"], {"items": 3, "bytes": 600})
        self.assertIn("Not owned by me", out)

        ns, out = self._run("Resume Job", source="", destination="DST")
        self.assertIn("keeps Owned_By 'me' (form: 'all')", out)
        self.assertEqual(self._dest_files(), ["Theirs/mine_deep.bin", "mine.bin", "no_owner_info.bin"])

    def test_all_owners_copies_every_file(self):
        self._mixed_owner_tree()
        ns, out = self._run("Plan and Start")
        self.assertEqual(len(self._dest_files()), 6)
        self.assertNotIn("not_owned_skipped", ns["_state"].get_latest_job()["options"])

    def _shared_with_me_tree(self):
        folder = "application/vnd.google-apps.folder"
        FakeDrive.add("DST", None, mime=folder, fid="DST")
        a = FakeDrive.add("A", "ALICE_ROOT", mime=folder, owned=False, shared=True)
        FakeDrive.add("a.bin", a, size=10, md5="a", owned=False, shared=True)
        FakeDrive.add("mine.bin", a, size=20, md5="m", owned=True)
        b = FakeDrive.add("B", a, mime=folder, owned=False)
        c = FakeDrive.add("C", b, mime=folder, owned=False, shared=True)
        FakeDrive.add("c.bin", c, size=30, md5="c", owned=False)
        d = FakeDrive.add("D", a, mime=folder, owned=False, shared=True)
        FakeDrive.add("d.bin", d, size=40, md5="d", owned=False)
        r1 = FakeDrive.add("Reports", "BOB_ROOT", mime=folder, owned=False, shared=True)
        FakeDrive.add("r1.bin", r1, size=50, md5="r1", owned=False)
        r2 = FakeDrive.add("Reports", "CAROL_ROOT", mime=folder, owned=False, shared=True)
        FakeDrive.add("r2.bin", r2, size=60, md5="r2", owned=False)
        FakeDrive.add("loose.pdf", "BOB_ROOT", size=70, md5="l", owned=False, shared=True)
        FakeDrive.add("loose.pdf", "CAROL_ROOT", size=80, md5="l2", owned=False, shared=True)

    def _swm(self, source, **kw):
        return self._run("Plan and Start", source=source, batch_size=100, **kw)

    def test_shared_with_me_folders_skips_nested_shared_folders_and_renames_duplicates(self):
        self._shared_with_me_tree()
        ns, out = self._swm("Shared with me: folders")
        self.assertEqual(self._dest_files(), [
            "A/B/C/c.bin", "A/D/d.bin", "A/a.bin", "A/mine.bin", "Reports (2)/r2.bin", "Reports/r1.bin",
        ])
        job = ns["_state"].get_latest_job()
        self.assertEqual(job["source_root"], "Shared with me: folders")
        self.assertEqual(job["options"]["shared_with_me"], {"folders": 2 + 1, "files": 0, "nested": 2, "renamed": 1})
        self.assertIn("[Transfer Report] Shared with me: 3 folders, 0 files, 2 inside another shared folder, 1 renamed for a duplicate name", out)

        ns, out = self._run("Resume Job", source="shared with me", destination="DST")
        self.assertEqual(ns["_state"].get_latest_job()["id"], job["id"])
        self.assertEqual(len(self._dest_files()), 6)

    def test_shared_with_me_folders_and_files_adds_loose_files_once(self):
        self._shared_with_me_tree()
        ns, out = self._swm("Shared with me: folders and files", extra={'Transfer_Method = "SourceDir Content -> Dest/"': 'Transfer_Method = "SourceDir -> Dest/"'})
        files = self._dest_files()
        self.assertEqual(len(files), 8)
        self.assertIn("Shared with me/loose.pdf", files)
        self.assertIn("Shared with me/loose (2).pdf", files)
        self.assertIn("Shared with me/A/a.bin", files)
        self.assertNotIn("Shared with me/a.bin", files)

    def test_shared_with_me_files_only_copies_directly_shared_files(self):
        self._shared_with_me_tree()
        self._swm("Shared with me: files")
        self.assertEqual(self._dest_files(), ["a.bin", "loose (2).pdf", "loose.pdf"])

    def test_shared_with_me_with_owner_filter_copies_only_my_files(self):
        self._shared_with_me_tree()
        ns, out = self._swm("https://drive.google.com/drive/u/0/shared-with-me", extra={'\nOwned_By = ""': '\nOwned_By = "me"'})
        self.assertEqual(self._dest_files(), ["A/mine.bin"])
        self.assertEqual(ns["_state"].get_latest_job()["options"]["not_owned_skipped"], {"items": 5, "bytes": 190})

    def test_shared_with_me_does_not_copy_a_destination_inside_a_shared_folder(self):
        self._shared_with_me_tree()
        dst = FakeDrive.add("Out", FakeDrive.store["DST"]["id"], mime="application/vnd.google-apps.folder")
        FakeDrive.store[dst]["parents"] = [next(k for k, f in FakeDrive.store.items() if f["name"] == "D")]
        FakeDrive.add("old.bin", dst, size=5, md5="o")
        ns, out = self._swm("Shared with me: folders", destination=dst)
        paths = [it["relative_path"] for it in ns["_state"].data["items"]]
        self.assertNotIn("A/D/Out/old.bin", paths)
        self.assertIn("A/D/d.bin", paths)

    def test_shared_with_me_refuses_rsync(self):
        self._shared_with_me_tree()
        with self.assertRaisesRegex(ValueError, "needs Copy_Method 'Drive API"):
            self._swm("Shared with me: folders", extra={'Copy_Method = "Drive API (Default)"': 'Copy_Method = "rsync + Drive API (Docs & Sharing at End)"'})

    def test_plan_and_start_runs_all_batches_and_saves_hidden_state_in_destination(self):
        self._source_tree(5)
        ns, out = self._run("Plan and Start")
        job = ns["_state"].get_latest_job()
        self.assertEqual([b["status"] for b in ns["_state"].list_batches(job_id=job["id"])], ["DONE", "DONE", "DONE"])
        self.assertEqual(self._dest_files(), ["Sub/Deep/f2.bin", "Sub/f1.bin", "Sub/f4.bin", "f0.bin", "f3.bin"])
        self.assertNotIn("old_state.json.gz", " ".join(it["relative_path"] for it in ns["_state"].data["items"]))

        hidden = self._hidden_files()
        state_name = f"job_state_{job['uid']}.json.gz"
        report_name = f"transfer_report_{job['uid']}.json"
        self.assertEqual(set(hidden), {state_name, report_name})
        self.assertEqual(hidden[state_name]["appProperties"], {"xfm_kind": "state", "xfm_uid": job["uid"]})
        payload = json.loads(gzip.decompress(hidden[state_name]["data"]))
        self.assertEqual(payload["schema_version"], 4)
        self.assertEqual(len(payload["jobs"]), 1)
        self.assertEqual(len(payload["items_rows"]), 5)

        report = json.loads(hidden[report_name]["data"])
        cr = report["consistency_report"]
        self.assertEqual(report["report_type"], "FINAL_JOB_REPORT")
        self.assertEqual(cr["status"], "CONSISTENT_COMPLETE")
        self.assertEqual(cr["transferred"]["transferred_size_bytes"], 15000)
        self.assertEqual(cr["origin"]["copied"]["items"], 5)
        self.assertEqual(cr["checks"]["passed"]["checksum"]["items"], 5)
        self.assertEqual(report["run_summary"]["batches"], 3)
        self.assertEqual(report["run_summary"]["copied_bytes"], 15000)
        self.assertEqual(job["totals"]["runs"], 3)
        self.assertIn("=== Final Transfer Report ===", out)
        self.assertIn("[Transfer Report] Transferred: 14.65 KB / 14.65 KB (100.0%)", out)
        self.assertIn("[Transfer Report] Destination state: saved", out)

    def test_form_rows_job_source_and_config_source(self):
        lines = [ln for ln in self.cell1.splitlines() if "#@param" in ln or ln.startswith("#@markdown ###")]
        names = [ln.split(" =")[0] if "#@param" in ln else ln for ln in lines]
        self.assertEqual(names, [
            "Operation", "#@markdown ### Job", "Job_Source", "Transfer_Method", "State_JSON", "Source", "Destination",
            "#@markdown ### Shared with me (top-level only)", "SWM_Owned_By", "SWM_Shared_By", "SWM_Shared_To", "SWM_Type",
            "#@markdown ### Filters (all crawled levels)", "Owned_By", "Shared_By", "Shared_To", "File_Type",
            "#@markdown ### Shortcuts", "Others_Files_Shortcuts_Handling", "MyDrive_Shortcut_Handling", "Point_In_Plan_To_New_Copy",
            "#@markdown ### Settings source", "Config_Source",
            "#@markdown ### Settings", "Copy_Method", "Verify_Mode", "Auto_Split", "Batch_Size", "Batch_Size_Limit", "Copy_Workers",
            "Preserve_Sharing", "Notify_Shared_Users", "Strict_Post_Batch",
            "#@markdown ### Resync & Conflicts", "Resync_Both_Modified", "Resync_Dest_Only_Modified",
            "Resync_Source_Moved_Files", "Resync_Dest_Moved_Files", "Save_Changes_PDF",
            "#@markdown ### Run options", "Use_Folder_List_Audit", "Dry_Run", "Credentials_File",
        ])
        self.assertIn('"Analyze Changes", "Analyze and Resync", "Resync Changes"', self.cell1)
        self.assertIn('Transfer_Method = "SourceDir -> Dest/" #@param ["SourceDir -> Dest/", "SourceDir Content -> Dest/"]', self.cell1)
        self.assertIn('Job_Source = "Loaded job" #@param ["Loaded job", "New job"]', self.cell1)
        self.assertIn('Config_Source = "Job file" #@param ["Job file", "Settings below"]', self.cell1)
        self.assertNotIn("Override_Job_Settings", self.cell1)
        self.assertNotIn("Update_Job_Settings", self.cell1)

    def test_config_source_job_file_keeps_saved_settings_and_settings_below_saves_them(self):
        self._source_tree(5)
        self._run("Plan")
        ns, out = self._run("Resume Job", batch_size=10, workers=3, max_batches=1)
        job = ns["_state"].get_latest_job()
        self.assertFalse(ns["_use_form_settings"])
        self.assertEqual(job["options"]["batch_size"], 2)
        self.assertEqual([b["item_count"] for b in ns["_state"].list_batches(job_id=job["id"])], [2, 2, 1])
        self.assertIn(f"[Settings] Job file settings used for job {job['id']}; form values not applied: batch_size 10 (job 2); copy_workers 3 (job 4)", out)
        self.assertIn("Workers: 4", out)
        ns, out = self._run("Resume Job", batch_size=10, max_batches=1, extra={'Config_Source = "Job file"': 'Config_Source = "Settings below"'})
        job = ns["_state"].get_latest_job()
        self.assertTrue(ns["_use_form_settings"])
        self.assertIn(f"[Settings] Settings below saved to job {job['id']}: batch_size 2 -> 10", out)
        self.assertEqual(job["options"]["batch_size"], 10)
        self.assertEqual([b["item_count"] for b in ns["_state"].list_batches(job_id=job["id"])], [2, 3])
        self.assertEqual(self._dest_files(), ["Sub/Deep/f2.bin", "Sub/f1.bin", "Sub/f4.bin", "f0.bin", "f3.bin"])

    def test_loaded_job_is_continued_and_new_job_plans_again(self):
        self._source_tree(5)
        self._run("Plan and Start", max_batches=1)
        ns, out = self._run("Plan and Start", extra={'Transfer_Method = "SourceDir Content -> Dest/"': 'Transfer_Method = "SourceDir -> Dest/"'})
        self.assertEqual(len(ns["_state"].data["jobs"]), 1)
        self.assertNotIn("Planned Job_ID", out)
        self.assertIn("[Job] Job 1 keeps Transfer_Method 'SourceDir Content -> Dest/' (form: 'SourceDir -> Dest/')", out)
        self.assertEqual([b["status"] for b in ns["_state"].list_batches(job_id=1)], ["DONE", "DONE", "DONE"])
        ns, out = self._run("Plan")
        self.assertIn("[Job] Job 1 already exists. Set Job_Source to New job to plan again.", out)
        self.assertEqual(len(ns["_state"].data["jobs"]), 1)
        ns, out = self._run("Plan", extra={'Job_Source = "Loaded job"': 'Job_Source = "New job"'})
        self.assertEqual(len(ns["_state"].data["jobs"]), 2)
        self.assertIn("Planned Job_ID: 2", out)

    def _html_progress(self):
        boxes = []

        class _Handle:
            def __init__(self, html):
                boxes.append(html)

            def update(self, html):
                boxes.append(html)

        class _HtmlProgress(self.ns["MigProgress"]):
            def __init__(self, interval_sec=2.0, enabled=True):
                super().__init__(interval_sec=0.0, enabled=enabled)
                self._use_html = True
                self._HTML = lambda html: html
                self._display = lambda html, display_id=True: _Handle(html)

        return _HtmlProgress, boxes

    def test_halted_batch_card_turns_orange_with_reason(self):
        prog_cls, boxes = self._html_progress()
        self.ns["MigProgress"] = prog_cls
        self._source_tree(5)
        FakeDrive.copy_error = '<HttpError 403 reason: userRateLimitExceeded>'
        _, out = self._run("Plan and Start", batch_size=100, workers=1)
        batch_boxes = [b for b in boxes if "Drive Batch 1" in b]
        running, final = batch_boxes[0], batch_boxes[-1]
        self.assertIn("border-left:4px solid #2563eb", running)
        self.assertIn("Not updating", running)
        self.assertIn("setTimeout(", running)
        self.assertIn("border-left:4px solid #d97706", final)
        self.assertIn("⚠️", final)
        self.assertIn("Halted at batch #1: items not done: 5 to retry (Rate limit / quota)", final)
        self.assertNotIn("setTimeout(", final)
        self.assertIn("[Transfer Report] Run ended: Halted at batch #1: items not done: 5 to retry (Rate limit / quota)", out)

    def test_completed_batch_card_has_no_stale_timer(self):
        prog_cls, boxes = self._html_progress()
        self.ns["MigProgress"] = prog_cls
        self._source_tree(2)
        self._run("Plan and Start", batch_size=100, workers=1)
        final = [b for b in boxes if "Drive Batch 1" in b][-1]
        self.assertIn("✅", final)
        self.assertNotIn("setTimeout(", final)

    def test_run_ended_reason_for_batch_limit_and_all_done(self):
        self._source_tree(5)
        self._run("Plan")
        _, out = self._run("Resume Job", max_batches=1)
        self.assertIn("[Transfer Report] Run ended: Stopped after 1 batch (Max_Batches = 1)", out)
        self.assertIn("Mode: up to 1 batches", out)
        _, out = self._run("Resume Job")
        self.assertIn("[Transfer Report] Run ended: All batches done (2 this run)", out)
        self.assertIn("Mode: all remaining batches", out)
        _, out = self._run("Resume Job")
        self.assertIn("[Transfer Report] Run ended: No batches left to run", out)

    def test_run_next_batch_runs_one_batch_and_old_names_map(self):
        self._source_tree(5)
        self._run("Plan")
        ns, out = self._run("Run Next Batch")
        self.assertEqual([b["status"] for b in ns["_state"].list_batches(job_id=1)], ["DONE", "PLANNED", "PLANNED"])
        self.assertIn("Mode: next batch only", out)
        self.assertIn("[Transfer Report] Run ended: Stopped after 1 batch (Run Next Batch)", out)
        ns, out = self._run("Resume Next Batch")
        self.assertEqual(ns["Operation"], "Run Next Batch")
        self.assertEqual([b["status"] for b in ns["_state"].list_batches(job_id=1)], ["DONE", "DONE", "PLANNED"])
        ns, out = self._run("Run Next Batch")
        self.assertIn("[Transfer Report] Run ended: All batches done (1 this run)", out)
        ns, out = self._run("Run All Batches")
        self.assertEqual(ns["Operation"], "Resume Job")

    def test_run_next_batch_does_not_plan_a_job(self):
        self._source_tree(2)
        with self.assertRaisesRegex(ValueError, "No Drive migration job found"):
            self._run("Run Next Batch")

    def test_stop_in_colab_saves_state_and_reports_reason(self):
        prog_cls, boxes = self._html_progress()
        self.ns["MigProgress"] = prog_cls
        self._source_tree(5)
        self._run("Plan")
        calls = []

        def _hook(name):
            calls.append(name)
            if len(calls) == 3:
                raise KeyboardInterrupt()

        FakeDrive.copy_hook = _hook
        ns, out = self._run("Resume Job", workers=1, extra={'Config_Source = "Job file"': 'Config_Source = "Settings below"'})
        self.assertIn("[Run] Stopped by user during batch #2", out)
        self.assertIn("[Transfer Report] Run ended: Stopped by user during batch #2", out)
        final = [b for b in boxes if "Drive Batch 2" in b][-1]
        self.assertIn("border-left:4px solid #d97706", final)
        self.assertIn("Stopped by user during batch #2", final)
        FakeDrive.copy_hook = None
        os.remove(self.state_path)
        ns, out = self._run("Resume Job", source="", destination="DST")
        self.assertEqual(ns["_state"].get_consistency_report(1)["status"], "CONSISTENT_COMPLETE")
        self.assertEqual(len(self._dest_files()), 5)

    def test_parallel_runner_refreshes_progress_while_idle(self):
        import time
        idle = []
        ns, _ = self._run("Status")
        results = []
        ns["_run_parallel"]([0.25, 0.05], lambda d: time.sleep(d) or d, 2, lambda p, r, e: results.append(r), on_idle=lambda: idle.append(1), idle_sec=0.05)
        self.assertEqual(sorted(results), [0.05, 0.25])
        self.assertTrue(idle)

    def test_handled_drive_warnings_are_dropped(self):
        import logging
        self._run("Status")
        logger = logging.getLogger("google_auth_httplib2")
        with self.assertNoLogs("google_auth_httplib2", level="WARNING"):
            logger.warning("httplib2 transport does not support per-request timeout. Set the timeout when constructing the httplib2.Http instance.")
        with self.assertLogs("google_auth_httplib2", level="WARNING"):
            logger.warning("other warning")
        api_logger = logging.getLogger("googleapiclient.http")
        with self.assertNoLogs("googleapiclient.http", level="WARNING"):
            api_logger.warning('Encountered 403 Forbidden with reason "userRateLimitExceeded"')
            api_logger.warning('Encountered 429 Too Many Requests with reason "rateLimitExceeded"')
        with self.assertLogs("googleapiclient.http", level="WARNING"):
            api_logger.warning('Encountered 403 Forbidden with reason "storageQuotaExceeded"')
        self._run("Status")
        self.assertEqual(len(api_logger.filters), 1)

    def test_resume_in_fresh_runtime_loads_state_from_destination(self):
        self._source_tree(5)
        ns, _ = self._run("Plan")
        uid = ns["_state"].get_latest_job()["uid"]
        self.assertIn(f"job_state_{uid}.json.gz", self._hidden_files())
        os.remove(self.state_path)

        ns, out = self._run("Status", source="", destination="DST")
        self.assertIn("[Destination State] Loaded job", out)
        self.assertEqual(ns["_state"].get_latest_job()["uid"], uid)

        os.remove(self.state_path)
        ns, out = self._run("Resume Job", source="", destination="DST")
        job = ns["_state"].get_latest_job()
        self.assertEqual(job["uid"], uid)
        self.assertEqual(len(ns["_state"].list_batches(job_id=job["id"])), 3)
        self.assertTrue(all(b["status"] == "DONE" for b in ns["_state"].list_batches(job_id=job["id"])))
        self.assertEqual(len(self._dest_files()), 5)
        self.assertEqual(set(self._hidden_files()), {f"job_state_{uid}.json.gz", f"transfer_report_{uid}.json"})

    def test_newer_local_state_wins_over_older_destination_copy(self):
        self._source_tree(4)
        self._run("Plan", batch_size=2)
        ns, _ = self._run("Resume Job", source="", destination="DST", batch_size=2, max_batches=1)
        job = ns["_state"].get_latest_job()
        self.assertEqual([b["status"] for b in ns["_state"].list_batches(job_id=job["id"])], ["DONE", "PLANNED"])

        st = ns["JsonMigrationState"](self.state_path)
        older = json.loads(gzip.decompress(st.job_payload_bytes(job["id"])))
        for row in older["items_rows"]:
            del row[10:]
        for b in older["batches"]:
            b["status"] = "PLANNED"
        self.assertEqual(st.import_job_payload(older)[0], "local")
        newer = json.loads(gzip.decompress(st.job_payload_bytes(job["id"])))
        st2 = ns["JsonMigrationState"](os.path.join(self.tmp.name, "other.json"))
        other_jid = st2.create_job("X", "Y", "drive_api", "size")
        origin, adopted = st2.import_job_payload(newer)
        self.assertEqual(origin, "destination")
        self.assertNotEqual(adopted["id"], other_jid)
        self.assertEqual(len(st2.data["jobs"]), 2)
        self.assertEqual(sum(1 for it in st2.data["items"] if it["status"] == "VERIFIED"), 2)

    def test_rerun_against_filled_destination_matches_existing_files_without_duplicates(self):
        self._source_tree(5)
        self._run("Plan and Start")
        os.remove(self.state_path)
        ns, _ = self._run("Plan and Start", extra={'Job_Source = "Loaded job"': 'Job_Source = "New job"'})
        self.assertEqual(len(self._dest_files()), 5)
        cr = ns["_state"].get_consistency_report(ns["_state"].get_latest_job()["id"])
        self.assertEqual(cr["origin"]["existing"]["items"], 5)
        self.assertEqual(cr["origin"]["copied"]["items"], 0)
        self.assertEqual(cr["status"], "CONSISTENT_COMPLETE")

    def test_fresh_folders_skip_destination_listing(self):
        self._source_tree(6)
        self._run("Plan and Start", batch_size=100)
        self.assertEqual(FakeDrive.dest_list_calls, ["DST"])

    def test_quota_errors_stop_batch_and_requeue_items(self):
        self._source_tree(20)
        FakeDrive.copy_error = '<HttpError 403 "User rate limit exceeded." reason: userRateLimitExceeded>'
        ns, out = self._run("Plan and Start", batch_size=100, workers=1)
        job = ns["_state"].get_latest_job()
        batches = ns["_state"].list_batches(job_id=job["id"])
        self.assertEqual(batches[0]["status"], "FAILED")
        self.assertIn("Rate limit / quota reached", batches[0]["error_message"])
        items = ns["_state"].get_batch_items(batches[0]["id"])
        self.assertTrue(all(it["status"] == "PENDING" for it in items))
        self.assertEqual(sum(1 for it in items if it.get("error_message")), 8)
        cr = ns["_state"].get_consistency_report(job["id"])
        self.assertEqual(cr["checks"]["retry_pending_items"], 8)
        self.assertEqual(cr["transferred"]["failed_items"], 0)
        self.assertIn("[Transfer Report] Run ended: Halted at batch #1: Rate limit / quota reached", out)
        self.assertIn("; 12 not started, 8 to retry (Rate limit / quota)", out)

        FakeDrive.copy_error = None
        ns, _ = self._run("Resume Job", source="", destination="DST", batch_size=100)
        cr = ns["_state"].get_consistency_report(ns["_state"].get_latest_job()["id"])
        self.assertEqual(cr["status"], "CONSISTENT_COMPLETE")
        self.assertEqual(len(self._dest_files()), 20)

    def test_failed_checks_are_reported_by_reason(self):
        self._source_tree(3)
        orig = FakeDrive.copy_file

        def bad_copy(self, src_id, dst_parent_id, name):
            meta = orig(self, src_id, dst_parent_id, name)
            if name == "f1.bin":
                meta["md5Checksum"] = "corrupt"
            return meta

        FakeDrive.copy_file = bad_copy
        try:
            ns, out = self._run("Plan and Start", batch_size=100)
        finally:
            FakeDrive.copy_file = orig
        cr = ns["_state"].get_consistency_report(ns["_state"].get_latest_job()["id"])
        self.assertEqual(cr["checks"]["failed_by_reason"], {"md5_mismatch": 1})
        self.assertEqual(cr["error_files"][0]["error_kind"], "md5_mismatch")
        self.assertIn("[Transfer Report] Checks failed: MD5 mismatch 1", out)

    def test_output_is_report_card_without_raw_json(self):
        self._source_tree(5)
        _, out = self._run("Plan and Start", extra={'Verify_Mode = "auto"': 'Verify_Mode = "none"'})
        for line in out.splitlines():
            self.assertFalse(line.lstrip().startswith(("{", "}", '"')), line)
        self.assertIn("[Transfer Report] Job: #1, drive_api, verify none, SourceDir Content -> Dest/", out)
        self.assertIn("[Transfer Report] Source: SRC", out)
        self.assertIn("[Transfer Report] Destination: DST", out)
        self.assertIn("[Transfer Report] Settings: batch size 2, size limit none, auto split on, workers 4, Drive API (Default), sharing off", out)
        self.assertIn("[Transfer Report] Planned: 5 items, 14.65 KB: 5 files, 0 Docs", out)
        self.assertIn("[Transfer Report] Item statuses: COPIED_UNVERIFIED 5", out)
        self.assertIn(f"[Transfer Report] State file: {self.state_path}", out)
        self.assertIn("[Transfer Report] Report file:", out)
        self.assertIn("[Transfer Report] Run Batch: #1 | Result: done | Copied: 4.88 KB | Files: 2", out)

        _, out = self._run("Show Unverified")
        self.assertIn("=== Unverified items (5) ===", out)
        self.assertIn("Sub/Deep/f2.bin", out)

        FakeDrive.copy_error = '<HttpError 403 reason: userRateLimitExceeded>'
        os.remove(self.state_path)
        FakeDrive.add("DST2", None, mime="application/vnd.google-apps.folder", fid="DST2")
        _, out = self._run("Plan and Start", source="SRC", destination="DST2", batch_size=100, workers=1)
        self.assertIn("[Transfer Report] Run ended: Halted at batch #1: items not done: 5 to retry (Rate limit / quota)", out)
        self.assertIn("[Transfer Report] Queued for retry: 5", out)
        self.assertIn("[Transfer Report] Open batch Batch: #1 | Status: FAILED | Items: 5", out)

        os.remove(self.state_path)
        _, out = self._run("Status", source="", destination="")
        self.assertIn("No migration job in", out)

    def test_html_report_card_renders(self):
        import types
        import IPython
        import IPython.display as ipd
        self._source_tree(5)
        cards = []
        saved = (IPython.get_ipython, ipd.display, ipd.HTML)
        IPython.get_ipython = lambda: object()
        ipd.display = lambda h, **k: cards.append(h.data)
        ipd.HTML = lambda s: types.SimpleNamespace(data=s)
        try:
            self._run("Plan and Start")
            self._run("Show Unverified")
        finally:
            IPython.get_ipython, ipd.display, ipd.HTML = saved
        report = [c for c in cards if "Final Transfer Report" in c]
        self.assertEqual(len(report), 1)
        for label in ("Batches this run (3)", "All batches (3)", "<b>Settings</b>", "<b>Planned</b>", "<b>Item statuses</b>", "<b>State file</b>"):
            self.assertIn(label, report[0])
        self.assertTrue(any("Unverified items (0)" in c for c in cards))

    def test_adaptive_gate_halves_on_throttle_and_grows_back(self):
        ns, _ = self._run("Status")
        gate = ns["_AdaptiveGate"](8, grow_after=2, cooldown_sec=0.0)
        gate.on_throttle()
        self.assertEqual(gate.limit, 4)
        gate.on_throttle()
        self.assertEqual(gate.limit, 2)
        for _ in range(4):
            gate.acquire()
            gate.release(True)
        self.assertEqual(gate.limit, 4)
        self.assertEqual(gate.throttles, 2)
        self.assertEqual(gate.min_seen, 2)

    def test_dir_map_creates_each_folder_once_parents_first(self):
        ns, _ = self._run("Status")
        calls = []
        lock = threading.Lock()

        class Recorder:
            def ensure_folder(self, parent, name):
                with lock:
                    calls.append((parent, name))
                return f"{parent}/{name}"

        items = [{"relative_path": p} for p in ("a/b/c/x.bin", "a/b/y.bin", "a/d/z.bin", "e/w.bin", "top.bin")]
        dm = ns["_ensure_dir_map_for_items"](Recorder(), "ROOT", items, known={"a/b": "KNOWN_AB"}, workers=4)
        self.assertEqual(dm["a/b/c"], "KNOWN_AB/c")
        self.assertEqual(dm["a/d"], "ROOT/a/d")
        self.assertEqual(sorted(calls), sorted([("ROOT", "a"), ("ROOT", "e"), ("KNOWN_AB", "c"), ("ROOT/a", "d")]))
        self.assertNotIn(("ROOT/a", "b"), calls)

    def _shortcut_tree(self):
        folder = "application/vnd.google-apps.folder"
        sc_mime = "application/vnd.google-apps.shortcut"
        FakeDrive.add("MYDRIVE", None, mime=folder, fid="MYDRIVE", owned=True)
        FakeDrive.add("SRC", "MYDRIVE", mime=folder, fid="SRC", owned=True)
        FakeDrive.add("DST", "MYDRIVE", mime=folder, fid="DST", owned=True)
        # Target inside plan: folder + file + empty folder
        in_dir = FakeDrive.add("InPlanDir", "SRC", mime=folder, owned=True)
        in_file = FakeDrive.add("in.bin", in_dir, size=100, md5="in", owned=True)
        empty_dir = FakeDrive.add("EmptyInPlan", "SRC", mime=folder, owned=True)
        # Target owned by me in My Drive, OUTSIDE transfer plan
        out_dir = FakeDrive.add("OutPlanDir", "MYDRIVE", mime=folder, owned=True)
        FakeDrive.add("out.bin", out_dir, size=200, md5="out", owned=True)
        out_file = FakeDrive.add("out_file.bin", "MYDRIVE", size=300, md5="of", owned=True)
        # External target (owned by someone else, not in My Drive)
        ext_dir = FakeDrive.add("ExtDir", "ALICE_ROOT", mime=folder, owned=False)
        FakeDrive.add("ext.bin", ext_dir, size=400, md5="ext", owned=False)
        ext_file = FakeDrive.add("ext_file.bin", "ALICE_ROOT", size=500, md5="ef", owned=False)
        # Shared Drive target (has driveId, not in My Drive)
        sd_file = FakeDrive.add("sd.bin", "SD_ROOT", size=600, md5="sd", owned=True, drive_id="TEAMDRIVE1")
        # Shortcuts placed in SRC (note forward references before targets appear)
        FakeDrive.add("sc_in_file", "SRC", mime=sc_mime, shortcut_target=in_file, shortcut_mime="application/octet-stream", owned=True)
        FakeDrive.add("sc_in_dir", "SRC", mime=sc_mime, shortcut_target=in_dir, shortcut_mime=folder, owned=True)
        FakeDrive.add("sc_empty_dir", "SRC", mime=sc_mime, shortcut_target=empty_dir, shortcut_mime=folder, owned=True)
        FakeDrive.add("sc_out_dir", "SRC", mime=sc_mime, shortcut_target=out_dir, shortcut_mime=folder, owned=True)
        FakeDrive.add("sc_out_file", "SRC", mime=sc_mime, shortcut_target=out_file, shortcut_mime="application/octet-stream", owned=True)
        FakeDrive.add("sc_ext_dir", "SRC", mime=sc_mime, shortcut_target=ext_dir, shortcut_mime=folder, owned=True)
        FakeDrive.add("sc_ext_file", "SRC", mime=sc_mime, shortcut_target=ext_file, shortcut_mime="application/octet-stream", owned=True)
        FakeDrive.add("sc_sd_file", "SRC", mime=sc_mime, shortcut_target=sd_file, shortcut_mime="application/octet-stream", owned=True)
        FakeDrive.add("sc_broken", "SRC", mime=sc_mime, shortcut_target="DOES_NOT_EXIST", shortcut_mime=folder, owned=True)
        return {
            "in_dir": in_dir, "in_file": in_file, "empty_dir": empty_dir,
            "out_dir": out_dir, "out_file": out_file,
            "ext_dir": ext_dir, "ext_file": ext_file, "sd_file": sd_file,
        }

    def _dest_entries_map(self):
        out = {}
        def walk(fid, prefix):
            for f in FakeDrive.store.values():
                if fid in f["parents"] and not f["trashed"] and f["name"] != ".xfilemanager":
                    rel = f"{prefix}/{f['name']}" if prefix else f["name"]
                    if f["mimeType"] == "application/vnd.google-apps.folder":
                        out[rel] = f
                        walk(f["id"], rel)
                    else:
                        out[rel] = f
        walk("DST", "")
        return out

    def test_shortcuts_default_recreates_shortcuts_without_copying_content_or_my_drive_checks(self):
        ids = self._shortcut_tree()
        ns, out = self._run("Plan and Start", batch_size=2)
        job = ns["_state"].get_latest_job()
        sc_stats = job["options"]["shortcuts"]
        # Default mode must NEVER call is_owned_in_my_drive
        self.assertEqual(sc_stats["my_drive_checks"], 0)
        self.assertEqual(sc_stats["copied_content"], 0)
        self.assertEqual(sc_stats["recreated_in_plan"], 3)
        self.assertEqual(sc_stats["recreated_original"], 5)
        self.assertEqual(sc_stats["manual_review"], 1)

        dm = self._dest_entries_map()
        # Only InPlanDir/in.bin was actually copied as a file
        self.assertEqual(dm["InPlanDir/in.bin"]["mimeType"], "application/octet-stream")
        self.assertNotIn("sc_ext_dir/ext.bin", dm)
        self.assertNotIn("sc_out_dir/out.bin", dm)
        # In-plan shortcuts point to the NEWLY copied file / folders (including empty folder!)
        self.assertEqual(dm["sc_in_file"]["shortcutDetails"]["targetId"], dm["InPlanDir/in.bin"]["id"])
        self.assertNotEqual(dm["sc_in_file"]["shortcutDetails"]["targetId"], ids["in_file"])
        self.assertEqual(dm["sc_in_dir"]["shortcutDetails"]["targetId"], dm["InPlanDir"]["id"])
        self.assertEqual(dm["sc_empty_dir"]["shortcutDetails"]["targetId"], dm["EmptyInPlan"]["id"])
        # Out-of-plan & external shortcuts point to ORIGINAL targets
        self.assertEqual(dm["sc_out_dir"]["shortcutDetails"]["targetId"], ids["out_dir"])
        self.assertEqual(dm["sc_out_file"]["shortcutDetails"]["targetId"], ids["out_file"])
        self.assertEqual(dm["sc_ext_dir"]["shortcutDetails"]["targetId"], ids["ext_dir"])
        self.assertEqual(dm["sc_ext_file"]["shortcutDetails"]["targetId"], ids["ext_file"])
        self.assertEqual(dm["sc_sd_file"]["shortcutDetails"]["targetId"], ids["sd_file"])
        # Resume does not duplicate any shortcut
        ns2, _ = self._run("Resume Job", source="", destination="DST")
        self.assertEqual(ns2["_state"].get_latest_job()["id"], job["id"])

    def test_shortcuts_copy_external_folder_content_but_keep_mydrive_as_shortcuts(self):
        ids = self._shortcut_tree()
        ns, out = self._run("Plan and Start", batch_size=20, extra={
            'Others_Files_Shortcuts_Handling = "Recreate shortcut (original)"': 'Others_Files_Shortcuts_Handling = "Copy folder shortcut content"',
        })
        sc_stats = ns["_state"].get_latest_job()["options"]["shortcuts"]
        self.assertGreater(sc_stats["my_drive_checks"], 0)
        dm = self._dest_entries_map()
        # External folder shortcut had its CONTENT copied
        self.assertIn("sc_ext_dir/ext.bin", dm)
        # My Drive folder shortcuts stayed shortcuts (in-plan -> new copy, out-of-plan -> original)
        self.assertEqual(dm["sc_in_dir"]["mimeType"], "application/vnd.google-apps.shortcut")
        self.assertEqual(dm["sc_in_dir"]["shortcutDetails"]["targetId"], dm["InPlanDir"]["id"])
        self.assertEqual(dm["sc_out_dir"]["mimeType"], "application/vnd.google-apps.shortcut")
        self.assertEqual(dm["sc_out_dir"]["shortcutDetails"]["targetId"], ids["out_dir"])
        # File shortcuts stayed shortcuts
        self.assertEqual(dm["sc_ext_file"]["mimeType"], "application/vnd.google-apps.shortcut")
        self.assertEqual(dm["sc_sd_file"]["shortcutDetails"]["targetId"], ids["sd_file"])

    def test_shortcuts_mydrive_skip_outside_plan_and_manual_review_legacy(self):
        ids = self._shortcut_tree()
        ns, _ = self._run("Plan and Start", batch_size=20, extra={
            'MyDrive_Shortcut_Handling = "Recreate shortcut (in-plan -> new, else original)"': 'MyDrive_Shortcut_Handling = "Recreate shortcut (in-plan -> new, else skip)"',
        })
        dm = self._dest_entries_map()
        self.assertIn("sc_in_file", dm)
        self.assertNotIn("sc_out_dir", dm)
        self.assertNotIn("sc_out_file", dm)
        # External & Shared Drive shortcuts are NOT in My Drive so they remain recreated as original
        self.assertEqual(dm["sc_ext_dir"]["shortcutDetails"]["targetId"], ids["ext_dir"])
        self.assertEqual(dm["sc_sd_file"]["shortcutDetails"]["targetId"], ids["sd_file"])

        # Legacy manual review mode flags all shortcuts
        FakeDrive.reset()
        self._shortcut_tree()
        ns_leg, _ = self._run("Plan", extra={
            'Job_Source = "Loaded job"': 'Job_Source = "New job"',
            'Others_Files_Shortcuts_Handling = "Recreate shortcut (original)"': 'Others_Files_Shortcuts_Handling = "Manual review (skip & flag)"',
        })
        leg_job = ns_leg["_state"].get_latest_job()
        leg_bids = {b["id"] for b in ns_leg["_state"].list_batches(job_id=leg_job["id"])}
        mr = [it for it in ns_leg["_state"].data["items"] if it["batch_id"] in leg_bids and it["status"] == "MANUAL_REVIEW"]
        self.assertEqual(len(mr), 9)
        self.assertEqual(leg_job["options"]["shortcuts"]["my_drive_checks"], 0)

    def test_shortcuts_cycle_protection_when_copying_content(self):
        folder = "application/vnd.google-apps.folder"
        sc_mime = "application/vnd.google-apps.shortcut"
        FakeDrive.add("SRC", None, mime=folder, fid="SRC", owned=False)
        FakeDrive.add("DST", None, mime=folder, fid="DST", owned=False)
        sub = FakeDrive.add("Sub", "SRC", mime=folder, owned=False)
        FakeDrive.add("a.bin", sub, size=10, md5="a", owned=False)
        FakeDrive.add("loop_back", sub, mime=sc_mime, shortcut_target="SRC", shortcut_mime=folder, owned=False)
        ns, _ = self._run("Plan and Start", extra={
            'Others_Files_Shortcuts_Handling = "Recreate shortcut (original)"': 'Others_Files_Shortcuts_Handling = "Copy folder and file shortcut content"',
            'MyDrive_Shortcut_Handling = "Recreate shortcut (in-plan -> new, else original)"': 'MyDrive_Shortcut_Handling = "Copy content"',
        })
        self.assertEqual(self._dest_files(), ["Sub/a.bin"])
        self.assertEqual(ns["_state"].get_latest_job()["options"]["shortcuts"]["my_drive_checks"], 0)

    def test_filters_owned_shared_by_shared_to_type_and_shared_drive_kept(self):
        folder = "application/vnd.google-apps.folder"
        FakeDrive.add("SRC", None, mime=folder, fid="SRC")
        FakeDrive.add("DST", None, mime=folder, fid="DST")
        FakeDrive.add("alice_vid.mp4", "SRC", mime="video/mp4", size=100, md5="1",
                      owned=False, owners=[{"emailAddress": "Alice@Example.com"}],
                      sharing_user={"emailAddress": "Bob@Example.com"},
                      permissions=[{"type": "user", "role": "reader", "emailAddress": "team@example.com"}])
        FakeDrive.add("alice_pdf.pdf", "SRC", mime="application/pdf", size=50, md5="2",
                      owned=False, owners=[{"emailAddress": "alice@example.com"}],
                      sharing_user={"emailAddress": "bob@example.com"},
                      permissions=[{"type": "user", "role": "reader", "emailAddress": "team@example.com"}])
        FakeDrive.add("carol_vid.mp4", "SRC", mime="video/mp4", size=80, md5="3",
                      owned=False, owners=[{"emailAddress": "carol@example.com"}],
                      sharing_user={"emailAddress": "bob@example.com"},
                      permissions=[{"type": "user", "role": "reader", "emailAddress": "team@example.com"}])
        FakeDrive.add("sd_vid.mp4", "SRC", mime="video/mp4", size=60, md5="4",
                      drive_id="TEAMDRIVE1",
                      sharing_user={"emailAddress": "bob@example.com"},
                      permissions=[{"type": "user", "role": "reader", "emailAddress": "team@example.com"}])
        ns, out = self._run("Plan and Start", extra={
            'Owned_By = ""': 'Owned_By = " alice@example.com , , me "',
            'Shared_By = ""': 'Shared_By = " bob@example.com "',
            'Shared_To = ""': 'Shared_To = " TEAM@example.com "',
            '\nFile_Type = ""': '\nFile_Type = "Video"',
        })
        # Owned_By keeps Shared Drive items (driveId set) + matches Alice; File_Type filters to Video
        self.assertEqual(self._dest_files(), ["alice_vid.mp4", "sd_vid.mp4"])
        self.assertIn("[Transfer Report] Filters:", out)
        self.assertIn("Filtered out", out)

    def test_swm_top_level_filters_do_not_restrict_deeper_levels(self):
        folder = "application/vnd.google-apps.folder"
        FakeDrive.add("DST", None, mime=folder, fid="DST")
        alice_dir = FakeDrive.add("AliceShared", "ALICE_ROOT", mime=folder, owned=False, shared=True,
                                  sharing_user={"emailAddress": "alice@example.com"})
        # File inside Alice's folder was uploaded/shared by Carol — MUST still be copied!
        FakeDrive.add("carol_inside.mp4", alice_dir, mime="video/mp4", size=50, md5="c1",
                      owned=False, sharing_user={"emailAddress": "carol@example.com"})
        bob_dir = FakeDrive.add("BobShared", "BOB_ROOT", mime=folder, owned=False, shared=True,
                                sharing_user={"emailAddress": "bob@example.com"})
        FakeDrive.add("bob_file.bin", bob_dir, size=50, md5="b1", owned=False)
        FakeDrive.add("alice_loose.pdf", "ALICE_ROOT", mime="application/pdf", size=30, md5="a1",
                      owned=False, shared=True, sharing_user={"emailAddress": "alice@example.com"})
        ns, out = self._swm("Shared with me: folders and files", extra={
            'SWM_Shared_By = ""': 'SWM_Shared_By = " alice@example.com "',
            '\nSWM_Type = ""': '\nSWM_Type = "Folders"',
        })
        self.assertEqual(self._dest_files(), ["AliceShared/carol_inside.mp4"])
        self.assertIn("SWM filters", out)

    def test_legacy_schema3_owner_filter_loads_and_warns_cleanly(self):
        self._mixed_owner_tree()
        ns, _ = self._run("Plan", extra={'Owned_By = ""': 'Owned_By = "me"'})
        job = ns["_state"].get_latest_job()
        # Rewrite state JSON as legacy schema 3 without owned_by key
        raw = json.loads(Path(self.state_path).read_text(encoding="utf-8"))
        raw["schema_version"] = 3
        raw["jobs"][0]["options"].pop("owned_by", None)
        raw["jobs"][0]["options"]["owner_filter"] = "Owned by me"
        Path(self.state_path).write_text(json.dumps(raw), encoding="utf-8")
        # Clear remote state so local legacy schema 3 file is loaded
        FakeDrive.store = {k: v for k, v in FakeDrive.store.items() if v["name"] != ".xfilemanager" and not v["name"].startswith(("job_state_", "transfer_report_"))}
        ns2, out2 = self._run("Resume Job", source="", destination="DST")
        self.assertIn("keeps Owned_By 'me' (form: 'all')", out2)
        self.assertEqual(ns2["_state"].loaded_schema_version, 3)

    def test_source_textbox_form_and_parser_validation(self):
        self.assertIn('Source = "" #@param {type:"string"}', self.cell1)
        self.assertNotIn('Shared with me: folders and files"] {allow-input: true}', self.cell1)
        ns, _ = self._run("Status")
        parse = ns["_parse_source_spec"]
        fmt = ns["_format_source_spec"]

        self.assertEqual(parse("swm"), [{"kind": "swm", "scope": "all", "names": None, "raw": "swm"}])
        self.assertEqual(parse("swm:d"), [{"kind": "swm", "scope": "folders", "names": None, "raw": "swm:d"}])
        self.assertEqual(parse("swm:f"), [{"kind": "swm", "scope": "files", "names": None, "raw": "swm:f"}])
        self.assertEqual(
            parse("SWM:d<item1, item2>"),
            [{"kind": "swm", "scope": "folders", "names": ["item1", "item2"], "raw": "SWM:d<item1, item2>"}],
        )
        self.assertEqual(
            parse("swm:f<file 1, file2>"),
            [{"kind": "swm", "scope": "files", "names": ["file 1", "file2"], "raw": "swm:f<file 1, file2>"}],
        )
        self.assertEqual(
            parse("swm<Alpha, Beta>"),
            [{"kind": "swm", "scope": "all", "names": ["Alpha", "Beta"], "raw": "swm<Alpha, Beta>"}],
        )
        # Combined with quoted path containing comma
        comb = parse('"/content/drive/MyDrive/A, B", Path2, SWM:d<item1, "item, 2">')
        self.assertEqual(len(comb), 3)
        self.assertEqual(comb[0]["value"], "/content/drive/MyDrive/A, B")
        self.assertEqual(comb[1]["value"], "Path2")
        self.assertEqual(comb[2]["names"], ["item1", "item, 2"])
        self.assertEqual(fmt(comb), '"/content/drive/MyDrive/A, B", Path2, SWM:d<item1, "item, 2">')

        # Validation errors
        for bad in ("swm:x", "swm:d<>", "swm:d<sub/folder>", r"swm:f<a\b>", "swm:d<https://x>", '"unclosed', "swm:d<unclosed"):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    parse(bad)

    def test_source_swm_named_combined_and_filters_override(self):
        folder = "application/vnd.google-apps.folder"
        FakeDrive.add("DST", None, mime=folder, fid="DST")
        local_src = FakeDrive.add("MySrc", "MYDRIVE", mime=folder, fid="MYSRC")
        FakeDrive.add("local.bin", local_src, size=10, md5="loc")
        a = FakeDrive.add("AliceDir", "ALICE_ROOT", mime=folder, owned=False, shared=True,
                          sharing_user={"emailAddress": "alice@example.com"})
        FakeDrive.add("a.bin", a, size=20, md5="a")
        b = FakeDrive.add("BobDir", "BOB_ROOT", mime=folder, owned=False, shared=True,
                          sharing_user={"emailAddress": "bob@example.com"})
        FakeDrive.add("b.bin", b, size=30, md5="b")
        FakeDrive.add("loose.pdf", "ALICE_ROOT", mime="application/pdf", size=40, md5="l",
                      owned=False, shared=True, sharing_user={"emailAddress": "alice@example.com"})
        FakeDrive.add("other.pdf", "BOB_ROOT", mime="application/pdf", size=50, md5="o",
                      owned=False, shared=True, sharing_user={"emailAddress": "bob@example.com"})

        # Named SWM folders + missing name warning
        ns, out = self._swm("SWM:d<AliceDir, MissingOne>")
        self.assertEqual(self._dest_files(), ["AliceDir/a.bin"])
        self.assertEqual(ns["_state"].get_latest_job()["options"]["shared_with_me"]["missing_names"], ["MissingOne"])
        self.assertIn("SWM not found", out)

        # Named SWM files
        FakeDrive.reset()
        FakeDrive.add("DST", None, mime=folder, fid="DST")
        FakeDrive.add("loose.pdf", "ALICE_ROOT", mime="application/pdf", size=40, md5="l", owned=False, shared=True)
        FakeDrive.add("other.pdf", "BOB_ROOT", mime="application/pdf", size=50, md5="o", owned=False, shared=True)
        self._swm("swm:f<loose.pdf>", extra={'Job_Source = "Loaded job"': 'Job_Source = "New job"'})
        self.assertEqual(self._dest_files(), ["loose.pdf"])

        # Combined My Drive path + SWM named folder in one job
        FakeDrive.reset()
        FakeDrive.add("DST", None, mime=folder, fid="DST")
        s1 = FakeDrive.add("MySrc", "MYDRIVE", mime=folder, fid="MYSRC")
        FakeDrive.add("local.bin", s1, size=10, md5="loc")
        a2 = FakeDrive.add("AliceDir", "ALICE_ROOT", mime=folder, owned=False, shared=True,
                           sharing_user={"emailAddress": "alice@example.com"})
        FakeDrive.add("a.bin", a2, size=20, md5="a")
        b2 = FakeDrive.add("BobDir", "BOB_ROOT", mime=folder, owned=False, shared=True,
                           sharing_user={"emailAddress": "bob@example.com"})
        FakeDrive.add("b.bin", b2, size=30, md5="b")
        self._swm("MYSRC, SWM:d<AliceDir, BobDir>", extra={
            'Job_Source = "Loaded job"': 'Job_Source = "New job"',
            'SWM_Shared_By = ""': 'SWM_Shared_By = "alice@example.com"',
        })
        # Filter overrode SWM:d<AliceDir, BobDir>: BobDir excluded, MySrc kept!
        self.assertEqual(self._dest_files(), ["AliceDir/a.bin", "MySrc/local.bin"])

        # Combined source refuses rsync
        with self.assertRaisesRegex(ValueError, "needs Copy_Method 'Drive API"):
            self._swm("MYSRC, SWM:d<AliceDir>", extra={
                'Job_Source = "Loaded job"': 'Job_Source = "New job"',
                'Copy_Method = "Drive API (Default)"': 'Copy_Method = "rsync + Drive API (Docs & Sharing at End)"',
            })

    def test_inline_filters_exclusions_chained_swm_and_precedence(self):
        ns, _ = self._run("Status")
        bundle = ns["_parse_source_bundle"]

        # Chained SWM expression with include/exclude filters and trailing item list
        b = bundle("swm:d:sharedby<a@x.com, b@x.com>:-to<c@x.com><Dir1, Dir2>")
        self.assertEqual(b["swm_scope"], "folders")
        self.assertEqual(b["swm_names"], ["Dir1", "Dir2"])
        self.assertEqual(b["swm_filters"], {"shared_by": "a@x.com, b@x.com", "shared_to": "-c@x.com"})

        # General inline filters + precedence (later inline overrides earlier inline on same field)
        b2 = bundle("Path1, types<mp4, photos, pdf, folder, gdoc, gsheet>, sharedby<old@x.com>, sharedby<new@x.com>, Path2")
        self.assertEqual([e["value"] for e in b2["entries"]], ["Path1", "Path2"])
        self.assertEqual(b2["filters"]["file_type"], "mp4, photos, pdf, folder, gdoc, gsheet")
        self.assertEqual(b2["filters"]["shared_by"], "new@x.com")
        self.assertTrue(any("overridden" in n for n in b2["notes"]))

        # SWM exclusion shorthand + -sharedby negation
        b3 = bundle("swm:d, swm:-sharedby<bob@x.com>, swm-<SkipMe>")
        self.assertEqual(b3["swm_scope"], "folders")
        self.assertEqual(b3["swm_filters"], {"shared_by": "-bob@x.com"})
        self.assertEqual(b3["swm_exclude_names"], ["SkipMe"])

        # End-to-end: extended types (mp4, photos, gdoc, -mov), exclusions, mismatch disregard, and param precedence
        folder = "application/vnd.google-apps.folder"
        FakeDrive.add("DST", None, mime=folder, fid="DST")
        src = FakeDrive.add("SRC", "MYDRIVE", mime=folder, fid="SRC")
        FakeDrive.add("clip.mp4", src, mime="video/mp4", size=10, md5="1")
        FakeDrive.add("raw.mov", src, mime="video/quicktime", size=10, md5="2")
        FakeDrive.add("pic.png", src, mime="image/png", size=10, md5="3")
        FakeDrive.add("note", src, mime="application/vnd.google-apps.document", size=10, md5=None)
        FakeDrive.add("sheet", src, mime="application/vnd.google-apps.spreadsheet", size=10, md5=None)
        FakeDrive.add("deck", src, mime="application/vnd.google-apps.presentation", size=10, md5=None)
        FakeDrive.add("doc.pdf", src, mime="application/pdf", size=10, md5="4")

        self._run("Plan and Start", source="SRC, types<video, photos, gdoc, -mov>")
        self.assertEqual(self._dest_files(), ["clip.mp4", "note", "pic.png"])

        # Param override: inline says swm:sharedby<bob@x.com>, form param says alice@x.com -> param wins!
        FakeDrive.reset()
        FakeDrive.add("DST", None, mime=folder, fid="DST")
        ad = FakeDrive.add("AliceDir", "ALICE_ROOT", mime=folder, owned=False, shared=True,
                           sharing_user={"emailAddress": "alice@x.com"},
                           permissions=[{"type": "user", "role": "reader", "emailAddress": "ok@x.com"}])
        FakeDrive.add("a.bin", ad, size=10, md5="a")
        bd = FakeDrive.add("BobDir", "BOB_ROOT", mime=folder, owned=False, shared=True,
                           sharing_user={"emailAddress": "bob@x.com"},
                           permissions=[{"type": "user", "role": "reader", "emailAddress": "blocked@x.com"}])
        FakeDrive.add("b.bin", bd, size=10, md5="b")
        cd = FakeDrive.add("SkipDir", "ALICE_ROOT", mime=folder, owned=False, shared=True,
                           sharing_user={"emailAddress": "alice@x.com"})
        FakeDrive.add("s.bin", cd, size=10, md5="s")
        # File at top-level that user mistakenly tries to exclude with swm:d, swm-<loose.pdf>
        FakeDrive.add("loose.pdf", "ALICE_ROOT", mime="application/pdf", size=10, md5="l", owned=False, shared=True)

        ns_e2e, out_e2e = self._run("Plan and Start", source="swm:d, swm:sharedby<bob@x.com>, swm-<SkipDir, loose.pdf>", extra={
            'Job_Source = "Loaded job"': 'Job_Source = "New job"',
            'SWM_Shared_By = ""': 'SWM_Shared_By = "alice@x.com"',
        })
        self.assertEqual(self._dest_files(), ["AliceDir/a.bin"])
        self.assertIn("SWM param shared_by", out_e2e)
        warns = ns_e2e["_state"].get_latest_job()["options"]["shared_with_me"]["warnings"]
        self.assertTrue(any("loose.pdf" in w for w in warns))

        # Chained exclusion -to<blocked@x.com> drops BobDir while keeping AliceDir
        FakeDrive.reset()
        FakeDrive.add("DST", None, mime=folder, fid="DST")
        ad2 = FakeDrive.add("AliceDir", "ALICE_ROOT", mime=folder, owned=False, shared=True,
                            permissions=[{"type": "user", "role": "reader", "emailAddress": "ok@x.com"}])
        FakeDrive.add("a.bin", ad2, size=10, md5="a")
        bd2 = FakeDrive.add("BobDir", "BOB_ROOT", mime=folder, owned=False, shared=True,
                            permissions=[{"type": "user", "role": "reader", "emailAddress": "blocked@x.com"}])
        FakeDrive.add("b.bin", bd2, size=10, md5="b")
        self._run("Plan and Start", source="swm:d:-to<blocked@x.com>", extra={
            'Job_Source = "Loaded job"': 'Job_Source = "New job"',
        })
        self.assertEqual(self._dest_files(), ["AliceDir/a.bin"])


if __name__ == "__main__":
    unittest.main()
