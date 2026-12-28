import importlib.util
import io
import json
import os
import unittest
from contextlib import redirect_stdout

import test_destination_state as tds

NB_PATH = tds.NB_PATH

PDF_LIBS = all(importlib.util.find_spec(m) for m in ("reportlab", "arabic_reshaper", "bidi"))


def _pdf_cell_defs():
    nb = json.loads(NB_PATH.read_text(encoding="utf-8"))
    src = "".join(nb["cells"][2]["source"])
    assert src.startswith("#@title &nbsp;&nbsp;&nbsp;Transfer Report PDF")
    head, call = src.rsplit("\nxfm_create_transfer_report_pdf(", 1)
    return head


def _issue(i, status="FAILED", kind="md5_mismatch"):
    return {"relative_path": f"dir/file_{i}.bin", "name": f"file_{i}.bin", "size": 1000 + i, "status": status,
            "error_kind": kind if status == "FAILED" else None, "error_message": f"MD5 mismatch {i}",
            "permissions_status": "NONE", "batch_number": 1}


def _payload(n_issues=3, final=True):
    rep = {
        "generated_at": "2026-12-12T10:00:00+00:00", "job_id": 7, "status": "COMPLETED_WITH_ISSUES" if n_issues else "CONSISTENT_COMPLETE",
        "is_final": final, "is_consistent": not n_issues,
        "expected": {"total_items": 200, "copyable_items": 200, "manual_review_items": 0, "total_size_bytes": 2000, "total_size_human": "1.95 KB"},
        "transferred": {"completed_items": 200 - n_issues, "verified_items": 190 - n_issues, "copied_unverified_items": 10, "pending_items": 0,
                        "deferred_api_items": 0, "failed_items": n_issues, "manual_review_items": 0, "transferred_size_bytes": 1900,
                        "verified_size_bytes": 1800, "remaining_size_bytes": 100, "size_delta_bytes": 100, "size_coverage_pct": 95.0,
                        "item_coverage_pct": 98.5},
        "checks": {"passed": {"checksum": {"items": 150, "bytes": 1500}, "size": {"items": 37, "bytes": 300},
                              "metadata_only": {"items": 0, "bytes": 0}, "not_verified": {"items": 10, "bytes": 100}},
                   "failed_items": n_issues, "failed_by_reason": {"md5_mismatch": n_issues} if n_issues else {},
                   "retry_pending_items": 0, "manual_review_items": 0, "size_matches_baseline": False, "items_match_baseline": False},
        "throughput": {"runs": 2, "copy_seconds": 60, "copied_items": 200, "copied_bytes": 2000, "avg_mb_per_sec": 1.5, "throttle_events": 0},
        "sharing": {"items_with_shares": 0, "applied": 0, "partial": 0, "failed": 0, "pending": 0},
        "batches": {"total_batches": 2, "done_batches": 2, "failed_batches": 0, "running_batches": 0, "planned_batches": 0},
        "error_count": n_issues, "error_files": [_issue(i) for i in range(n_issues)],
        "file_types": {
            "types": [{"key": "video", "items": 20, "bytes": 1200, "planned_items": 20, "planned_bytes": 1200},
                      {"key": "image", "items": 140, "bytes": 600, "planned_items": 143, "planned_bytes": 680},
                      {"key": "google", "items": 37, "bytes": 100, "planned_items": 37, "planned_bytes": 120}],
            "formats": [{"key": ".jpg", "items": 140, "bytes": 600, "planned_items": 143, "planned_bytes": 680},
                        {"key": "google:document", "items": 30, "bytes": 80, "planned_items": 30, "planned_bytes": 100},
                        {"key": ".mp4", "items": 20, "bytes": 1200, "planned_items": 20, "planned_bytes": 1200},
                        {"key": "google:spreadsheet", "items": 6, "bytes": 20, "planned_items": 6, "planned_bytes": 20},
                        {"key": "google:jam", "items": 1, "bytes": 0, "planned_items": 1, "planned_bytes": 0}],
        },
    }
    return {"report_type": "FINAL_JOB_REPORT", "generated_at": rep["generated_at"], "job_id": 7, "source_root": "SRC",
            "dest_root": "DST", "options": {}, "consistency_report": rep}


class ReportPdfTests(unittest.TestCase):
    setUp = tds.DestinationStateTests.setUp
    tearDown = tds.DestinationStateTests.tearDown
    _run = tds.DestinationStateTests._run
    _source_tree = tds.DestinationStateTests._source_tree

    def _pdf(self, ns=None):
        ns = ns if ns is not None else dict(self.ns)
        exec(compile(_pdf_cell_defs(), "cell2.py", "exec"), ns)
        builds = []

        def fake_build(payload, language, out_path, limit=None, fonts=None):
            builds.append({"payload": payload, "language": language, "out": out_path, "limit": limit})
            with open(out_path, "wb") as f:
                f.write(b"%PDF-fake")
            return out_path

        ns["_xfm_build_pdf_real"] = ns["_xfm_build_pdf"]
        ns["_xfm_build_pdf"] = fake_build
        return ns, builds

    def _call(self, ns, *args, **kw):
        buf = io.StringIO()
        with redirect_stdout(buf):
            res = ns["xfm_create_transfer_report_pdf"](*args, **kw)
        return res, buf.getvalue()

    def test_form_and_cell_position(self):
        src = _pdf_cell_defs()
        self.assertIn('Report_From = "Loaded job" #@param ["Loaded job", "Destination folder", "Report file"]', src)
        self.assertIn('Language = "Arabic" #@param ["Arabic", "English"]', src)
        self.assertIn('Save_To_Destination = True #@param {type:"boolean"}', src)
        self.assertNotIn("Output_PDF", src)

    def test_save_pdf_to_destination_drive_and_mounted_path(self):
        # 1) Drive folder destination (reuses _DestStateStore/.xfilemanager)
        self._source_tree(2)
        ns, _ = self._run("Plan and Start", batch_size=100)
        ns, _ = self._pdf(ns)
        out_path, log = self._call(ns, "Loaded job", "Arabic", save_to_destination=True)
        self.assertIn("[PDF] Saved copy to destination: DST/.xfilemanager/", log)
        hidden = [f for f in tds.FakeDrive.store.values() if f["name"] == ".xfilemanager" and "DST" in f["parents"]][0]
        pdf_name = os.path.basename(out_path)
        uploaded = [f for f in tds.FakeDrive.store.values() if hidden["id"] in f["parents"] and f["name"] == pdf_name]
        self.assertEqual(len(uploaded), 1)
        self.assertEqual(uploaded[0]["mimeType"], "application/pdf")
        self.assertEqual(uploaded[0]["data"], b"%PDF-fake")

        # 2) Mounted / local directory destination
        mount_dst = os.path.join(self.tmp.name, "mounted_dst")
        os.makedirs(mount_dst, exist_ok=True)
        out2, log2 = self._call(ns, "Loaded job", "English", destination=mount_dst, save_to_destination=True)
        dst_pdf = os.path.join(mount_dst, ".xfilemanager", os.path.basename(out2))
        self.assertTrue(os.path.isfile(dst_pdf))
        self.assertIn("[PDF] Saved copy to destination:", log2)

    def test_loaded_job_builds_from_current_state(self):
        self._source_tree(3)
        ns, _ = self._run("Plan and Start", batch_size=100)
        ns, builds = self._pdf(ns)
        out = os.path.join(self.tmp.name, "r.pdf")
        res, log = self._call(ns, "Loaded job", "Arabic", output_pdf=out)
        self.assertEqual(res, out)
        self.assertEqual(builds[0]["language"], "Arabic")
        self.assertEqual(builds[0]["payload"]["job_id"], ns["_state"].get_latest_job()["id"])
        self.assertEqual(builds[0]["payload"]["consistency_report"]["status"], "CONSISTENT_COMPLETE")
        self.assertIn("[PDF] Report saved:", log)

    def test_loaded_job_from_state_file_without_cell1(self):
        self._source_tree(2)
        self._run("Plan and Start", batch_size=100)
        ns = dict(self.ns)
        ns["Migration_JSON_Path"] = self.state_path
        ns, builds = self._pdf(ns)
        self._call(ns, "Loaded job", "Arabic")
        job = builds[0]["payload"]
        started = job["job_created_at"][:16].replace("T", "_").replace(":", "")
        self.assertEqual(builds[0]["out"], os.path.join(self.tmp.name, f"transfer_report_{job['job_uid']}_{started}_ar.pdf"))

    def test_report_file_default_local_path_and_state_file(self):
        self._source_tree(2)
        ns, _ = self._run("Plan and Start", batch_size=100)
        ns, builds = self._pdf(ns)
        _, log = self._call(ns, "Report file", "English")
        self.assertIn("migration_report.json", log)
        self.assertTrue(builds[0]["payload"]["consistency_report"]["is_final"])
        self._call(ns, "Report file", "English", report_json=self.state_path)
        self.assertEqual(builds[1]["payload"]["job_id"], 1)

    def test_report_file_rejects_other_json(self):
        p = os.path.join(self.tmp.name, "other.json")
        with open(p, "w", encoding="utf-8") as f:
            json.dump({"hello": 1}, f)
        ns, _ = self._pdf()
        with self.assertRaisesRegex(ValueError, "not a transfer report"):
            self._call(ns, "Report file", "English", report_json=p)

    def test_destination_by_id_in_fresh_runtime(self):
        self._source_tree(3)
        ns, _ = self._run("Plan and Start", batch_size=100)
        uid = ns["_state"].get_latest_job()["uid"]
        os.remove(self.state_path)
        for f in os.listdir(self.tmp.name):
            os.remove(os.path.join(self.tmp.name, f))
        ns, _ = self._run("Show Unverified", source="", destination="")
        ns, builds = self._pdf(ns)
        _, log = self._call(ns, "Destination folder", "English", destination="DST")
        self.assertIn(f"transfer_report_{uid}.json", log)
        self.assertEqual(builds[0]["payload"]["consistency_report"]["status"], "CONSISTENT_COMPLETE")
        self.assertEqual(os.path.basename(builds[0]["out"])[:len(f"transfer_report_{uid}_")], f"transfer_report_{uid}_")
        self.assertTrue(builds[0]["out"].endswith("_en.pdf"))

    def test_destination_mounted_path_needs_no_drive_client(self):
        hidden = os.path.join(self.tmp.name, "Dest", ".xfilemanager")
        os.makedirs(hidden)
        with open(os.path.join(hidden, "transfer_report_abc.json"), "w", encoding="utf-8") as f:
            json.dump(_payload(2), f)
        ns, builds = self._pdf()
        self._call(ns, "Destination folder", "English", destination=os.path.join(self.tmp.name, "Dest"),
                   output_pdf=os.path.join(self.tmp.name, "m.pdf"))
        self.assertEqual(builds[0]["payload"]["job_id"], 7)

    def test_old_report_without_start_time_takes_it_from_saved_job_state(self):
        self._source_tree(2)
        ns, _ = self._run("Plan and Start", batch_size=100)
        job = ns["_state"].get_latest_job()
        hidden = os.path.join(self.tmp.name, "Dest", ".xfilemanager")
        os.makedirs(hidden)
        old = _payload(1)
        with open(os.path.join(hidden, f"transfer_report_{job['uid']}.json"), "w", encoding="utf-8") as f:
            json.dump(old, f)
        with open(os.path.join(hidden, f"job_state_{job['uid']}.json.gz"), "wb") as f:
            f.write(ns["_state"].job_payload_bytes(job["id"]))
        ns2 = dict(self.ns)
        ns2["Migration_JSON_Path"] = self.state_path
        ns2, builds = self._pdf(ns2)
        self._call(ns2, "Destination folder", "Arabic", destination=os.path.join(self.tmp.name, "Dest"))
        started = job["created_at"][:16].replace("T", "_").replace(":", "")
        self.assertTrue(builds[0]["out"].endswith(f"transfer_report_{job['uid']}_{started}_ar.pdf"), builds[0]["out"])

    def test_cell_works_when_notebook_redefines_zip(self):
        nb = json.loads(NB_PATH.read_text(encoding="utf-8"))
        self.assertIn("\ndef zip(", "".join(nb["cells"][0]["source"]))

        def notebook_zip(*a, **k):
            raise AssertionError("notebook zip() called")

        ns = dict(self.ns)
        ns["zip"] = notebook_zip
        ns, builds = self._pdf(ns)
        p = os.path.join(self.tmp.name, "r.json")
        with open(p, "w", encoding="utf-8") as f:
            json.dump(_payload(2), f)
        self._call(ns, "Report file", "Arabic", report_json=p, output_pdf=os.path.join(self.tmp.name, "z.pdf"))
        self.assertEqual(len(builds), 1)
        if PDF_LIBS:
            ns["_xfm_build_pdf"] = ns["_xfm_build_pdf_real"]
            ns["_xfm_build_pdf"](_payload(2), "Arabic", os.path.join(self.tmp.name, "z_real.pdf"))

    def test_destination_id_without_cell1_asks_to_run_it(self):
        ns, _ = self._pdf()
        with self.assertRaisesRegex(ValueError, "run Cell 1 once"):
            self._call(ns, "Destination folder", "English", destination="1AbCdEf")

    def test_more_than_100_issues_warns_and_creates_nothing_without_widgets(self):
        p = os.path.join(self.tmp.name, "big.json")
        with open(p, "w", encoding="utf-8") as f:
            json.dump(_payload(101), f)
        ns, builds = self._pdf()
        res, log = self._call(ns, "Report file", "English", report_json=p)
        self.assertIsNone(res)
        self.assertEqual(builds, [])
        self.assertIn("Warning: 101 files have issues", log)

        with open(p, "w", encoding="utf-8") as f:
            json.dump(_payload(100), f)
        self._call(ns, "Report file", "English", report_json=p, output_pdf=os.path.join(self.tmp.name, "b.pdf"))
        self.assertIsNone(builds[0]["limit"])

    def test_more_than_100_issues_buttons_choose_limit(self):
        ns, builds = self._pdf()
        calls = []
        ns["_xfm_ask_long_list"] = lambda n, build: calls.append(n) or build(ns["XFM_PDF_FAILED_LIST_WARN"])
        p = os.path.join(self.tmp.name, "big.json")
        with open(p, "w", encoding="utf-8") as f:
            json.dump(_payload(150), f)
        self._call(ns, "Report file", "English", report_json=p, output_pdf=os.path.join(self.tmp.name, "c.pdf"))
        self.assertEqual(calls, [150])
        self.assertEqual(builds[0]["limit"], 100)

    def test_consistency_score_and_issue_rows(self):
        ns, _ = self._pdf()
        rep = _payload(3)["consistency_report"]
        sc = ns["xfm_consistency_score"](rep)
        self.assertEqual((sc["planned"], sc["checked"], sc["unchecked"], sc["failed"], sc["value"]), (200, 187, 10, 3, 93.5))
        rep["error_files"].append({"relative_path": "x", "status": "VERIFIED", "permissions_status": "PARTIAL", "permissions_error": "e"})
        rows = ns["xfm_issue_rows"](rep)
        self.assertEqual([r["status"] for r in rows], ["FAILED", "FAILED", "FAILED", "SHARING_PARTIAL"])
        self.assertIsNone(ns["xfm_consistency_score"]({})["value"])

    def test_classify_file_format(self):
        c = self.ns["classify_file_format"]
        self.assertEqual(c("Clip.MP4", "video/mp4"), ("video", ".mp4"))
        self.assertEqual(c("IMG_1.heic", "application/octet-stream"), ("image", ".heic"))
        self.assertEqual(c("report.docx", None), ("document", ".docx"))
        self.assertEqual(c("budget.xlsx", None), ("spreadsheet", ".xlsx"))
        self.assertEqual(c("Plan", "application/vnd.google-apps.document"), ("google", "google:document"))
        self.assertEqual(c("Data.xlsx", "application/vnd.google-apps.spreadsheet"), ("google", "google:spreadsheet"))
        self.assertEqual(c("README", "text/plain"), ("document", ""))
        self.assertEqual(c(".bashrc", None), ("other", ""))
        self.assertEqual(c("scan", "image/png"), ("image", ""))
        self.assertEqual(c("name.with spaces", None), ("other", ""))
        self.assertEqual(c("a.tar.gz", None), ("archive", ".gz"))
        self.assertEqual(self.ns["xfm_format_label"]("google:form"), "Google Forms")
        self.assertEqual(self.ns["xfm_format_label"]("google:vid"), "Google file (vid)")
        self.assertEqual(self.ns["xfm_format_label"](""), "No extension")

    def test_summarize_file_types(self):
        items = [
            {"name": "a.mp4", "size": 100, "status": "VERIFIED"},
            {"name": "b.mp4", "size": 50, "status": "PENDING"},
            {"name": "c.jpg", "size": 10, "status": "COPIED_UNVERIFIED"},
            {"name": "d.JPG", "size": 5, "status": "FAILED"},
            {"name": "Doc", "mime_type": "application/vnd.google-apps.document", "status": "VERIFIED"},
            {"name": "link", "mime_type": "application/vnd.google-apps.shortcut", "status": "MANUAL_REVIEW"},
        ]
        ft = self.ns["summarize_file_types"](items)
        types = {r["key"]: r for r in ft["types"]}
        self.assertEqual([r["key"] for r in ft["types"]], ["video", "image", "google"])
        self.assertEqual((types["video"]["items"], types["video"]["bytes"], types["video"]["planned_items"], types["video"]["planned_bytes"]),
                         (1, 100, 2, 150))
        self.assertEqual((types["image"]["items"], types["image"]["planned_items"]), (1, 2))
        self.assertEqual([r["key"] for r in ft["formats"]], [".jpg", ".mp4", "google:document"])
        folded = self.ns["summarize_file_types"](items, format_limit=2)["formats"]
        self.assertEqual([r["key"] for r in folded], [".jpg", "*"])
        self.assertEqual((folded[1]["formats"], folded[1]["items"], folded[1]["planned_items"]), (2, 2, 3))

    def test_report_and_cell1_output_have_bytes_and_file_types(self):
        FakeDrive = tds.FakeDrive
        FakeDrive.add("SRC", None, mime="application/vnd.google-apps.folder", fid="SRC")
        FakeDrive.add("DST", None, mime="application/vnd.google-apps.folder", fid="DST")
        for name, size in (("a.mp4", 4000), ("b.MP4", 3000), ("c.jpg", 200), ("notes", 7)):
            FakeDrive.add(name, "SRC", size=size, md5=f"m_{name}")
        ns, out = self._run("Plan and Start", batch_size=100)
        rep = ns["_state"].get_consistency_report()
        types = {r["key"]: (r["items"], r["bytes"]) for r in rep["file_types"]["types"]}
        self.assertEqual(types, {"video": (2, 7000), "image": (1, 200), "other": (1, 7)})
        self.assertEqual([(r["key"], r["items"]) for r in rep["file_types"]["formats"]], [(".mp4", 2), ("", 1), (".jpg", 1)])
        self.assertIn("7,207 / 7,207", out)
        self.assertIn("Video 2/2 (6.84 KB)", out)
        self.assertIn(".mp4 2, No extension 1, .jpg 1", out)
        with open(os.path.join(self.tmp.name, "migration_report.json"), encoding="utf-8") as f:
            self.assertIn("file_types", json.load(f)["consistency_report"])

    def test_format_rows_fold_past_limit(self):
        ns, _ = self._pdf()
        rep = _payload(0)["consistency_report"]
        self.assertEqual(len(ns["xfm_format_rows"](rep)), 5)
        rows = ns["xfm_format_rows"](rep, limit=3)
        self.assertEqual([r["key"] for r in rows], [".jpg", "google:document", "*"])
        self.assertEqual((rows[2]["formats"], rows[2]["items"], rows[2]["bytes"]), (3, 27, 1220))
        self.assertEqual(ns["xfm_format_rows"]({}), [])

    def test_both_languages_have_every_string(self):
        ns, _ = self._pdf()
        for table in ("_XFM_PDF_STRINGS", "_XFM_PDF_REASONS", "_XFM_PDF_ITEM_STATUS", "_XFM_PDF_FILE_TYPES", "_XFM_PDF_GOOGLE_FORMATS"):
            for key, pair in ns[table].items():
                self.assertEqual(len(pair), 2, key)
                self.assertTrue(all(pair), key)
        for key, (label, meaning, _) in ns["_XFM_PDF_STATUS"].items():
            self.assertTrue(all(label) and all(meaning), key)
        self.assertEqual(set(ns["_XFM_PDF_FILE_TYPES"]), set(ns["XFM_FILE_TYPE_ORDER"]))
        self.assertEqual(set(ns["_XFM_PDF_GOOGLE_FORMATS"]), set(ns["XFM_GOOGLE_FORMAT_LABELS"]))

    @unittest.skipUnless(PDF_LIBS, "reportlab, arabic-reshaper and python-bidi are not installed")
    def test_real_pdf_in_english_and_arabic(self):
        ns = dict(self.ns)
        exec(compile(_pdf_cell_defs(), "cell2.py", "exec"), ns)
        payload = _payload(120)
        payload["consistency_report"]["error_files"][0]["relative_path"] = "تقارير/الربع الأول/ميزانية (نهائي).xlsx"
        for lang in ("English", "Arabic"):
            out = os.path.join(self.tmp.name, f"r_{lang}.pdf")
            ns["_xfm_build_pdf"](payload, lang, out, limit=100)
            with open(out, "rb") as f:
                self.assertEqual(f.read(5), b"%PDF-")
            self.assertGreater(os.path.getsize(out), 10000)
        old = _payload(0)
        del old["consistency_report"]["file_types"]
        ns["_xfm_build_pdf"](old, "Arabic", os.path.join(self.tmp.name, "r_old.pdf"))

    @unittest.skipUnless(PDF_LIBS, "reportlab, arabic-reshaper and python-bidi are not installed")
    def test_bidi_mirrors_brackets_and_keeps_numbers_in_order(self):
        ns = dict(self.ns)
        exec(compile(_pdf_cell_defs(), "cell2.py", "exec"), ns)
        fonts = ns["_xfm_register_fonts"]()
        tx = ns["_XfmBidiText"](fonts, rtl=True)
        vis = tx.visual("الملفات (41)", "R")
        self.assertTrue(vis.startswith("(41) "), vis)
        vis = tx.visual("حجم ⁦2026-12-12 13:11 UTC⁩", "R")
        self.assertTrue(vis.startswith("2026-12-12 13:11 UTC "), vis)
        self.assertEqual(tx.visual("Plain (text)", "L"), "Plain (text)")
