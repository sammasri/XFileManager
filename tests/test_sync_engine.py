"""Unit and integration tests for migration.sync_engine and migration.sync_local_adapter."""

from __future__ import annotations

import hashlib
import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout

from migration.sync_engine import (
    ActionOp,
    ActionResult,
    BaselineEntry,
    BaselineState,
    BothModifiedPolicy,
    DeletePolicy,
    DestMovedPolicy,
    DestOnlyModifiedPolicy,
    EditClassification,
    FileRecord,
    InitialCollisionPolicy,
    LinkPolicy,
    MoveDirection,
    MovePolicy,
    OriginOnlyModifiedPolicy,
    SamePathCompareMode,
    SideManifest,
    SourceMovedPolicy,
    SyncConfig,
    SyncEngine,
    SyncMode,
    SyncSession,
    TwoWayDeletePolicy,
    plan_from_json_payload,
    resolve_move_sequence,
)
from migration.sync_local_adapter import (
    LocalSyncAdapter,
    LocalSyncStore,
    compute_full_hash,
    compute_partial_hash,
    main as cli_main,
)


def _sim_execute_moves(
    initial: dict[str, bytes],
    steps: list[tuple[str, str, int, object, object, str, bool]],
    case_sensitive: bool = True,
) -> dict[str, bytes]:
    """Simulate move steps in memory, raising on any clobber or missing source."""
    state = dict(initial)

    def _find_key(path: str) -> str | None:
        if case_sensitive:
            return path if path in state else None
        fold = path.casefold()
        for k in state:
            if k.casefold() == fold:
                return k
        return None

    for src, dst, *_ in steps:
        sk = _find_key(src)
        if sk is None:
            raise AssertionError(f"Missing move source {src!r}; current keys={sorted(state)}")
        dk = _find_key(dst)
        if dk is not None:
            raise AssertionError(f"Move {src!r} -> {dst!r} would clobber existing {dk!r}")
        payload = state.pop(sk)
        state[dst] = payload
    return state


def _write_file(root: str, rel: str, content: bytes, mtime: float | None = None) -> str:
    full = os.path.join(root, *rel.split("/"))
    os.makedirs(os.path.dirname(full), exist_ok=True)
    with open(full, "wb") as f:
        f.write(content)
    if mtime is not None:
        os.utime(full, (mtime, mtime))
    return full


def _read_file(root: str, rel: str) -> bytes:
    full = os.path.join(root, *rel.split("/"))
    with open(full, "rb") as f:
        return f.read()


class TestPureCoreLazyHashingAndAnalysis(unittest.TestCase):
    """Zero-I/O tests of multi-stage lazy hashing and identical-file clustering."""

    def test_lazy_hash_protocol_skips_unique_sizes_and_filters_partials(self) -> None:
        # 5 files:
        # - unique_a.bin (111 B) and unique_b.bin (222 B): unique sizes -> NEVER hashed!
        # - diff_partial_a.bin (500 B) and diff_partial_b.bin (500 B): same size, different partial -> NEVER full-hashed!
        # - twin_a.bin (900 B) and sub/renamed_b.bin (900 B): same size + same partial -> full-hashed -> matched!
        ma = SideManifest(
            side="A",
            files=[
                FileRecord("unique_a.bin", size=111, mtime=100.0),
                FileRecord("diff_partial_a.bin", size=500, mtime=100.0),
                FileRecord("docs/twin_a.bin", size=900, mtime=100.0),
            ],
        )
        mb = SideManifest(
            side="B",
            files=[
                FileRecord("unique_b.bin", size=222, mtime=200.0),
                FileRecord("diff_partial_b.bin", size=500, mtime=200.0),
                FileRecord("archive/2025/renamed_b.bin", size=900, mtime=999.0),
            ],
        )
        session = SyncSession(ma, mb, SyncConfig(mode=SyncMode.MIRROR))

        # Stage 2: partial hash request should EXCLUDE unique_a.bin & unique_b.bin
        req1 = session.next_hash_request()
        self.assertEqual(req1.stage, "partial")
        self.assertEqual(req1.needed_a, ["diff_partial_a.bin", "docs/twin_a.bin"])
        self.assertEqual(req1.needed_b, ["archive/2025/renamed_b.bin", "diff_partial_b.bin"])

        session.provide_hashes(
            "partial",
            hashes_a={"diff_partial_a.bin": "p_diff_1", "docs/twin_a.bin": "p_same"},
            hashes_b={"diff_partial_b.bin": "p_diff_2", "archive/2025/renamed_b.bin": "p_same"},
        )

        # Stage 3: full hash request should ONLY ask for the partial-hash survivors!
        req2 = session.next_hash_request()
        self.assertEqual(req2.stage, "full")
        self.assertEqual(req2.needed_a, ["docs/twin_a.bin"])
        self.assertEqual(req2.needed_b, ["archive/2025/renamed_b.bin"])

        session.provide_hashes(
            "full",
            hashes_a={"docs/twin_a.bin": "h_identical_900"},
            hashes_b={"archive/2025/renamed_b.bin": "h_identical_900"},
            checksum_algo="blake2b",
        )

        # Stage done: no more hashes requested
        req3 = session.next_hash_request()
        self.assertTrue(req3.is_empty)

        report = session.analyze()
        self.assertEqual(len(report.cross_location_clusters), 1)
        cluster = report.cross_location_clusters[0]
        self.assertEqual(
            cluster.suggested_moves,
            [("archive/2025/renamed_b.bin", "docs/twin_a.bin")],
        )
        self.assertEqual(report.stats["estimated_bytes_saved_by_moves"], 900)

    def test_prepopulated_checksums_require_zero_hash_requests(self) -> None:
        # Simulates Google Drive API manifests that already provide md5Checksum
        ma = SideManifest(
            side="A",
            files=[FileRecord("folder/a.jpg", size=4096, mtime=10.0, checksum="md5_aaa", checksum_algo="md5")],
        )
        mb = SideManifest(
            side="B",
            files=[FileRecord("old/img.jpg", size=4096, mtime=99.0, checksum="md5_aaa", checksum_algo="md5")],
        )
        session = SyncSession(ma, mb, SyncConfig(mode=SyncMode.MIRROR))
        self.assertTrue(session.next_hash_request().is_empty)
        plan = session.build_plan()
        moves = [a for a in plan.actions if a.op == ActionOp.MOVE]
        copies = [a for a in plan.actions if a.op == ActionOp.COPY]
        deletes = [a for a in plan.actions if a.op == ActionOp.DELETE]
        self.assertEqual(len(moves), 1)
        self.assertEqual((moves[0].src_path, moves[0].dst_path), ("old/img.jpg", "folder/a.jpg"))
        self.assertEqual(len(copies), 0)
        self.assertEqual(len(deletes), 0)

    def test_zero_byte_empty_files_never_cross_matched_as_moves(self) -> None:
        ma = SideManifest(side="A", files=[FileRecord("a/__init__.py", size=0)])
        mb = SideManifest(side="B", files=[FileRecord("b/__init__.py", size=0)])
        session = SyncSession(ma, mb, SyncConfig(mode=SyncMode.MIRROR))
        report = session.analyze()
        self.assertEqual(report.cross_location_clusters, [])
        plan = session.build_plan(report)
        self.assertEqual([a for a in plan.actions if a.op == ActionOp.MOVE], [])
        self.assertEqual(len([a for a in plan.actions if a.op == ActionOp.COPY]), 1)
        self.assertEqual(len([a for a in plan.actions if a.op == ActionOp.DELETE]), 1)

    def test_many_to_many_duplicates_pins_in_place_and_uses_path_affinity(self) -> None:
        # Hash H exists in:
        #   A: keep/same.txt (in-place!), proj/sub/report.pdf, new_dir/extra.pdf
        #   B: keep/same.txt (pinned!), old/sub/report.pdf (same name -> should move to proj/sub/report.pdf!)
        ma = SideManifest(
            side="A",
            files=[
                FileRecord("keep/same.txt", size=50, checksum="H"),
                FileRecord("proj/sub/report.pdf", size=50, checksum="H"),
                FileRecord("new_dir/extra.pdf", size=50, checksum="H"),
            ],
        )
        mb = SideManifest(
            side="B",
            files=[
                FileRecord("keep/same.txt", size=50, checksum="H"),
                FileRecord("old/sub/report.pdf", size=50, checksum="H"),
            ],
        )
        session = SyncSession(ma, mb, SyncConfig(mode=SyncMode.MIRROR))
        plan = session.build_plan()

        moves = [(a.src_path, a.dst_path) for a in plan.actions if a.op == ActionOp.MOVE]
        copies = [(a.src_path, a.dst_path) for a in plan.actions if a.op == ActionOp.COPY]
        self.assertEqual(moves, [("old/sub/report.pdf", "proj/sub/report.pdf")])
        self.assertEqual(copies, [("new_dir/extra.pdf", "new_dir/extra.pdf")])


class TestPureCoreModesAndEditMatrix(unittest.TestCase):
    """Tests for Mirror/Two-Way/Transfer modes and BOTH_MODIFIED / B_ONLY_MODIFIED policies."""

    def test_origin_side_b_flips_authority(self) -> None:
        ma = SideManifest(side="A", files=[FileRecord("extra_on_a.txt", size=10, checksum="h1")])
        mb = SideManifest(side="B", files=[FileRecord("from_b.txt", size=20, checksum="h2")])
        cfg = SyncConfig(mode=SyncMode.MIRROR, origin_side="B")
        _, plan = SyncEngine().plan(ma, mb, cfg)
        copies = [a for a in plan.actions if a.op == ActionOp.COPY]
        deletes = [a for a in plan.actions if a.op == ActionOp.DELETE]
        self.assertEqual(len(copies), 1)
        self.assertEqual((copies[0].source_side, copies[0].side, copies[0].dst_path), ("B", "A", "from_b.txt"))
        self.assertEqual(len(deletes), 1)
        self.assertEqual((deletes[0].side, deletes[0].src_path), ("A", "extra_on_a.txt"))

    def test_transfer_skip_analysis_copies_directly_and_preserves_extras(self) -> None:
        ma = SideManifest(side="A", files=[FileRecord("new/a.bin", size=100, checksum="H")])
        mb = SideManifest(
            side="B",
            files=[
                FileRecord("old/b.bin", size=100, checksum="H"),
                FileRecord("extra.txt", size=50, checksum="E"),
            ],
        )
        # With enable_analysis=False in transfer mode -> no moves, direct copy, extras kept
        cfg_skip = SyncConfig(mode=SyncMode.TRANSFER, enable_analysis=False)
        _, plan_skip = SyncEngine().plan(ma, mb, cfg_skip)
        self.assertEqual([a for a in plan_skip.actions if a.op == ActionOp.MOVE], [])
        self.assertEqual([a for a in plan_skip.actions if a.op == ActionOp.DELETE], [])
        self.assertEqual(len([a for a in plan_skip.actions if a.op == ActionOp.COPY]), 1)

        # With default enable_analysis=True in transfer mode -> moves identical twin, keeps extra.txt
        cfg_default = SyncConfig(mode=SyncMode.TRANSFER)
        _, plan_def = SyncEngine().plan(ma, mb, cfg_default)
        moves = [(a.src_path, a.dst_path) for a in plan_def.actions if a.op == ActionOp.MOVE]
        self.assertEqual(moves, [("old/b.bin", "new/a.bin")])
        self.assertEqual([a for a in plan_def.actions if a.op == ActionOp.DELETE], [])
        self.assertEqual([a for a in plan_def.actions if a.op == ActionOp.COPY], [])

    def test_both_modified_policies(self) -> None:
        baseline = BaselineState(
            entries={"doc.txt": BaselineEntry("doc.txt", size=10, checksum="H0", mtime_a=100.0, mtime_b=100.0)}
        )
        ma = SideManifest(side="A", files=[FileRecord("doc.txt", size=15, mtime=200.0, checksum="H_A")])
        mb = SideManifest(side="B", files=[FileRecord("doc.txt", size=30, mtime=300.0, checksum="H_B")])

        # 1. Default: OVERWRITE_B_WITH_ORIGIN
        _, p_ow = SyncEngine().plan(
            ma, mb, SyncConfig(mode=SyncMode.TWO_WAY, conflict_timestamp="20261228-120000"), baseline
        )
        self.assertEqual(p_ow.analysis.modified_same_path[0].classification, EditClassification.BOTH_MODIFIED)
        copies = [a for a in p_ow.actions if a.op == ActionOp.COPY]
        self.assertEqual(len(copies), 1)
        self.assertEqual((copies[0].source_side, copies[0].side, copies[0].dst_path), ("A", "B", "doc.txt"))

        # 2. KEEP_BOTH_RENAME_B (two_way propagates renamed B conflict copy to Origin too)
        _, p_kb = SyncEngine().plan(
            ma,
            mb,
            SyncConfig(
                mode=SyncMode.TWO_WAY,
                both_modified_policy=BothModifiedPolicy.KEEP_BOTH_RENAME_B,
                conflict_timestamp="20261228-120000",
            ),
            baseline,
        )
        renames = [a for a in p_kb.actions if a.op == ActionOp.RENAME_CONFLICT]
        copies = [a for a in p_kb.actions if a.op == ActionOp.COPY]
        self.assertEqual(len(renames), 1)
        self.assertEqual((renames[0].side, renames[0].src_path, renames[0].dst_path), ("B", "doc.txt", "doc.conflict-B-20261228-120000.txt"))
        self.assertEqual(len(copies), 2)
        copy_specs = {(c.source_side, c.side, c.src_path, c.dst_path) for c in copies}
        self.assertIn(("A", "B", "doc.txt", "doc.txt"), copy_specs)
        self.assertIn(("B", "A", "doc.conflict-B-20261228-120000.txt", "doc.conflict-B-20261228-120000.txt"), copy_specs)

        # 3. KEEP_BOTH_RENAME_ORIGIN (two_way: renames A first, then copies renamed A -> B and B -> A)
        _, p_ko = SyncEngine().plan(
            ma,
            mb,
            SyncConfig(
                mode=SyncMode.TWO_WAY,
                both_modified_policy=BothModifiedPolicy.KEEP_BOTH_RENAME_ORIGIN,
                conflict_timestamp="20261228-120000",
            ),
            baseline,
        )
        renames = [a for a in p_ko.actions if a.op == ActionOp.RENAME_CONFLICT]
        copies = [a for a in p_ko.actions if a.op == ActionOp.COPY]
        self.assertEqual((renames[0].side, renames[0].src_path, renames[0].dst_path), ("A", "doc.txt", "doc.conflict-A-20261228-120000.txt"))
        copy_specs = {(c.source_side, c.side, c.src_path, c.dst_path) for c in copies}
        self.assertIn(("A", "B", "doc.conflict-A-20261228-120000.txt", "doc.conflict-A-20261228-120000.txt"), copy_specs)
        self.assertIn(("B", "A", "doc.txt", "doc.txt"), copy_specs)

        # 4. PREFER_NEWER (B has mtime=300 > A mtime=200 -> B -> A in two_way)
        _, p_new = SyncEngine().plan(
            ma,
            mb,
            SyncConfig(mode=SyncMode.TWO_WAY, both_modified_policy=BothModifiedPolicy.PREFER_NEWER),
            baseline,
        )
        copies = [a for a in p_new.actions if a.op == ActionOp.COPY]
        self.assertEqual((copies[0].source_side, copies[0].side), ("B", "A"))

        # 5. PREFER_LARGER (B size=30 > A size=15 -> B -> A in two_way)
        _, p_lrg = SyncEngine().plan(
            ma,
            mb,
            SyncConfig(mode=SyncMode.TWO_WAY, both_modified_policy=BothModifiedPolicy.PREFER_LARGER),
            baseline,
        )
        copies = [a for a in p_lrg.actions if a.op == ActionOp.COPY]
        self.assertEqual((copies[0].source_side, copies[0].side), ("B", "A"))

        # 6. SKIP_AND_FLAG
        _, p_sk = SyncEngine().plan(
            ma,
            mb,
            SyncConfig(mode=SyncMode.TWO_WAY, both_modified_policy=BothModifiedPolicy.SKIP_AND_FLAG),
            baseline,
        )
        self.assertEqual([a.op for a in p_sk.actions], [ActionOp.MANUAL_REVIEW])

    def test_b_only_modified_defaults_and_custom_policies(self) -> None:
        # Origin A stayed at H0; Destination B edited to H_B!
        baseline = BaselineState(
            entries={"note.txt": BaselineEntry("note.txt", size=10, checksum="H0", mtime_a=100.0, mtime_b=100.0)}
        )
        ma = SideManifest(side="A", files=[FileRecord("note.txt", size=10, mtime=100.0, checksum="H0")])
        mb = SideManifest(side="B", files=[FileRecord("note.txt", size=25, mtime=500.0, checksum="H_B")])

        # Transfer default -> OVERWRITE_B_WITH_ORIGIN
        _, p_tr = SyncEngine().plan(ma, mb, SyncConfig(mode=SyncMode.TRANSFER), baseline)
        self.assertEqual(p_tr.analysis.modified_same_path[0].classification, EditClassification.B_ONLY_MODIFIED)
        c = [a for a in p_tr.actions if a.op == ActionOp.COPY][0]
        self.assertEqual((c.source_side, c.side), ("A", "B"))

        # Mirror default -> OVERWRITE_B_WITH_ORIGIN
        _, p_mi = SyncEngine().plan(ma, mb, SyncConfig(mode=SyncMode.MIRROR), baseline)
        c = [a for a in p_mi.actions if a.op == ActionOp.COPY][0]
        self.assertEqual((c.source_side, c.side), ("A", "B"))

        # Two-way default -> TAKE_B_VERSION (B -> A)
        _, p_tw = SyncEngine().plan(ma, mb, SyncConfig(mode=SyncMode.TWO_WAY), baseline)
        c = [a for a in p_tw.actions if a.op == ActionOp.COPY][0]
        self.assertEqual((c.source_side, c.side), ("B", "A"))

        # Transfer with explicit TAKE_B_VERSION -> writes B's version to Origin A!
        _, p_tb = SyncEngine().plan(
            ma,
            mb,
            SyncConfig(mode=SyncMode.TRANSFER, dest_only_modified_policy=DestOnlyModifiedPolicy.TAKE_B_VERSION),
            baseline,
        )
        c = [a for a in p_tb.actions if a.op == ActionOp.COPY][0]
        self.assertEqual((c.source_side, c.side), ("B", "A"))

        # Transfer with KEEP_BOTH_RENAME_B -> renames B's edited version and copies Origin A
        _, p_kb = SyncEngine().plan(
            ma,
            mb,
            SyncConfig(
                mode=SyncMode.TRANSFER,
                dest_only_modified_policy=DestOnlyModifiedPolicy.KEEP_BOTH_RENAME_B,
                conflict_timestamp="20261228-120000",
            ),
            baseline,
        )
        r = [a for a in p_kb.actions if a.op == ActionOp.RENAME_CONFLICT][0]
        c = [a for a in p_kb.actions if a.op == ActionOp.COPY][0]
        self.assertEqual((r.side, r.dst_path), ("B", "note.b-edited-20261228-120000.txt"))
        self.assertEqual((c.source_side, c.side, c.dst_path), ("A", "B", "note.txt"))

        # KEEP_B_UNTOUCHED -> SKIP
        _, p_ku = SyncEngine().plan(
            ma,
            mb,
            SyncConfig(mode=SyncMode.TRANSFER, dest_only_modified_policy=DestOnlyModifiedPolicy.KEEP_B_UNTOUCHED),
            baseline,
        )
        self.assertEqual([a.op for a in p_ku.actions], [ActionOp.SKIP])

    def test_two_way_deletions_and_mtime_only_diff(self) -> None:
        baseline = BaselineState(
            entries={
                "del_on_a.txt": BaselineEntry("del_on_a.txt", size=10, checksum="H1"),
                "del_on_b.txt": BaselineEntry("del_on_b.txt", size=10, checksum="H2"),
                "same.txt": BaselineEntry("same.txt", size=10, checksum="H3", mtime_a=100.0, mtime_b=100.0),
            }
        )
        ma = SideManifest(
            side="A",
            files=[
                FileRecord("del_on_b.txt", size=10, checksum="H2"),
                FileRecord("same.txt", size=10, mtime=500.0, checksum="H3"),
            ],
        )
        mb = SideManifest(
            side="B",
            files=[
                FileRecord("del_on_a.txt", size=10, checksum="H1"),
                FileRecord("same.txt", size=10, mtime=100.0, checksum="H3"),
            ],
        )

        _, plan = SyncEngine().plan(
            ma, mb, SyncConfig(mode=SyncMode.TWO_WAY, sync_mtime_when_identical=True), baseline
        )
        dels = {(a.side, a.src_path) for a in plan.actions if a.op == ActionOp.DELETE}
        mtimes = [(a.side, a.dst_path, a.mtime) for a in plan.actions if a.op == ActionOp.UPDATE_MTIME]
        self.assertEqual(dels, {("B", "del_on_a.txt"), ("A", "del_on_b.txt")})
        self.assertEqual(mtimes, [("B", "same.txt", 500.0)])
        self.assertEqual([a for a in plan.actions if a.op == ActionOp.COPY], [])

        # PROPAGATE_ORIGIN_ONLY: del_on_a propagates to B, del_on_b restores to B!
        _, plan_po = SyncEngine().plan(
            ma,
            mb,
            SyncConfig(mode=SyncMode.TWO_WAY, two_way_delete_policy=TwoWayDeletePolicy.PROPAGATE_ORIGIN_ONLY),
            baseline,
        )
        self.assertEqual(
            [(a.side, a.src_path) for a in plan_po.actions if a.op == ActionOp.DELETE],
            [("B", "del_on_a.txt")],
        )
        self.assertEqual(
            [(a.source_side, a.side, a.dst_path) for a in plan_po.actions if a.op == ActionOp.COPY],
            [("A", "B", "del_on_b.txt")],
        )


class TestPureCoreCyclesCollisionsAndSafety(unittest.TestCase):
    """Tests for move cycle resolution, case collisions, file<->dir transitions, safety guards, and JSON API."""

    def test_move_swap_ring_and_chain_resolution(self) -> None:
        # Swap a <-> b, 3-ring c -> d -> e -> c, chain x -> y -> z
        raw = [
            ("a.txt", "b.txt", 1, "h1", 0.0, "swap"),
            ("b.txt", "a.txt", 1, "h2", 0.0, "swap"),
            ("c.txt", "d.txt", 1, "h3", 0.0, "ring"),
            ("d.txt", "e.txt", 1, "h4", 0.0, "ring"),
            ("e.txt", "c.txt", 1, "h5", 0.0, "ring"),
            ("x.txt", "y.txt", 1, "h6", 0.0, "chain"),
            ("y.txt", "z.txt", 1, "h7", 0.0, "chain"),
        ]
        initial = {
            "a.txt": b"A",
            "b.txt": b"B",
            "c.txt": b"C",
            "d.txt": b"D",
            "e.txt": b"E",
            "x.txt": b"X",
            "y.txt": b"Y",
        }
        steps = resolve_move_sequence(raw, case_sensitive=True)
        final = _sim_execute_moves(initial, steps, case_sensitive=True)
        self.assertEqual(
            final,
            {
                "b.txt": b"A",
                "a.txt": b"B",
                "d.txt": b"C",
                "e.txt": b"D",
                "c.txt": b"E",
                "y.txt": b"X",
                "z.txt": b"Y",
            },
        )

    def test_case_only_rename_on_case_insensitive_side(self) -> None:
        steps = resolve_move_sequence(
            [("Report.pdf", "report.pdf", 10, "H", 0.0, "case")],
            case_sensitive=False,
        )
        self.assertEqual(len(steps), 2)
        self.assertTrue(steps[0][6])   # TEMP_MOVE
        self.assertFalse(steps[1][6])  # MOVE
        final = _sim_execute_moves({"Report.pdf": b"PDF"}, steps, case_sensitive=False)
        self.assertEqual(final, {"report.pdf": b"PDF"})

    def test_cross_side_case_collision_flags_manual_review(self) -> None:
        ma = SideManifest(
            side="A",
            case_sensitive=True,
            files=[
                FileRecord("README.md", size=10, checksum="H1"),
                FileRecord("readme.md", size=20, checksum="H2"),
            ],
        )
        mb = SideManifest(side="B", case_sensitive=False, files=[])
        _, plan = SyncEngine().plan(ma, mb, SyncConfig(mode=SyncMode.MIRROR))
        self.assertTrue(any(an.kind == "case_collision" for an in plan.analysis.anomalies))
        self.assertEqual(len([a for a in plan.actions if a.op == ActionOp.COPY]), 1)
        self.assertEqual(len([a for a in plan.actions if a.op == ActionOp.MANUAL_REVIEW]), 1)

    def test_dir_to_file_transition_with_moved_child(self) -> None:
        # B has directory foo/ containing foo/bar.txt (identical to A:moved/bar.txt)
        # A has regular file foo (identical to B:other.txt!)
        ma = SideManifest(
            side="A",
            files=[
                FileRecord("moved/bar.txt", size=50, checksum="H_BAR"),
                FileRecord("foo", size=80, checksum="H_FOO"),
            ],
        )
        mb = SideManifest(
            side="B",
            files=[
                FileRecord("foo", entry_type="dir"),
                FileRecord("foo/bar.txt", size=50, checksum="H_BAR"),
                FileRecord("other.txt", size=80, checksum="H_FOO"),
            ],
        )
        _, plan = SyncEngine().plan(ma, mb, SyncConfig(mode=SyncMode.MIRROR))
        ops = [(a.op, a.src_path, a.dst_path) for a in plan.actions]
        idx_move_bar = ops.index((ActionOp.MOVE, "foo/bar.txt", "moved/bar.txt"))
        idx_rm_foo_dir = ops.index((ActionOp.REMOVE_DIR, "foo", None))
        idx_move_other = ops.index((ActionOp.MOVE, "other.txt", "foo"))
        self.assertLess(idx_move_bar, idx_rm_foo_dir)
        self.assertLess(idx_rm_foo_dir, idx_move_other)

    def test_safety_fuse_zero_byte_guard_and_json_protocol(self) -> None:
        ma = SideManifest(side="A", files=[FileRecord("important.dat", size=0)])
        mb = SideManifest(
            side="B",
            files=[
                FileRecord("important.dat", size=5000, checksum="H_REAL"),
                FileRecord("x1.txt", size=10, checksum="H1"),
                FileRecord("x2.txt", size=10, checksum="H2"),
            ],
        )
        cfg = SyncConfig(
            mode=SyncMode.MIRROR,
            protect_against_empty_overwrite=True,
            max_delete_percent=50.0,
        )
        _, plan = SyncEngine().plan(ma, mb, cfg)
        self.assertTrue(plan.safety_blocked)
        self.assertTrue(any(a.op == ActionOp.MANUAL_REVIEW for a in plan.actions))

        # JSON protocol roundtrip
        payload = {
            "manifest_a": ma.to_dict(),
            "manifest_b": mb.to_dict(),
            "config": cfg.to_dict(),
            "require_hashes": False,
        }
        out = plan_from_json_payload(payload)
        self.assertEqual(out["status"], "planned")
        self.assertTrue(out["plan"]["safety_blocked"])

    def test_commit_results_preserves_baseline_on_failed_action(self) -> None:
        baseline = BaselineState(
            entries={"a.txt": BaselineEntry("a.txt", size=10, checksum="H0")}
        )
        ma = SideManifest(
            side="A",
            files=[
                FileRecord("a.txt", size=12, checksum="H1"),
                FileRecord("b.txt", size=20, checksum="H2"),
            ],
        )
        mb = SideManifest(
            side="B",
            files=[FileRecord("a.txt", size=10, checksum="H0")],
        )
        session, plan = SyncEngine().plan(ma, mb, SyncConfig(mode=SyncMode.MIRROR), baseline)
        copies = [a for a in plan.actions if a.op == ActionOp.COPY]
        # Fail a.txt, succeed b.txt
        results = []
        for c in copies:
            if c.dst_path == "a.txt":
                results.append(ActionResult(c.action_id, ok=False, error="disk full"))
            else:
                results.append(ActionResult(c.action_id, ok=True))
        new_base = session.commit_results(plan, results)
        # a.txt keeps old H0 because its copy failed; b.txt advances to H2!
        self.assertEqual(new_base.entries["a.txt"].checksum, "H0")
        self.assertEqual(new_base.entries["b.txt"].checksum, "H2")

    def test_direction_aware_source_moved_dest_moved_and_action_overrides(self) -> None:
        baseline = BaselineState(
            entries={
                "src_orig/a.mp4": BaselineEntry("src_orig/a.mp4", size=500, checksum="H_SRC_MOV", file_id_a="sa", file_id_b="da"),
                "dst_orig/b.mp4": BaselineEntry("dst_orig/b.mp4", size=600, checksum="H_DST_MOV", file_id_a="sb", file_id_b="db"),
                "conf.txt": BaselineEntry("conf.txt", size=100, checksum="H_C0"),
            }
        )
        ma = SideManifest(
            side="A",
            files=[
                # Moved on Source: src_orig/a.mp4 -> src_new/a_renamed.mp4
                FileRecord("src_new/a_renamed.mp4", size=500, checksum="H_SRC_MOV", file_id="sa"),
                # Kept on Source: dst_orig/b.mp4
                FileRecord("dst_orig/b.mp4", size=600, checksum="H_DST_MOV", file_id="sb"),
                # Conflict
                FileRecord("conf.txt", size=110, checksum="H_CA"),
            ],
        )
        mb = SideManifest(
            side="B",
            files=[
                # Still at old path on Dest
                FileRecord("src_orig/a.mp4", size=500, checksum="H_SRC_MOV", file_id="da"),
                # Moved on Dest: dst_orig/b.mp4 -> dst_reorg/b.mp4
                FileRecord("dst_reorg/b.mp4", size=600, checksum="H_DST_MOV", file_id="db"),
                # Conflict
                FileRecord("conf.txt", size=120, checksum="H_CB"),
            ],
        )

        # 1. Default Cell 1 style: source_moved=MOVE_ON_TARGET, dest_moved=REPORT_AND_DO_NOTHING
        cfg1 = SyncConfig(
            mode=SyncMode.TRANSFER,
            source_moved_policy=SourceMovedPolicy.MOVE_ON_TARGET,
            dest_moved_policy=DestMovedPolicy.REPORT_AND_DO_NOTHING,
            both_modified_policy=BothModifiedPolicy.KEEP_DEST_ONLY,
        )
        _, p1 = SyncEngine().plan(ma, mb, cfg1, baseline)
        by_dir = {m.direction: m for m in p1.analysis.detected_moves}
        self.assertEqual(by_dir[MoveDirection.SOURCE_MOVED].from_path, "src_orig/a.mp4")
        self.assertEqual(by_dir[MoveDirection.SOURCE_MOVED].to_path, "src_new/a_renamed.mp4")
        self.assertEqual(by_dir[MoveDirection.DEST_MOVED].from_path, "dst_orig/b.mp4")
        self.assertEqual(by_dir[MoveDirection.DEST_MOVED].to_path, "dst_reorg/b.mp4")

        moves1 = [(a.src_path, a.dst_path) for a in p1.actions if a.op == ActionOp.MOVE]
        copies1 = [a for a in p1.actions if a.op == ActionOp.COPY]
        skips1 = [a for a in p1.actions if a.op == ActionOp.SKIP]
        # Only Source-moved file is moved; Dest-moved file & KEEP_DEST_ONLY conflict emit 0 copies and 0 moves!
        self.assertEqual(moves1, [("src_orig/a.mp4", "src_new/a_renamed.mp4")])
        self.assertEqual(copies1, [])
        self.assertEqual(len(skips1), 2)

        # 2. Override Source-moved to "do_nothing", Dest-moved to "move", conflict to "replace"
        cfg2 = SyncConfig(
            mode=SyncMode.TRANSFER,
            source_moved_policy=SourceMovedPolicy.ASK,
            dest_moved_policy=DestMovedPolicy.ASK,
            both_modified_policy=BothModifiedPolicy.ASK,
            action_overrides={
                "src_new/a_renamed.mp4": "do_nothing",
                "dst_orig/b.mp4": "move",
                "conf.txt": "replace",
            },
        )
        _, p2 = SyncEngine().plan(ma, mb, cfg2, baseline)
        self.assertEqual(
            [(a.src_path, a.dst_path) for a in p2.actions if a.op == ActionOp.MOVE],
            [("dst_reorg/b.mp4", "dst_orig/b.mp4")],
        )
        self.assertEqual(
            [(a.src_path, a.dst_path) for a in p2.actions if a.op == ActionOp.COPY],
            [("conf.txt", "conf.txt")],
        )
        self.assertEqual([a for a in p2.actions if a.op == ActionOp.MANUAL_REVIEW], [])


class TestLocalAdapterIntegration(unittest.TestCase):
    """Real-disk integration tests using migration.sync_local_adapter."""

    def test_mirror_moves_cross_subfolder_renamed_identical_file_in_place(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            dir_a = os.path.join(tmp, "A")
            dir_b = os.path.join(tmp, "B")
            db_path = os.path.join(tmp, "state.db")
            os.makedirs(dir_a)
            os.makedirs(dir_b)

            payload = b"ident-content-" * 3000  # ~42 KB (> 24 KB probe threshold)
            _write_file(dir_a, "2026/final/video_clip.dat", payload, mtime=1700000000.0)
            b_old = _write_file(dir_b, "unsorted/raw/old_name.dat", payload, mtime=1600000000.0)
            _write_file(dir_b, "extra_to_delete.txt", b"bye")

            old_ino = os.stat(b_old).st_ino

            adapter = LocalSyncAdapter(state_db_path=db_path, hash_algo="blake2b")
            summary = adapter.sync(dir_a, dir_b, SyncConfig(mode=SyncMode.MIRROR))

            self.assertEqual(summary.failed, 0)
            self.assertEqual(summary.bytes_copied, 0)
            self.assertEqual(summary.bytes_moved, len(payload))

            b_new = os.path.join(dir_b, "2026", "final", "video_clip.dat")
            self.assertTrue(os.path.isfile(b_new))
            self.assertEqual(_read_file(dir_b, "2026/final/video_clip.dat"), payload)
            # In-place move preserved inode on same volume!
            self.assertEqual(os.stat(b_new).st_ino, old_ino)
            self.assertFalse(os.path.exists(b_old))
            # Extra file permanently deleted (default DeletePolicy.PERMANENT)
            self.assertFalse(os.path.exists(os.path.join(dir_b, "extra_to_delete.txt")))
            # Emptied source subfolder pruned
            self.assertFalse(os.path.exists(os.path.join(dir_b, "unsorted")))

    def test_two_way_full_lifecycle_both_modified_and_b_only_modified(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            dir_a = os.path.join(tmp, "A")
            dir_b = os.path.join(tmp, "B")
            db_path = os.path.join(tmp, "state.db")
            os.makedirs(dir_a)
            os.makedirs(dir_b)

            _write_file(dir_a, "shared.txt", b"v0-initial")
            adapter = LocalSyncAdapter(state_db_path=db_path, hash_algo="blake2b")

            # Sync 1: establish baseline
            s1 = adapter.sync(dir_a, dir_b, SyncConfig(mode=SyncMode.TWO_WAY))
            self.assertEqual(s1.failed, 0)
            self.assertEqual(_read_file(dir_b, "shared.txt"), b"v0-initial")

            # Scenario 1: Edit BOTH A and B -> KEEP_BOTH_RENAME_B
            _write_file(dir_a, "shared.txt", b"v1-from-origin-A")
            _write_file(dir_b, "shared.txt", b"v1-from-dest-B")
            s2 = adapter.sync(
                dir_a,
                dir_b,
                SyncConfig(
                    mode=SyncMode.TWO_WAY,
                    both_modified_policy=BothModifiedPolicy.KEEP_BOTH_RENAME_B,
                    conflict_timestamp="20261228-150000",
                ),
            )
            self.assertEqual(s2.failed, 0)
            self.assertEqual(_read_file(dir_a, "shared.txt"), b"v1-from-origin-A")
            self.assertEqual(_read_file(dir_b, "shared.txt"), b"v1-from-origin-A")
            conflict_name = "shared.conflict-B-20261228-150000.txt"
            self.assertEqual(_read_file(dir_b, conflict_name), b"v1-from-dest-B")
            self.assertEqual(_read_file(dir_a, conflict_name), b"v1-from-dest-B")

            # Scenario 2a: Edit ONLY B (Origin unchanged!) -> two_way default TAKE_B_VERSION
            _write_file(dir_b, "shared.txt", b"v2-edited-on-B-only")
            s3 = adapter.sync(dir_a, dir_b, SyncConfig(mode=SyncMode.TWO_WAY))
            self.assertEqual(s3.failed, 0)
            self.assertEqual(_read_file(dir_a, "shared.txt"), b"v2-edited-on-B-only")
            self.assertEqual(_read_file(dir_b, "shared.txt"), b"v2-edited-on-B-only")

            # Scenario 2b: Edit ONLY B -> explicit OVERWRITE_B_WITH_ORIGIN
            _write_file(dir_b, "shared.txt", b"v3-rogue-edit-on-B")
            s4 = adapter.sync(
                dir_a,
                dir_b,
                SyncConfig(
                    mode=SyncMode.TWO_WAY,
                    dest_only_modified_policy=DestOnlyModifiedPolicy.OVERWRITE_B_WITH_ORIGIN,
                ),
            )
            self.assertEqual(s4.failed, 0)
            self.assertEqual(_read_file(dir_b, "shared.txt"), b"v2-edited-on-B-only")

    def test_real_disk_swap_cycle_and_archive_delete(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            dir_a = os.path.join(tmp, "A")
            dir_b = os.path.join(tmp, "B")
            os.makedirs(dir_a)
            os.makedirs(dir_b)

            # True swap cycle! A has alpha=BETA, beta=ALPHA; B has alpha=ALPHA, beta=BETA.
            payload_a = b"CONTENT-ALPHA-" * 200
            payload_b = b"CONTENT-BETA-" * 200
            _write_file(dir_a, "alpha.bin", payload_b)
            _write_file(dir_a, "beta.bin", payload_a)
            b_alpha = _write_file(dir_b, "alpha.bin", payload_a)
            b_beta = _write_file(dir_b, "beta.bin", payload_b)
            _write_file(dir_b, "obsolete.txt", b"archive-me")

            ino_alpha_orig = os.stat(b_alpha).st_ino
            ino_beta_orig = os.stat(b_beta).st_ino

            adapter = LocalSyncAdapter(hash_algo="blake2b")
            summary = adapter.sync(
                dir_a,
                dir_b,
                SyncConfig(mode=SyncMode.MIRROR, delete_policy=DeletePolicy.ARCHIVE),
            )
            self.assertEqual(summary.failed, 0)
            # Swapped in-place with ZERO bytes copied!
            self.assertEqual(summary.bytes_copied, 0)
            self.assertEqual(_read_file(dir_b, "alpha.bin"), payload_b)
            self.assertEqual(_read_file(dir_b, "beta.bin"), payload_a)
            # Inodes swapped cleanly!
            self.assertEqual(os.stat(b_alpha).st_ino, ino_beta_orig)
            self.assertEqual(os.stat(b_beta).st_ino, ino_alpha_orig)
            self.assertFalse(os.path.exists(os.path.join(dir_b, "obsolete.txt")))
            # Archived file exists inside .xfm_sync_archive
            archive_root = os.path.join(dir_b, ".xfm_sync_archive")
            self.assertTrue(os.path.isdir(archive_root))
            archived_hits = []
            for r, _, fns in os.walk(archive_root):
                for fn in fns:
                    if fn == "obsolete.txt":
                        archived_hits.append(os.path.join(r, fn))
            self.assertEqual(len(archived_hits), 1)

    def test_real_disk_case_only_rename_and_symlink_skip_default(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            dir_a = os.path.join(tmp, "A")
            dir_b = os.path.join(tmp, "B")
            outside = os.path.join(tmp, "outside_secret.txt")
            os.makedirs(dir_a)
            os.makedirs(dir_b)
            with open(outside, "wb") as f:
                f.write(b"do-not-copy-shortcut-content")

            _write_file(dir_a, "report.txt", b"same-content-for-case-test")
            _write_file(dir_b, "Report.txt", b"same-content-for-case-test")

            # Attempt creating a symlink on A (skip symlink assertion if OS lacks privilege)
            link_created = False
            try:
                os.symlink(outside, os.path.join(dir_a, "link_to_outside.txt"))
                link_created = True
            except OSError:
                link_created = False

            adapter = LocalSyncAdapter(hash_algo="blake2b")
            summary = adapter.sync(dir_a, dir_b, SyncConfig(mode=SyncMode.MIRROR))
            self.assertEqual(summary.failed, 0)
            self.assertEqual(summary.bytes_copied, 0)
            self.assertIn("report.txt", os.listdir(dir_b))
            if link_created:
                self.assertFalse(os.path.exists(os.path.join(dir_b, "link_to_outside.txt")))

    def test_stat_cache_eliminates_rehashing_at_scale(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            dir_a = os.path.join(tmp, "A")
            dir_b = os.path.join(tmp, "B")
            db_path = os.path.join(tmp, "cache.db")
            os.makedirs(dir_a)
            os.makedirs(dir_b)

            # Create 1,200 files across nested folders (unique sizes + identical cross-folder pairs)
            for i in range(600):
                folder = f"g{i % 20}"
                data = f"file-{i:04d}-".encode() + (b"x" * (50 + i))
                _write_file(dir_a, f"{folder}/f_{i:04d}.bin", data)
                _write_file(dir_b, f"alt_{folder}/copy_{i:04d}.bin", data)

            adapter = LocalSyncAdapter(state_db_path=db_path, hash_algo="blake2b", hash_workers=4)
            rep1, h1 = adapter.analyze(dir_a, dir_b, SyncConfig(mode=SyncMode.MIRROR))
            self.assertEqual(rep1.stats["suggested_moves"], 600)
            self.assertGreater(h1["full_hashed"], 0)

            # Run 2: stat cache hits every unchanged file -> ZERO partial & ZERO full hashes!
            rep2, h2 = adapter.analyze(dir_a, dir_b, SyncConfig(mode=SyncMode.MIRROR))
            self.assertEqual(rep2.stats["suggested_moves"], 600)
            self.assertEqual(h2["partial_hashed"], 0)
            self.assertEqual(h2["full_hashed"], 0)

    def test_dry_run_and_cli_smoke(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            dir_a = os.path.join(tmp, "A")
            dir_b = os.path.join(tmp, "B")
            db_path = os.path.join(tmp, "cli.db")
            os.makedirs(dir_a)
            os.makedirs(dir_b)

            _write_file(dir_a, "hello.txt", b"world")
            _write_file(dir_b, "old.txt", b"extra")

            # CLI dry-run sync leaves B untouched
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = cli_main(
                    ["sync", dir_a, dir_b, "--mode", "mirror", "--state-db", db_path, "--dry-run", "--json"]
                )
            self.assertEqual(rc, 0)
            data = json.loads(buf.getvalue())
            self.assertTrue(data["dry_run"])
            self.assertFalse(os.path.exists(os.path.join(dir_b, "hello.txt")))
            self.assertTrue(os.path.exists(os.path.join(dir_b, "old.txt")))

            # Real CLI sync + status
            buf2 = io.StringIO()
            with redirect_stdout(buf2):
                rc2 = cli_main(
                    ["sync", dir_a, dir_b, "--mode", "mirror", "--state-db", db_path, "--json"]
                )
            self.assertEqual(rc2, 0)
            self.assertEqual(_read_file(dir_b, "hello.txt"), b"world")
            self.assertFalse(os.path.exists(os.path.join(dir_b, "old.txt")))

            buf3 = io.StringIO()
            with redirect_stdout(buf3):
                rc3 = cli_main(["status", dir_a, dir_b, "--state-db", db_path, "--json"])
            self.assertEqual(rc3, 0)
            st = json.loads(buf3.getvalue())
            self.assertTrue(st["has_baseline"])
            self.assertEqual(st["baseline_entries"], 1)


if __name__ == "__main__":
    unittest.main()
