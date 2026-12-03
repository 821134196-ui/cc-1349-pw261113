"""引擎正确性测试（零依赖，python -I -m unittest 或直接运行）。"""

from __future__ import annotations

import json
import shutil
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tsdb import RepackAborted, TSDB
from tsdb.engine import (
    JOURNAL_NAME,
    MANIFEST_NAME,
    RETENTION_HANDOFF,
    RETENTION_RETAIN,
)


class TSDBTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="tsdb-test-"))

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    @property
    def root(self) -> Path:
        return self.tmp / "db"

    # ---------------------------------------------------------------- #
    def test_write_and_point_query_hot(self):
        db = TSDB.open(self.root, RETENTION_HANDOFF)
        db.write("cpu", 100, 1.0)
        db.write("cpu", 200, 2.0)
        p = db.point_query("cpu", 100)
        self.assertIsNotNone(p)
        self.assertEqual((p.value, p.version), (1.0, 1))
        self.assertIsNone(db.point_query("cpu", 999))
        db.close()

        # 重新打开后热日志内容仍可查询，版本号单调延续
        db2 = TSDB.open(self.root, RETENTION_HANDOFF)
        self.assertEqual(db2.point_query("cpu", 200).value, 2.0)
        p2 = db2.write("mem", 100, 9.0)
        self.assertEqual(p2.version, 3)
        db2.close()

    def test_repack_migrates_by_cutoff_and_cold_query(self):
        db = TSDB.open(self.root, RETENTION_HANDOFF)
        for ts in range(0, 100, 10):
            db.write("s1", ts, float(ts))
        db.write("s1", 150, 150.0)  # cutoff=100 之后，必须留在热区
        info = db.repack(cutoff=100)
        self.assertEqual(info["generation"], 2)
        self.assertEqual(db.point_query("s1", 50).value, 50.0)
        self.assertEqual(db.point_query("s1", 150).value, 150.0)
        cold_files = list((self.root / "cold").rglob("seg-*.log"))
        self.assertTrue(cold_files)
        db.close()

    def test_late_write_after_repack_wins_on_same_key(self):
        db = TSDB.open(self.root, RETENTION_HANDOFF)
        db.write("s1", 10, 1.0)
        db.repack(cutoff=100)
        # 迟到记录：ts=10 已在冷区，按统一路由仍进热日志，版本更高
        late = db.write("s1", 10, 99.0)
        self.assertEqual(late.version, 2)
        p = db.point_query("s1", 10)
        self.assertEqual((p.value, p.version), (99.0, 2))

        # 再 repack：冷热归并后同主键高版本仍胜出，且只有一条
        db.repack(cutoff=200)
        rows = list(db.snapshot().scan("s1"))
        keys = [(r.series, r.ts) for r in rows]
        self.assertEqual(keys.count(("s1", 10)), 1)
        self.assertEqual(db.point_query("s1", 10).version, 2)
        db.close()

    def test_snapshot_pins_old_version_against_repack(self):
        db = TSDB.open(self.root, RETENTION_HANDOFF)
        db.write("s1", 10, 1.0)
        snap = db.snapshot()
        self.assertEqual(snap.point("s1", 10).value, 1.0)

        db.repack(cutoff=100)                       # 记录迁冷，旧热日志被快照钉住
        db.write("s1", 10, 99.0)                    # 迟到写入同主键
        db.repack(cutoff=200)                       # 再打包：新冷段含 v2

        # 现役视图看到新版本，旧快照依然读到迁移前拿到的旧版本
        self.assertEqual(db.point_query("s1", 10).version, 2)
        frozen = snap.point("s1", 10)
        self.assertEqual((frozen.version, frozen.value), (1, 1.0))

        usage = db.disk_usage()
        self.assertGreater(usage["pending_bytes"], 0)  # 快照未释放，移交被推迟
        snap.close()
        result = db.cleanup_history()
        self.assertTrue(result["deleted"])
        self.assertEqual(db.disk_usage()["pending_bytes"], 0)
        db.close()

    def test_slow_scan_interleaved_with_late_write(self):
        db = TSDB.open(self.root, RETENTION_HANDOFF)
        for ts in range(0, 6):
            db.write("s1", ts, float(ts))
        snap = db.snapshot()

        seen_during_scan: list[int] = []

        def slow_query():
            for row in snap.scan("s1", row_delay=0.02):
                seen_during_scan.append(row.version)

        t = threading.Thread(target=slow_query)
        t.start()
        time.sleep(0.03)
        # 慢查询进行中：迟到写入 + repack 交错发生
        db.write("s1", 2, 222.0)
        db.repack(cutoff=100)
        t.join()

        # 慢查询全程只看到快照冻结的 v1..v6，迟到的 v7 不进入结果
        self.assertEqual(seen_during_scan, [1, 2, 3, 4, 5, 6])
        self.assertEqual(db.point_query("s1", 2).value, 222.0)
        snap.close()
        db.close()

    def test_crash_after_prepare_rolls_back(self):
        db = TSDB.open(self.root, RETENTION_HANDOFF)
        db.write("s1", 10, 1.0)
        db.write("s1", 20, 2.0)
        with self.assertRaises(RepackAborted):
            db.repack(cutoff=100, fail_after="prepare")
        db.close()

        # 崩溃现场：切换日志与暂存区都在，旧目录仍是现役
        self.assertTrue((self.root / JOURNAL_NAME).exists())
        self.assertTrue(list((self.root / "hot").glob(".staged-*")))
        self.assertTrue(list((self.root / "cold").glob(".tmp-*")))

        db2 = TSDB.open(self.root, RETENTION_HANDOFF)
        self.assertTrue(any("恢复旧目录" in line for line in db2.recovery_report))
        self.assertFalse((self.root / JOURNAL_NAME).exists())
        self.assertFalse(list((self.root / "hot").glob(".staged-*")))
        self.assertFalse(list((self.root / "cold").glob(".tmp-*")))
        self.assertEqual(db2.point_query("s1", 10).value, 1.0)
        self.assertIsNone(db2.snapshot().cutoff)
        # 恢复后可正常重试同一 cutoff
        info = db2.repack(cutoff=100)
        self.assertEqual(info["generation"], 2)
        db2.close()

    def test_crash_after_switch_confirms_new_dir(self):
        db = TSDB.open(self.root, RETENTION_HANDOFF)
        db.write("s1", 10, 1.0)
        with self.assertRaises(RepackAborted):
            db.repack(cutoff=100, fail_after="switch")
        db.close()

        # switched 现场：新热日志/新冷目录已就位，切换日志还在
        self.assertTrue((self.root / JOURNAL_NAME).exists())
        self.assertTrue((self.root / "cold" / "cold-0002" / "_SUCCESS").exists())

        db2 = TSDB.open(self.root, RETENTION_HANDOFF)
        self.assertTrue(any("确认新目录" in line for line in db2.recovery_report))
        self.assertFalse((self.root / JOURNAL_NAME).exists())
        self.assertEqual(db2.snapshot().cutoff, 100)
        self.assertEqual(db2.point_query("s1", 10).value, 1.0)
        db2.verify()
        db2.close()

    def test_crash_after_switch_without_manifest_replays_commit(self):
        db = TSDB.open(self.root, RETENTION_HANDOFF)
        db.write("s1", 10, 1.0)
        with self.assertRaises(RepackAborted):
            db.repack(cutoff=100, fail_after="switch")
        # 更极端时序：manifest 丢失（rename 之后、manifest 落盘之前崩溃）
        (self.root / MANIFEST_NAME).unlink()
        db.close()

        db2 = TSDB.open(self.root, RETENTION_HANDOFF)
        self.assertTrue(any("补做提交" in line for line in db2.recovery_report))
        self.assertEqual(db2.point_query("s1", 10).value, 1.0)
        self.assertEqual(db2.snapshot().cutoff, 100)
        db2.close()

    def test_retain_vs_handoff_disk_footprint(self):
        def build(root: Path, retention: str) -> int:
            db = TSDB.open(root, retention)
            for cycle in range(3):
                base = cycle * 100
                for ts in range(base, base + 20):
                    db.write("s1", ts, float(ts))
                db.repack(cutoff=base + 100)
            db.close()
            return sum(p.stat().st_size for p in root.rglob("*") if p.is_file())

        retain_root = self.tmp / "retain"
        handoff_root = self.tmp / "handoff"
        retain_bytes = build(retain_root, RETENTION_RETAIN)
        handoff_bytes = build(handoff_root, RETENTION_HANDOFF)
        self.assertGreater(retain_bytes, handoff_bytes)
        # retain：三代冷目录都在；handoff：逐段移交后只剩最新一代
        self.assertEqual(len(list((retain_root / "cold").glob("cold-*"))), 3)
        self.assertEqual(len(list((handoff_root / "cold").glob("cold-*"))), 1)

    def test_cutoff_monotonic_and_cleanup_boundary(self):
        db = TSDB.open(self.root, RETENTION_HANDOFF)
        # 第一代热日志同时含分界两侧的点
        for ts in (10, 150, 250):
            db.write("s1", ts, float(ts))
        first = db.repack(cutoff=100)
        # t<100 迁冷；旧 hot-0001 仍含 t=150/250（拷贝进新热日志），跨越分界
        # 不可清理——既不立即删除也不进待删清单
        self.assertEqual(first["deleted_now"], [])
        self.assertEqual(first["deferred"], [])
        with self.assertRaises(ValueError):
            db.repack(cutoff=50)  # 水位线不得回退
        # cutoff=200：t=250 仍留在现役，hot-0002 同样跨越分界不得移交；
        # 上一代冷段 cold-0002 整段位于 cutoff=200 之前，可立即移交
        info = db.repack(cutoff=200)
        self.assertTrue(all(not rel.endswith("hot-0002.log")
                            for rel in info["deleted_now"] + info["deferred"]))
        self.assertTrue(any("cold-0002/seg-0001.log" in rel for rel in info["deleted_now"]))
        # cutoff=300 后：hot-0003（只含 t=250 的一代）整体落入分界前，立即移交；
        # 而更早的 hot-0001/hot-0002 因跨越各自历史分界始终保留
        final = db.repack(cutoff=300)
        self.assertTrue(any(rel.endswith("hot-0003.log") for rel in final["deleted_now"]))
        self.assertTrue((self.root / "hot" / "hot-0001.log").exists())
        self.assertTrue((self.root / "hot" / "hot-0002.log").exists())
        db.close()

    def test_empty_hot_log_after_full_migration(self):
        # 所有记录都落在 cutoff 之前：旧热日志变空，必须能正常移交且不抛异常
        db = TSDB.open(self.root, RETENTION_HANDOFF)
        for ts in (1, 2, 3):
            db.write("s1", ts, float(ts))
        info = db.repack(cutoff=100)
        self.assertEqual(info["deleted_now"], ["hot/hot-0001.log"])
        # 新现役热日志为空但仍可继续写入
        db.write("s1", 200, 200.0)
        self.assertEqual(db.point_query("s1", 200).value, 200.0)
        self.assertEqual(db.point_query("s1", 2).value, 2.0)
        db.close()
        # 重开后空/新热日志结构仍可装载
        db2 = TSDB.open(self.root, RETENTION_HANDOFF)
        self.assertEqual(db2.point_query("s1", 200).value, 200.0)
        db2.close()

    def test_retain_crash_recovery_keeps_old_files(self):
        # retain 策略下 switched 崩溃恢复：旧文件原样保留，新目录被确认
        root = self.tmp / "retain-crash"
        db = TSDB.open(root, RETENTION_RETAIN)
        db.write("s1", 10, 1.0)
        with self.assertRaises(RepackAborted):
            db.repack(cutoff=100, fail_after="switch")
        db.close()
        db2 = TSDB.open(root, RETENTION_RETAIN)
        self.assertTrue(any("确认新目录" in line for line in db2.recovery_report))
        # retain：旧热日志与新冷目录同时在磁盘上
        self.assertTrue((root / "hot" / "hot-0001.log").exists())
        self.assertTrue((root / "cold" / "cold-0002" / "_SUCCESS").exists())
        self.assertEqual(db2.point_query("s1", 10).value, 1.0)
        db2.close()

    def test_manifest_and_segment_format(self):
        db = TSDB.open(self.root, RETENTION_HANDOFF)
        db.write("s1", 10, 1.0)
        db.repack(cutoff=100)
        manifest = json.loads((self.root / MANIFEST_NAME).read_text("utf-8"))
        self.assertEqual(manifest["cutoff"], 100)
        self.assertEqual(manifest["retention"], RETENTION_HANDOFF)
        meta = json.loads(
            (self.root / "cold" / "cold-0002" / "META.json").read_text("utf-8")
        )
        self.assertEqual(meta["segments"][0]["n"], 1)
        db.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
