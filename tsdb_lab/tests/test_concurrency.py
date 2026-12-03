"""并发压力测试：慢扫描与写入/repack/清理同时进行，验证快照不变量。

零依赖，直接运行：python3 -I tests/test_concurrency.py
"""

from __future__ import annotations

import shutil
import sys
import tempfile
import threading
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tsdb import TSDB  # noqa: E402
from tsdb.engine import RETENTION_HANDOFF  # noqa: E402


class ConcurrencyTestCase(unittest.TestCase):
    def test_long_scan_survives_many_repacks(self):
        root = Path(tempfile.mkdtemp(prefix="tsdb-conc-"))
        try:
            db = TSDB.open(root / "db", RETENTION_HANDOFF)
            stop = threading.Event()
            errors: list[Exception] = []

            # 预填充三个序列各 50 点
            for s in ("a", "b", "c"):
                for ts in range(50):
                    db.write(s, ts, float(ts))

            def writer_repacker():
                """持续写入（含迟到记录）并推进 cutoff 打包、清理。"""
                try:
                    cutoff = 40
                    version_seen = 0
                    while not stop.is_set():
                        db.write("a", version_seen % 50, float(version_seen))  # 迟到写
                        version_seen += 1
                        if version_seen % 5 == 0:
                            db.repack(cutoff=cutoff)
                            cutoff += 20
                            db.cleanup_history()
                except Exception as exc:  # noqa: BLE001
                    errors.append(exc)

            t = threading.Thread(target=writer_repacker)
            t.start()

            # 主线程反复开慢扫描；每个快照都必须完整读完且不撞文件删除
            snap_count = 0
            try:
                for _ in range(8):
                    with db.snapshot() as snap:
                        rows = list(snap.scan(row_delay=0.002))
                        # 同一快照内主键唯一（归并去重生效）
                        keys = [(r.series, r.ts) for r in rows]
                        self.assertEqual(len(keys), len(set(keys)))
                        self.assertGreaterEqual(len(keys), 150)
                    snap_count += 1
            finally:
                stop.set()
                t.join()

            self.assertEqual(errors, [])
            self.assertEqual(snap_count, 8)
            db.close()

            # 重开恢复：manifest/段文件始终保持可装载
            db2 = TSDB.open(root / "db", RETENTION_HANDOFF)
            db2.verify()
            rows = list(db2.snapshot().scan())
            keys = {(r.series, r.ts) for r in rows}
            self.assertEqual(keys, {(s, ts) for s in ("a", "b", "c") for ts in range(50)})
            db2.close()
        finally:
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
