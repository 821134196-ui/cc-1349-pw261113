"""端到端交错样例：写入 / 打包 / 慢查询 / 崩溃恢复 / 磁盘对照。

直接运行（零第三方依赖）：

    python3 -I demo/scenarios.py

演示五个章节：
  1. 统一分界下的路由：迟到记录始终进热区，cutoff 只决定迁冷资格
  2. 慢查询已获取旧版本，迁移后的同时间主键无法覆盖它
  3. 切换进程在 prepared / switched 两处中止，分别恢复旧目录 / 确认新目录
  4. 历史清理的分界断言与逐段移交（快照钉住时推迟，释放后执行）
  5. 长期保留旧文件(retain) 与逐段移交(handoff) 的磁盘占用对照
"""

from __future__ import annotations

import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from tsdb import RepackAborted, TSDB  # noqa: E402
from tsdb.diskio import directory_bytes, human_bytes  # noqa: E402
from tsdb.engine import RETENTION_HANDOFF, RETENTION_RETAIN  # noqa: E402


def banner(title: str) -> None:
    print("\n" + "=" * 72)
    print(title)
    print("=" * 72)


def show_usage(db: TSDB, label: str) -> dict:
    usage = db.disk_usage()
    print(f"  [{label}] 总占用={human_bytes(usage['total_bytes'])} "
          f"现役={human_bytes(usage['live_bytes'])} "
          f"待移交={human_bytes(usage['pending_bytes'])} "
          f"保留旧文件={human_bytes(usage['retained_obsolete_bytes'])}")
    return usage


# ---------------------------------------------------------------------- #
def scenario_1_routing_and_cutoff(root: Path) -> None:
    banner("场景 1：统一分界 cutoff —— 热区写迟到记录，冷区按 cutoff 重新打包")
    db = TSDB.open(root / "routing", RETENTION_HANDOFF)

    print("  写入 t=10..50 的五个点，然后 repack(cutoff=100)")
    for ts in (10, 20, 30, 40, 50):
        db.write("cpu", ts, float(ts))
    db.repack(cutoff=100)
    print(f"  水位线 cutoff=100；现役点查询 cpu@30 -> {db.point_query('cpu', 30)}")

    print("  迟到记录：向已迁冷的 cpu@30 写入修正值 300.0（ts 落在 cutoff 之前）")
    late = db.write("cpu", 30, 300.0)
    print(f"  路由结果：迟到记录仍进现役热日志，拿到全库新版本 v{late.version}")
    p = db.point_query("cpu", 30)
    print(f"  点查询 cpu@30 -> v{p.version} value={p.value}（高版本决胜，冷区旧值被压过）")

    print("  再 repack(cutoff=200)：冷热 k 路归并，同主键只保留最高版本")
    db.repack(cutoff=200)
    rows = list(db.snapshot().scan("cpu"))
    print("  全序列扫描结果：")
    for r in rows:
        print(f"    cpu@{r.ts:<3} value={r.value:<6} version=v{r.version}")
    assert len(rows) == 5 and db.point_query("cpu", 30).value == 300.0
    print("  断言通过：同主键仅一条，迟到修正值在归并后仍然生效")
    db.close()


# ---------------------------------------------------------------------- #
def scenario_2_snapshot_vs_repack(root: Path) -> None:
    banner("场景 2：慢查询已获取旧版本，迁移后的同时间主键不能覆盖它")
    db = TSDB.open(root / "snapshot", RETENTION_HANDOFF)
    db.write("mem", 42, 1.11)
    db.write("mem", 43, 2.22)

    snap = db.snapshot()
    old = snap.point("mem", 42)
    print(f"  慢查询开始，快照 #{snap.sid} 先取到 mem@42 = v{old.version} value={old.value}")

    print("  -- 交错发生：repack(100) 迁冷 -> 迟到写入同主键 -> repack(200) 再打包 --")
    db.repack(cutoff=100)
    db.write("mem", 42, 99.99)
    db.repack(cutoff=200)

    live = db.point_query("mem", 42)
    frozen = snap.point("mem", 42)
    print(f"  现役视图 mem@42 = v{live.version} value={live.value}（新版本）")
    print(f"  慢查询快照 mem@42 = v{frozen.version} value={frozen.value}（旧版本未被覆盖）")
    assert frozen.version == old.version and frozen.value == 1.11
    assert live.version > old.version and live.value == 99.99

    usage_before = show_usage(db, "快照仍打开")
    print(f"  旧代文件被快照钉住，待移交 {len(usage_before['pending_files'])} 个，清理被推迟")
    snap.close()
    cleaned = db.cleanup_history()
    print(f"  快照释放后 cleanup_history 实际删除 {len(cleaned['deleted'])} 个旧代文件")
    show_usage(db, "快照已关闭")
    db.close()


def scenario_2b_slow_scan_thread(root: Path) -> None:
    banner("场景 2b：真实线程交错——慢扫描进行中写入并打包，结果集保持冻结")
    db = TSDB.open(root / "slowscan", RETENTION_HANDOFF)
    for ts in range(0, 8):
        db.write("net", ts, float(ts))
    snap = db.snapshot()

    collected: list[tuple[int, int, float]] = []

    def slow_query():
        for row in snap.scan("net", row_delay=0.015):
            collected.append((row.ts, row.version, row.value))

    t = threading.Thread(target=slow_query)
    t.start()
    time.sleep(0.04)  # 等慢查询读到前几行
    print("  慢查询进行中：迟到写 net@4=400.0，并执行 repack(100)")
    db.write("net", 4, 400.0)
    db.repack(cutoff=100)
    t.join()

    print("  慢查询收到的完整结果（版本序列应连续且不含迟到版本）：")
    for ts, ver, val in collected:
        print(f"    net@{ts:<2} v{ver} value={val}")
    versions = [ver for _, ver, _ in collected]
    assert versions == list(range(1, 9)), versions
    assert db.point_query("net", 4).value == 400.0
    print("  断言通过：慢查询结果不受交错写入/迁移影响；现役视图则是迟到新值")
    snap.close()
    db.close()


# ---------------------------------------------------------------------- #
def scenario_3_crash_recovery(root: Path) -> None:
    banner("场景 3：切换进程中止 —— prepared 恢复旧目录，switched 确认新目录")

    # --- 3a: prepared 阶段中止，旧目录必须原样恢复 ---
    root_a = root / "crash_prepare"
    db = TSDB.open(root_a, RETENTION_HANDOFF)
    db.write("disk", 11, 11.0)
    db.write("disk", 22, 22.0)
    try:
        db.repack(cutoff=100, fail_after="prepare")
    except RepackAborted as exc:
        print(f"  [prepared 中止] {exc}")
    db.close()
    print("  崩溃现场：SWITCH.json=prepared，暂存热日志/临时冷目录残留，旧目录仍现役")

    db2 = TSDB.open(root_a, RETENTION_HANDOFF)
    for line in db2.recovery_report:
        print(f"  恢复日志：{line}")
    p = db2.point_query("disk", 11)
    print(f"  恢复后点查询 disk@11 -> v{p.version} value={p.value}，cutoff={db2.snapshot().cutoff}")
    assert p.value == 11.0 and db2.snapshot().cutoff is None
    retry = db2.repack(cutoff=100)
    print(f"  旧目录完好，同一 cutoff 重试成功，新代 generation={retry['generation']}")
    db2.close()

    # --- 3b: switched 阶段中止，新目录必须被确认 ---
    root_b = root / "crash_switch"
    db = TSDB.open(root_b, RETENTION_HANDOFF)
    db.write("disk", 33, 33.0)
    try:
        db.repack(cutoff=100, fail_after="switch")
    except RepackAborted as exc:
        print(f"\n  [switched 中止] {exc}")
    db.close()
    print("  崩溃现场：目录已 rename 切换、manifest 已提交，只剩确认/清理未执行")

    db2 = TSDB.open(root_b, RETENTION_HANDOFF)
    for line in db2.recovery_report:
        print(f"  恢复日志：{line}")
    assert db2.snapshot().cutoff == 100
    db2.verify()
    print(f"  恢复后 cutoff=100，冷目录校验和 verify=OK，disk@33 -> {db2.point_query('disk', 33)}")
    db2.close()


# ---------------------------------------------------------------------- #
def scenario_4_cleanup_boundary(root: Path) -> None:
    banner("场景 4：历史清理与查询/路由共用同一条分界")
    db = TSDB.open(root / "cleanup", RETENTION_HANDOFF)

    # 第一代：热日志含 t=10..250，repack(cutoff=100) 只迁走 t<100 的点，
    # t=150/250 留在新一代热日志 -> 旧 hot-0001 整体在分界前，可立即移交
    for ts in (10, 20, 50, 150, 250):
        db.write("io", ts, float(ts))
    first = db.repack(cutoff=100)
    print("  第一代 repack(cutoff=100)：t<100 迁冷，t=150/250 留在新热日志")
    print(f"    立即移交: {[Path(r).name for r in first['deleted_now']]}")

    # 第二代 cutoff=200：现役热日志里的 t=250 >= 200，新热日志仍需保留它，
    # 因此旧 hot-0002 跨越分界，必须被拒绝进入清理清单
    info = db.repack(cutoff=200)
    print("  第二代 repack(cutoff=200)：t=250 仍 >= cutoff，旧热日志跨越分界")
    print(f"    立即移交: {[Path(r).name for r in info['deleted_now']]}")
    print(f"    推迟移交: {[Path(r).name for r in info['deferred']]}")
    assert all(not r.endswith("hot-0002.log")
               for r in info["deleted_now"] + info["deferred"])
    print("  断言：跨越 cutoff=200 的 hot-0002.log（含 io@250）不在任何清理清单中")
    assert db.point_query("io", 250).value == 250.0

    # 第三代 cutoff=300 后：只含 t=250 的 hot-0003 整体落入分界前，立即移交；
    # 跨越历史分界的 hot-0001/hot-0002 永久保留（其中留存点的历史拷贝）
    final = db.repack(cutoff=300)
    assert any(r.endswith("hot-0003.log") for r in final["deleted_now"])
    print(f"  第三代 repack(cutoff=300)：整体落入分界的 hot-0003 立即移交："
          f"{[Path(r).name for r in final['deleted_now']]}")
    print("  hot-0001/hot-0002 因跨越各自历史分界始终保留，"
          "清理动作只作用于 max_ts < cutoff 的文件")

    snap = db.snapshot()
    db.write("io", 350, 350.0)
    db.repack(cutoff=400)
    pinned = db.disk_usage()["pending_files"]
    print(f"  快照打开时再 repack：{len(pinned)} 个旧代文件被钉住，清理只登记不删除")
    result = db.cleanup_history()
    assert result["still_pinned"], "快照钉住的文件不应被删掉"
    snap.close()
    result = db.cleanup_history()
    print(f"  快照释放后 cleanup_history 删除 {len(result['deleted'])} 个文件，"
          f"剩余待删 {len(result['still_pinned'])} 个")
    db.close()


# ---------------------------------------------------------------------- #
def scenario_5_disk_comparison(root: Path) -> None:
    banner("场景 5：长期保留旧文件(retain) vs 逐段移交(handoff) 磁盘占用对照")
    cycles = 5
    points_per_cycle = 40

    def build(path: Path, retention: str) -> dict:
        db = TSDB.open(path, retention)
        for cycle in range(cycles):
            base = cycle * 100
            for ts in range(base, base + points_per_cycle):
                db.write("qps", ts, float(ts))
            db.repack(cutoff=base + 100, seg_size=20)
        usage = db.disk_usage()
        db.close()
        return usage

    retain = build(root / "retain", RETENTION_RETAIN)
    handoff = build(root / "handoff", RETENTION_HANDOFF)

    print(f"  相同负载：{cycles} 轮写入，每轮 {points_per_cycle} 点，共 "
          f"{cycles * points_per_cycle} 点\n")
    print(f"  {'策略':<12}{'总占用':>12}{'现役数据':>12}{'待移交':>10}{'累积旧文件':>14}")
    for name, u in (("retain", retain), ("handoff", handoff)):
        print(f"  {name:<12}{human_bytes(u['total_bytes']):>12}"
              f"{human_bytes(u['live_bytes']):>12}{human_bytes(u['pending_bytes']):>10}"
              f"{human_bytes(u['retained_obsolete_bytes']):>14}")

    cold_gens_retain = len(list((root / "retain" / "cold").glob("cold-*")))
    cold_gens_handoff = len(list((root / "handoff" / "cold").glob("cold-*")))
    print(f"\n  冷分区目录世代数：retain={cold_gens_retain}（全部历史代都在），"
          f"handoff={cold_gens_handoff}（只留最新代）")
    ratio = retain["total_bytes"] / max(1, handoff["total_bytes"])
    print(f"  磁盘占用倍数：retain 是 handoff 的 {ratio:.1f}x；"
          "轮次越多差距越大（retain 线性累积，handoff 恒定）")
    assert retain["total_bytes"] > handoff["total_bytes"]
    assert cold_gens_retain == cycles and cold_gens_handoff == 1

    # 数据等价性：两种策略的查询结果必须完全一致
    db_r = TSDB.open(root / "retain", RETENTION_RETAIN)
    db_h = TSDB.open(root / "handoff", RETENTION_HANDOFF)
    rows_r = {(p.series, p.ts): (p.value, p.version) for p in db_r.snapshot().scan()}
    rows_h = {(p.series, p.ts): (p.value, p.version) for p in db_h.snapshot().scan()}
    assert rows_r == rows_h and len(rows_r) == cycles * points_per_cycle
    print(f"  数据等价性断言通过：两策略各 {len(rows_r)} 个主键的 value/version 完全一致")
    db_r.close()
    db_h.close()


# ---------------------------------------------------------------------- #
def main() -> None:
    work = Path(tempfile.mkdtemp(prefix="tsdb-demo-"))
    print(f"演示数据目录：{work}")
    try:
        scenario_1_routing_and_cutoff(work)
        scenario_2_snapshot_vs_repack(work)
        scenario_2b_slow_scan_thread(work)
        scenario_3_crash_recovery(work)
        scenario_4_cleanup_boundary(work)
        scenario_5_disk_comparison(work)
        banner("全部场景断言通过")
        print(f"演示数据保留在 {work}，可自行检查 MANIFEST/SWITCH/段文件布局")
    except AssertionError:
        shutil.rmtree(work, ignore_errors=True)
        raise


if __name__ == "__main__":
    main()
