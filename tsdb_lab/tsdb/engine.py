"""冷热分区时序数据库引擎。

设计不变量
==========

1. **统一分界（水位线 cutoff）**：同一条 ``cutoff`` 同时约束
   - 路由：仅 ``ts < cutoff`` 的热记录有资格在 repack 时迁入冷分区，迟到记录
     （ts 落在旧区间）始终追加到当前热日志；
   - 查询：快照记录创建时的 cutoff，跨冷热两区合并，同主键按 version 决胜；
   - 清理：只有 ``max_ts < cutoff`` 的旧代文件允许进入历史清理。
2. **版本决胜**：每条记录带全库单调 version；同主键 (series, ts) 高版本胜出。
   慢查询持有的快照冻结文件世代，迁移后的新副本无法覆盖它已经拿到的旧版本。
3. **崩溃切换状态机**：切换日志 ``SWITCH.json`` 只有两个状态——
   ``prepared``（新目录已就绪、旧目录仍是现役）与 ``switched``（现役已切换、
   待确认）。重放规则：prepared 一律回滚恢复旧目录；switched 且新 manifest
   落盘则确认新目录，否则依据日志补做 manifest 切换后再确认。
"""

from __future__ import annotations

import heapq
import os
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

from .diskio import (
    atomic_write_bytes,
    atomic_write_json,
    fsync_dir,
    safe_rmtree,
)
from .record import Point, decode_point, encode_point, point_key
from .snapshot import Snapshot
from .types import ColdDir, ColdSegment, HotLog

MANIFEST_NAME = "MANIFEST.json"
JOURNAL_NAME = "SWITCH.json"
HOT_DIRNAME = "hot"
COLD_DIRNAME = "cold"
META_NAME = "META.json"
SUCCESS_NAME = "_SUCCESS"

JOURNAL_PREPARED = "prepared"
JOURNAL_SWITCHED = "switched"

RETENTION_RETAIN = "retain"
RETENTION_HANDOFF = "handoff"


class RepackAborted(RuntimeError):
    """注入故障后 repack 在切换状态机的某个步骤中止。

    数据库句柄此后只读，必须重新 ``TSDB.open`` 触发崩溃恢复。
    """


@dataclass
class PendingDelete:
    """等待所有快照释放后逐段删除的旧代文件。"""

    rel: str
    size: int
    max_ts: int  # 清理分界断言用：必须 < cutoff

    def to_dict(self) -> dict:
        return {"rel": self.rel, "size": self.size, "max_ts": self.max_ts}

    @classmethod
    def from_dict(cls, d: dict) -> "PendingDelete":
        return cls(rel=d["rel"], size=int(d["size"]), max_ts=int(d["max_ts"]))


@dataclass
class _SnapshotRef:
    sid: int
    hot_files: set[str]
    cold_files: set[str]
    cutoff: int | None


class TSDB:
    def __init__(self, root: str | os.PathLike, retention: str) -> None:
        self.root = Path(root).resolve()
        self.hot_dir = self.root / HOT_DIRNAME
        self.cold_dir = self.root / COLD_DIRNAME
        self.manifest_path = self.root / MANIFEST_NAME
        self.journal_path = self.root / JOURNAL_NAME
        if retention not in (RETENTION_RETAIN, RETENTION_HANDOFF):
            raise ValueError(f"unknown retention: {retention}")
        self.retention = retention

        self._lock = threading.RLock()
        self._hot_logs: list[HotLog] = []
        self._cold_dirs: list[ColdDir] = []
        self._pending: list[PendingDelete] = []
        self._cutoff: int | None = None
        self._next_version = 1
        self._next_generation = 1
        self._snapshot_refs: dict[int, _SnapshotRef] = {}
        self._next_sid = 1
        self._aborted = False
        self._closed = False
        self.recovery_report: list[str] = []

    # ------------------------------------------------------------------ #
    # 打开 / 恢复
    # ------------------------------------------------------------------ #
    @classmethod
    def open(cls, root: str | os.PathLike, retention: str = RETENTION_HANDOFF) -> "TSDB":
        db = cls(root, retention)
        db.root.mkdir(parents=True, exist_ok=True)
        db.hot_dir.mkdir(exist_ok=True)
        db.cold_dir.mkdir(exist_ok=True)

        if db.journal_path.exists():
            db._recover_journal()
        elif not db.manifest_path.exists():
            db._bootstrap()
        else:
            db._load_manifest()
            db._remove_orphans()
        db._load_state()
        return db

    def _bootstrap(self) -> None:
        """空库：创建第一代现役热日志与初始 manifest。"""
        gen = 1
        rel = f"{HOT_DIRNAME}/hot-{gen:04d}.log"
        with open(self.root / rel, "wb"):
            pass
        fsync_dir(self.hot_dir)
        self._next_generation = gen + 1
        self._manifest_hot = [{"rel": rel, "generation": gen}]
        self._manifest_cold = []
        # 同步内存视图，保证紧接着的 _persist_manifest 能写出热日志条目
        self._hot_logs = [HotLog(rel=rel, generation=gen)]
        self._persist_manifest()
        self.recovery_report.append("初始化空库，创建现役热日志 " + rel)

    def _recover_journal(self) -> None:
        """崩溃恢复：按切换日志状态机决定恢复旧目录还是确认新目录。"""
        import json

        journal = json.loads(self.journal_path.read_text("utf-8"))
        state = journal["state"]
        cutoff = journal["cutoff"]

        if state == JOURNAL_PREPARED:
            # 现役目录从未切换：全部新产物都是未提交的，回滚恢复旧目录
            staged = self.root / journal["staged_hot"]
            if staged.exists():
                staged.unlink()
            safe_rmtree(self.root / journal["cold_tmp_rel"])
            # 极端时序下新冷目录可能已 rename 到位但 manifest 仍是旧的
            installed_new = self.root / journal["cold_new_rel"]
            if installed_new.exists() and not self._manifest_references(installed_new):
                safe_rmtree(installed_new)
            self.journal_path.unlink()
            fsync_dir(self.root)
            self.recovery_report.append(
                f"发现 {JOURNAL_PREPARED} 状态切换日志（cutoff={cutoff}）："
                "丢弃暂存区，恢复旧目录"
            )
            self._load_manifest()
            self._remove_orphans()
            return

        if state == JOURNAL_SWITCHED:
            manifest_committed = self.manifest_path.exists() and self._manifest_references(
                self.root / journal["cold_new_rel"]
            )
            if not manifest_committed:
                # 切换已发生、manifest 还没来得及落盘：依据日志补提交，确认新目录
                self._commit_manifest_from_journal(journal)
                self.recovery_report.append(
                    f"发现 {JOURNAL_SWITCHED} 状态日志但 manifest 未更新："
                    "依据日志补做提交，确认新目录 " + journal["cold_new_rel"]
                )
            else:
                self.recovery_report.append(
                    f"发现 {JOURNAL_SWITCHED} 状态日志（cutoff={cutoff}）："
                    "新 manifest 已落盘，确认新目录 " + journal["cold_new_rel"]
                )
            self._load_manifest()
            self.journal_path.unlink()
            fsync_dir(self.root)
            # 确认阶段的逐段移交删除在 handoff 策略下重做（幂等）。
            # 必须先 _load_state 装载内存视图，再删文件、持久化 manifest。
            if self.retention == RETENTION_HANDOFF:
                self._load_state()
                self._delete_unpinned_pending()
                self._persist_manifest()
            self._remove_orphans()
            return

        raise RuntimeError(f"未知切换日志状态: {state}")

    def _manifest_references(self, target: Path) -> bool:
        import json

        if not self.manifest_path.exists():
            return False
        m = json.loads(self.manifest_path.read_text("utf-8"))
        target_rel = str(target.relative_to(self.root)) if target.is_absolute() else str(target)
        return any(d["rel"] == target_rel for d in m.get("cold_dirs", []))

    def _commit_manifest_from_journal(self, journal: dict) -> None:
        import json

        old = json.loads(self.manifest_path.read_text("utf-8")) if self.manifest_path.exists() else {}
        old_hot = set(journal["old_hot_rels"])
        old_cold = set(journal["old_cold_rels"])
        hot_logs = [h for h in old.get("hot_logs", []) if h["rel"] not in old_hot]
        hot_logs.append({"rel": journal["new_hot_rel"], "generation": journal["generation"]})
        cold_dirs = [d for d in old.get("cold_dirs", []) if d["rel"] not in old_cold]
        if journal["replace_cold"] or not old_cold:
            cold_dirs = [d for d in cold_dirs if d["rel"] != journal["cold_new_rel"]]
        cold_dirs.append({"rel": journal["cold_new_rel"], "generation": journal["generation"]})

        pending = list(old.get("pending_delete", []))
        if self.retention == RETENTION_HANDOFF:
            pending.extend(journal["old_files"])
        manifest = {
            "next_version": old.get("next_version", 1),
            "next_generation": max(int(old.get("next_generation", 1)), journal["generation"] + 1),
            "cutoff": journal["cutoff"],
            "retention": self.retention,
            "hot_logs": hot_logs,
            "cold_dirs": cold_dirs,
            "pending_delete": pending,
        }
        atomic_write_json(self.manifest_path, manifest)

    def _load_manifest(self) -> None:
        import json

        m = json.loads(self.manifest_path.read_text("utf-8"))
        self.retention = m.get("retention", self.retention)
        self._cutoff = m.get("cutoff")
        self._next_generation = int(m["next_generation"])
        self._pending = [PendingDelete.from_dict(d) for d in m.get("pending_delete", [])]
        self._manifest_hot = list(m["hot_logs"])
        self._manifest_cold = list(m["cold_dirs"])

    def _remove_orphans(self) -> None:
        """无切换日志时，清掉残留的暂存点文件/临时目录。"""
        for p in self.hot_dir.glob(".staged-*"):
            p.unlink()
        for p in self.cold_dir.glob(".tmp-*"):
            safe_rmtree(p)

    def _load_state(self) -> None:
        """依据 manifest 把磁盘文件装载成内存视图。"""
        for h in self._hot_logs:
            if h.fh is not None:
                h.fh.close()
                h.fh = None
        self._hot_logs = []
        max_version = 0
        for entry in self._manifest_hot:
            log = HotLog(rel=entry["rel"], generation=int(entry["generation"]))
            with open(self.root / log.rel, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        p = decode_point(line)
                        log.records.append(p)
                        max_version = max(max_version, p.version)
            self._hot_logs.append(log)
        if not self._hot_logs:
            raise RuntimeError("manifest 中没有现役热日志，数据库不可用")
        # 最新热日志为现役，打开追加句柄
        active = max(self._hot_logs, key=lambda h: h.generation)
        active.fh = open(self.root / active.rel, "a", encoding="utf-8")

        self._cold_dirs = []
        for entry in self._manifest_cold:
            self._cold_dirs.append(self._load_cold_dir(entry["rel"], int(entry["generation"])))
        for cd in self._cold_dirs:
            for seg in cd.segments:
                # 冷段索引里没有 version，扫描文件本身取最大版本
                with open(self.root / seg.rel, "r", encoding="utf-8") as f:
                    for line in f:
                        if line.strip():
                            max_version = max(max_version, decode_point(line).version)
        self._next_version = max_version + 1

    def _load_cold_dir(self, rel: str, generation: int) -> ColdDir:
        import json

        meta = json.loads((self.root / rel / META_NAME).read_text("utf-8"))
        segments: list[ColdSegment] = []
        for seg_meta in meta["segments"]:
            # META 中 JSON 对象的键是 [series, ts] 的 JSON 字符串，转回 tuple
            index: dict[tuple[str, int], int] = {}
            for raw_key, off in seg_meta["index"].items():
                key_parts = json.loads(raw_key)
                index[(str(key_parts[0]), int(key_parts[1]))] = int(off)
            segments.append(
                ColdSegment(
                    rel=seg_meta["rel"],
                    generation=generation,
                    n=int(seg_meta["n"]),
                    min_ts=int(seg_meta["min_ts"]),
                    max_ts=int(seg_meta["max_ts"]),
                    index=index,
                )
            )
        return ColdDir(rel=rel, generation=generation, segments=segments)

    # ------------------------------------------------------------------ #
    # manifest 持久化
    # ------------------------------------------------------------------ #
    def _persist_manifest(self) -> None:
        manifest = {
            "next_version": self._next_version,
            "next_generation": self._next_generation,
            "cutoff": self._cutoff,
            "retention": self.retention,
            "hot_logs": [
                {"rel": h.rel, "generation": h.generation} for h in self._hot_logs
            ],
            "cold_dirs": [
                {"rel": d.rel, "generation": d.generation} for d in self._cold_dirs
            ],
            "pending_delete": [p.to_dict() for p in self._pending],
        }
        atomic_write_json(self.manifest_path, manifest)

    # ------------------------------------------------------------------ #
    # 写入路由
    # ------------------------------------------------------------------ #
    def write(self, series: str, ts: int, value: float) -> Point:
        """写入一条记录。

        路由规则与分界一致：**所有**写入（包括 ts 落在 cutoff 之前的迟到记录）
        都追加到现役热日志；cutoff 只决定 repack 时哪些记录有资格迁冷。
        迟到记录拿到比历史记录更高的 version，同主键决胜时必然胜出。
        """
        with self._lock:
            if self._closed:
                raise RuntimeError("数据库已关闭")
            if self._aborted:
                raise RuntimeError(
                    "上次 repack 中止后句柄不可写，请重新 TSDB.open 完成崩溃恢复"
                )
            active = max(self._hot_logs, key=lambda h: h.generation)
            point = Point(series=series, ts=int(ts), value=float(value), version=self._next_version)
            self._next_version += 1
            assert active.fh is not None
            active.fh.write(encode_point(point) + "\n")
            active.fh.flush()
            os.fsync(active.fh.fileno())
            active.records.append(point)
            return point

    # ------------------------------------------------------------------ #
    # 快照（慢查询的一致性视图）
    # ------------------------------------------------------------------ #
    def snapshot(self) -> Snapshot:
        with self._lock:
            sid = self._next_sid
            self._next_sid += 1
            hot_files = {h.rel for h in self._hot_logs}
            cold_files: set[str] = set()
            for cd in self._cold_dirs:
                cold_files.update(cd.all_files())
            ref = _SnapshotRef(
                sid=sid,
                hot_files=hot_files,
                cold_files=cold_files,
                cutoff=self._cutoff,
            )
            self._snapshot_refs[sid] = ref
            # 深拷贝冻结视图：热区用点副本，冷区只冻结目录世代（文件不可变）
            hot_view = [
                HotLog(rel=h.rel, generation=h.generation, records=list(h.records))
                for h in self._hot_logs
            ]
            cold_view = [
                ColdDir(rel=cd.rel, generation=cd.generation, segments=list(cd.segments))
                for cd in self._cold_dirs
            ]
            return Snapshot(
                sid=sid,
                engine=self,
                root=self.root,
                hot_logs=hot_view,
                cold_dirs=cold_view,
                cutoff=self._cutoff,
            )

    def _release_snapshot(self, sid: int) -> None:
        with self._lock:
            self._snapshot_refs.pop(sid, None)

    def _pinned_files(self) -> set[str]:
        pinned: set[str] = set()
        for ref in self._snapshot_refs.values():
            pinned.update(ref.hot_files)
            pinned.update(ref.cold_files)
        return pinned

    # ------------------------------------------------------------------ #
    # 点查询
    # ------------------------------------------------------------------ #
    def point_query(self, series: str, ts: int, snapshot: Snapshot | None = None) -> Point | None:
        """按 (series, ts) 精确取点。

        无快照读现役视图；给了快照则读冻结视图。热区按日志世代从新到旧，
        冷区按目录世代从新到旧，第一个命中即最高版本。
        """
        with self._lock:
            if snapshot is None:
                hot = list(self._hot_logs)
                cold = list(self._cold_dirs)
            else:
                hot = snapshot.hot_logs
                cold = snapshot.cold_dirs
        key = point_key(series, ts)

        for log in sorted(hot, key=lambda h: h.generation, reverse=True):
            for p in reversed(log.records):
                if point_key(p.series, p.ts) == key:
                    return p

        for cd in sorted(cold, key=lambda d: d.generation, reverse=True):
            for seg in reversed(cd.segments):
                if not seg.key_in_range(series, ts):
                    continue
                off = seg.index.get(key)
                if off is None:
                    continue
                with open(self.root / seg.rel, "rb") as f:
                    f.seek(off)
                    return decode_point(f.readline().decode("utf-8").strip())
        return None

    # ------------------------------------------------------------------ #
    # repack：热 -> 冷 重新打包
    # ------------------------------------------------------------------ #
    def repack(
        self,
        cutoff: int,
        seg_size: int = 1000,
        fail_after: str | None = None,
    ) -> dict:
        """把 ``ts < cutoff`` 的热记录合并进新一代冷分区。

        fail_after 用于故障注入：
        - ``"prepare"``：写完暂存区、落 prepared 日志后中止（旧目录仍现役）；
        - ``"switch"``：rename 切换、落 switched 日志、新 manifest 提交后中止
          （确认/清理未执行）。
        """
        with self._lock:
            if self._aborted:
                raise RuntimeError("句柄处于中止态，请先重新打开完成恢复")
            if self._cutoff is not None and cutoff <= self._cutoff:
                raise ValueError(
                    f"cutoff 必须单调推进：现有 {self._cutoff}，请求 {cutoff}"
                )
            gen = self._next_generation
            self._next_generation = gen + 1

            active = max(self._hot_logs, key=lambda h: h.generation)
            assert active.fh is not None
            active.fh.flush()
            os.fsync(active.fh.fileno())

            # 1) 路由分界：只有 ts < cutoff 的记录有资格迁冷
            migrated: list[Point] = []
            staying: list[Point] = []
            for p in active.records:
                (migrated if p.ts < cutoff else staying).append(p)
            if not migrated and not self._cold_dirs:
                # 没有可迁内容且冷区尚不存在：只推进水位线，不产生空代
                self._cutoff = cutoff
                self._persist_manifest()
                return {"cutoff": cutoff, "generation": None, "migrated": 0, "noop": True}

            old_hot_rels = [active.rel]
            old_cold_dirs = list(self._cold_dirs)
            old_cold_rels = [cd.rel for cd in old_cold_dirs]
            replace_cold = bool(old_cold_dirs)

            # 2) 暂存新热日志（只含留在热区的记录）
            staged_rel = f"{HOT_DIRNAME}/.staged-hot-{gen:04d}.log"
            new_hot_rel = f"{HOT_DIRNAME}/hot-{gen:04d}.log"
            staged_path = self.root / staged_rel
            with open(staged_path, "w", encoding="utf-8") as f:
                for p in staying:
                    f.write(encode_point(p) + "\n")
                f.flush()
                os.fsync(f.fileno())

            # 3) 暂存新一代冷目录：k 路归并旧冷段 + 迁入热记录，按主键排序去重
            cold_tmp_rel = f"{COLD_DIRNAME}/.tmp-cold-{gen:04d}"
            cold_new_rel = f"{COLD_DIRNAME}/cold-{gen:04d}"
            tmp_dir = self.root / cold_tmp_rel
            tmp_dir.mkdir(parents=True)
            merged = list(self._merge_cold_records(old_cold_dirs, migrated))
            seg_metas = self._write_cold_segments(tmp_dir, gen, merged, seg_size)
            meta = {
                "generation": gen,
                "cutoff": cutoff,
                "segments": seg_metas,
            }
            atomic_write_json(tmp_dir / META_NAME, meta)
            # _SUCCESS 是新冷目录的提交标记，含元数据校验和
            import hashlib
            import json

            digest = hashlib.sha256(
                json.dumps(meta, sort_keys=True).encode("utf-8")
            ).hexdigest()
            atomic_write_bytes(tmp_dir / SUCCESS_NAME, f"sha256={digest}\n".encode("utf-8"))
            fsync_dir(tmp_dir)

            # 4) 旧代文件清单（清理分界断言的依据）
            old_files = self._collect_old_files(
                old_hot_rels, old_cold_dirs, cutoff
            )

            journal = {
                "state": JOURNAL_PREPARED,
                "cutoff": cutoff,
                "generation": gen,
                "staged_hot": staged_rel,
                "new_hot_rel": new_hot_rel,
                "cold_tmp_rel": cold_tmp_rel,
                "cold_new_rel": cold_new_rel,
                "old_hot_rels": old_hot_rels,
                "old_cold_rels": old_cold_rels,
                "replace_cold": replace_cold,
                "old_files": [p.to_dict() for p in old_files],
            }
            atomic_write_json(self.journal_path, journal)

            if fail_after == "prepare":
                self._aborted = True
                raise RepackAborted(
                    f"repack 在 prepared 后中止（gen={gen}, cutoff={cutoff}）"
                )

            # 5) 切换现役目录
            os.replace(staged_path, self.root / new_hot_rel)
            fsync_dir(self.hot_dir)
            os.replace(tmp_dir, self.root / cold_new_rel)
            fsync_dir(self.cold_dir)

            # 6) 提交新 manifest（原子替换），再把日志推进到 switched
            self._cutoff = cutoff
            self._apply_new_generation(
                gen, new_hot_rel, cold_new_rel, old_hot_rels, old_cold_rels, old_files
            )
            journal["state"] = JOURNAL_SWITCHED
            atomic_write_json(self.journal_path, journal)

            if fail_after == "switch":
                self._aborted = True
                raise RepackAborted(
                    f"repack 在 switched 后、确认前中止（gen={gen}, cutoff={cutoff}）"
                )

            # 7) 确认：删除切换日志，按保留策略处理旧代文件
            self.journal_path.unlink()
            fsync_dir(self.root)
            result = self._finish_retention(old_files, cutoff, gen, len(merged))
            return result

    def _merge_cold_records(
        self, old_cold_dirs: list[ColdDir], migrated: list[Point]
    ) -> Iterable[Point]:
        """k 路归并：所有旧冷段（各自有序）+ 迁入热记录，同主键保留最高版本。"""
        streams: list[Iterable[Point]] = []
        for cd in old_cold_dirs:
            for seg in cd.segments:
                streams.append(_iter_segment(self.root / seg.rel))
        streams.append(sorted(migrated, key=_sort_key))

        last_key: tuple[str, int] | None = None
        best: Point | None = None
        for p in heapq.merge(*streams, key=_sort_key):
            key = point_key(p.series, p.ts)
            if last_key is not None and key != last_key:
                assert best is not None
                yield best
                best = None
            if best is None or p.version > best.version:
                best = p
            last_key = key
        if best is not None:
            yield best

    def _write_cold_segments(
        self, tmp_dir: Path, gen: int, merged: list[Point], seg_size: int
    ) -> list[dict]:
        import json

        seg_metas: list[dict] = []
        for idx in range(0, max(1, len(merged)), seg_size):
            chunk = merged[idx : idx + seg_size]
            if not chunk:
                continue
            seg_no = idx // seg_size + 1
            rel = f"{COLD_DIRNAME}/cold-{gen:04d}/seg-{seg_no:04d}.log"
            index: dict[str, int] = {}
            min_ts = chunk[0].ts
            max_ts = chunk[-1].ts
            with open(tmp_dir / f"seg-{seg_no:04d}.log", "wb") as f:
                for p in chunk:
                    off = f.tell()
                    index[json.dumps([p.series, p.ts])] = off
                    f.write((encode_point(p) + "\n").encode("utf-8"))
                f.flush()
                os.fsync(f.fileno())
            seg_metas.append(
                {
                    "rel": rel,
                    "n": len(chunk),
                    "min_ts": min_ts,
                    "max_ts": max_ts,
                    "index": index,
                }
            )
        return seg_metas

    def _collect_old_files(
        self,
        old_hot_rels: list[str],
        old_cold_dirs: list[ColdDir],
        cutoff: int,
    ) -> list[PendingDelete]:
        """收集逐段移交的候选文件，并执行分界一致性断言。

        旧热日志只有在 **整体位于分界之前**（max_ts < cutoff）时才能进删除
        清单——否则其中 ts >= cutoff 的记录只是搬到了新热日志，旧文件必须
        继续保留到下一次清理分界覆盖它为止。
        """
        pending: list[PendingDelete] = []
        for rel in old_hot_rels:
            old_log = next(h for h in self._hot_logs if h.rel == rel)
            size = (self.root / rel).stat().st_size
            if not old_log.records:
                # 空热日志（所有记录都已迁冷）：无留存点，可安全移交
                pending.append(PendingDelete(rel=rel, size=size, max_ts=cutoff - 1))
                continue
            max_ts = max(p.ts for p in old_log.records)
            if max_ts < cutoff:
                pending.append(PendingDelete(rel=rel, size=size, max_ts=max_ts))
        for cd in old_cold_dirs:
            for seg in cd.segments:
                # 冷段由上一代 cutoff 冻结；cutoff 单调推进，故必然落在分界前
                assert seg.max_ts < cutoff, (
                    f"旧冷段 {seg.rel} max_ts={seg.max_ts} >= cutoff={cutoff}"
                )
                pending.append(
                    PendingDelete(
                        rel=seg.rel,
                        size=(self.root / seg.rel).stat().st_size,
                        max_ts=seg.max_ts,
                    )
                )
        return pending

    def _apply_new_generation(
        self,
        gen: int,
        new_hot_rel: str,
        cold_new_rel: str,
        old_hot_rels: list[str],
        old_cold_rels: list[str],
        old_files: list[PendingDelete],
    ) -> None:
        # 关闭并摘掉旧热日志
        for h in list(self._hot_logs):
            if h.rel in old_hot_rels and h.fh is not None:
                h.fh.close()
                h.fh = None
        self._hot_logs = [h for h in self._hot_logs if h.rel not in old_hot_rels]
        new_log = HotLog(rel=new_hot_rel, generation=gen)
        new_log.records = [
            decode_point(line)
            for line in (self.root / new_hot_rel).read_text("utf-8").splitlines()
            if line.strip()
        ]
        new_log.fh = open(self.root / new_hot_rel, "a", encoding="utf-8")
        self._hot_logs.append(new_log)

        # 冷区：摘掉被合并的旧代，挂上新代
        self._cold_dirs = [cd for cd in self._cold_dirs if cd.rel not in old_cold_rels]
        self._cold_dirs.append(self._load_cold_dir(cold_new_rel, gen))

        if self.retention == RETENTION_HANDOFF:
            self._pending.extend(old_files)
        self._persist_manifest()

    def _finish_retention(
        self, old_files: list[PendingDelete], cutoff: int, gen: int, n_merged: int
    ) -> dict:
        deleted: list[str] = []
        if self.retention == RETENTION_HANDOFF:
            deleted = self._delete_unpinned_pending()
        # retain 策略：旧文件原样保留在磁盘上，不进 pending、不被清理
        self._persist_manifest()
        return {
            "cutoff": cutoff,
            "generation": gen,
            "merged_records": n_merged,
            "retention": self.retention,
            "deleted_now": deleted,
            "deferred": [p.rel for p in self._pending],
        }

    # ------------------------------------------------------------------ #
    # 历史清理（逐段移交）
    # ------------------------------------------------------------------ #
    def cleanup_history(self) -> dict:
        """显式历史清理：删除所有快照已释放、且位于分界之前的旧代文件。"""
        with self._lock:
            if self._cutoff is None:
                return {"deleted": [], "still_pinned": [], "cutoff": None}
            deleted = self._delete_unpinned_pending()
            self._persist_manifest()
            still_pinned = [p.rel for p in self._pending]
            return {
                "deleted": deleted,
                "still_pinned": still_pinned,
                "cutoff": self._cutoff,
            }

    def _delete_unpinned_pending(self) -> list[str]:
        pinned = self._pinned_files()
        deleted: list[str] = []
        remaining: list[PendingDelete] = []
        for p in self._pending:
            # 分界一致性：清理动作只允许作用在 cutoff 之前的文件
            assert self._cutoff is not None and p.max_ts < self._cutoff, (
                f"拒绝清理跨越分界的文件 {p.rel}（max_ts={p.max_ts}）"
            )
            if p.rel in pinned:
                remaining.append(p)
                continue
            target = self.root / p.rel
            if target.exists():
                target.unlink()
                fsync_dir(target.parent)
            deleted.append(p.rel)
        # 冷目录的段全部移交后，再移除 META/_SUCCESS 与空目录
        emptied_cold_dirs = {p.rel.split("/")[1] for p in self._pending
                             if p.rel.startswith(f"{COLD_DIRNAME}/")}
        for cd_name in emptied_cold_dirs:
            cd_path = self.cold_dir / cd_name
            if cd_path.exists() and not any(cd_path.glob("seg-*.log")):
                for tail in (META_NAME, SUCCESS_NAME):
                    tp = cd_path / tail
                    if tp.exists():
                        tp.unlink()
                try:
                    os.rmdir(cd_path)
                    fsync_dir(self.cold_dir)
                except OSError:
                    pass
        self._pending = remaining
        return deleted

    # ------------------------------------------------------------------ #
    # 磁盘核算 / 校验 / 关闭
    # ------------------------------------------------------------------ #
    def disk_usage(self) -> dict:
        from .diskio import directory_bytes

        live_files = {h.rel for h in self._hot_logs}
        for cd in self._cold_dirs:
            live_files.update(cd.all_files())
        live_bytes = sum((self.root / f).stat().st_size for f in live_files if (self.root / f).exists())
        pending_bytes = sum(
            p.size for p in self._pending if (self.root / p.rel).exists()
        )
        total_bytes = directory_bytes(self.root)
        # 磁盘上既非现役、也不在待删清单里的，就是 retain 策略长期保留的旧文件
        obsolete_retained = total_bytes - live_bytes - pending_bytes
        return {
            "total_bytes": total_bytes,
            "live_bytes": live_bytes,
            "pending_bytes": pending_bytes,
            "retained_obsolete_bytes": max(0, obsolete_retained),
            "live_files": sorted(live_files),
            "pending_files": [p.rel for p in self._pending],
        }

    def verify(self) -> dict:
        """校验所有现役冷目录的 _SUCCESS 校验和与段文件完整性。"""
        import hashlib
        import json

        report: dict[str, str] = {}
        for cd in self._cold_dirs:
            cd_path = self.root / cd.rel
            success = (cd_path / SUCCESS_NAME).read_text("utf-8").strip()
            meta = json.loads((cd_path / META_NAME).read_text("utf-8"))
            digest = hashlib.sha256(
                json.dumps(meta, sort_keys=True).encode("utf-8")
            ).hexdigest()
            assert success == f"sha256={digest}", f"{cd.rel} 校验和不匹配"
            for seg in cd.segments:
                assert (cd_path / Path(seg.rel).name).exists(), f"缺少段文件 {seg.rel}"
                # 索引偏移可随机读取
                if seg.index:
                    some_key = next(iter(seg.index))
                    off = seg.index[some_key]
                    with open(self.root / seg.rel, "rb") as f:
                        f.seek(off)
                        decode_point(f.readline().decode("utf-8").strip())
            report[cd.rel] = "OK"
        return report

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            for h in self._hot_logs:
                if h.fh is not None:
                    h.fh.close()
                    h.fh = None
            self._closed = True

    def __enter__(self) -> "TSDB":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


def _sort_key(p: Point) -> tuple[str, int, int]:
    return p.series, p.ts, p.version


def _iter_segment(path: Path) -> Iterable[Point]:
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                yield decode_point(line.strip())
