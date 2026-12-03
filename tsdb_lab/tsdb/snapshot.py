"""查询快照：慢查询期间冻结的一致性视图。

快照创建时：
- 热区记录做列表拷贝（之后的迟到写入不会反映进来）；
- 冷区冻结目录世代（冷段文件本身不可变，只需防止逐段移交把它删掉）。

只要快照未 close，引擎的历史清理就会跳过它钉住的全部文件。
"""

from __future__ import annotations

import heapq
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterator

from .record import Point, decode_point, point_key
from .types import ColdDir, HotLog


def _sort_key(p: Point) -> tuple[str, int, int]:
    return p.series, p.ts, p.version


def _iter_segment(path: Path) -> Iterator[Point]:
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                yield decode_point(line.strip())


@dataclass
class Snapshot:
    sid: int
    engine: object
    root: Path
    hot_logs: list[HotLog]
    cold_dirs: list[ColdDir]
    cutoff: int | None
    _closed: bool = field(default=False)

    # ------------------------------------------------------------------ #
    def point(self, series: str, ts: int) -> Point | None:
        """冻结视图上的点查询，委托引擎按同一条版本决胜规则执行。"""
        return self.engine.point_query(series, ts, snapshot=self)

    def scan(
        self,
        series: str | None = None,
        ts_from: int | None = None,
        ts_to: int | None = None,
        row_delay: float = 0.0,
    ) -> Iterator[Point]:
        """全量/范围扫描：k 路归并热区与冷区，同主键保留最高版本。

        row_delay > 0 时模拟慢查询（每处理一行 sleep），用于制造“查询进行中
        发生 repack 与迟到写入”的交错场景。
        """
        streams: list[Iterator[Point]] = []
        for log in sorted(self.hot_logs, key=lambda h: h.generation):
            streams.append(
                iter(sorted((p for p in log.records if self._match(p, series, ts_from, ts_to)),
                            key=_sort_key))
            )
        for cd in sorted(self.cold_dirs, key=lambda d: d.generation):
            for seg in cd.segments:
                # 粗筛依据是段的全局时间边界（跨序列），只能排除明确不相交的段
                if ts_to is not None and ts_to < seg.min_ts:
                    continue
                if ts_from is not None and ts_from > seg.max_ts:
                    continue
                streams.append(
                    filter(
                        lambda p: self._match(p, series, ts_from, ts_to),
                        _iter_segment(self.root / seg.rel),
                    )
                )

        last_key: tuple[str, int] | None = None
        best: Point | None = None
        for p in heapq.merge(*streams, key=_sort_key):
            key = point_key(p.series, p.ts)
            if last_key is not None and key != last_key:
                assert best is not None
                yield best
                if row_delay:
                    time.sleep(row_delay)
                best = None
            if best is None or p.version > best.version:
                best = p
            last_key = key
        if best is not None:
            yield best

    @staticmethod
    def _match(p: Point, series: str | None, ts_from: int | None, ts_to: int | None) -> bool:
        if series is not None and p.series != series:
            return False
        if ts_from is not None and p.ts < ts_from:
            return False
        if ts_to is not None and p.ts > ts_to:
            return False
        return True

    # ------------------------------------------------------------------ #
    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self.engine._release_snapshot(self.sid)

    def __enter__(self) -> "Snapshot":
        return self

    def __exit__(self, *exc) -> None:
        self.close()
