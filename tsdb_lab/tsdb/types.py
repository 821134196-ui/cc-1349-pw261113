"""引擎与快照共享的数据类型（打破 engine <-> snapshot 循环导入）。"""

from __future__ import annotations

from dataclasses import dataclass, field

from .record import Point


@dataclass
class HotLog:
    """热分区的一份追加写日志。最新一份是现役日志，其余为已封存。"""

    rel: str
    generation: int
    records: list[Point] = field(default_factory=list)
    fh: object = None  # 仅现役日志持有打开的句柄


@dataclass
class ColdSegment:
    """冷分区中一份不可变段文件，按主键排序，带主键->字节偏移索引。"""

    rel: str
    generation: int
    n: int
    min_ts: int
    max_ts: int
    index: dict[tuple[str, int], int]

    def key_in_range(self, series: str, ts: int) -> bool:
        # 段按 (series, ts) 排序，ts 边界只是粗筛，命中还要查 index
        return self.min_ts <= ts <= self.max_ts


@dataclass
class ColdDir:
    """一代冷分区目录（一次成功 repack 产生一代）。"""

    rel: str
    generation: int
    segments: list[ColdSegment]

    def all_files(self) -> set[str]:
        from .engine import META_NAME, SUCCESS_NAME

        files = {f"{self.rel}/{META_NAME}", f"{self.rel}/{SUCCESS_NAME}"}
        files.update(seg.rel for seg in self.segments)
        return files
