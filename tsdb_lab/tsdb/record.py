"""记录模型与 JSON 行编解码。

主键是 ``(series, ts)``；同一主键可被多次写入（迟到记录），由单调递增的
``version`` 决胜，高版本永远覆盖低版本。
"""

from __future__ import annotations

import json
from dataclasses import dataclass


@dataclass(frozen=True)
class Point:
    """一条时序记录。

    series : 序列名（维度集合的标识）
    ts     : 业务时间点，整数时间戳
    value  : 载荷
    version: 写入版本号，全库单调递增；同主键冲突时高版本胜出
    """

    series: str
    ts: int
    value: float
    version: int

    def to_dict(self) -> dict:
        return {
            "series": self.series,
            "ts": self.ts,
            "value": self.value,
            "version": self.version,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "Point":
        return cls(
            series=str(d["series"]),
            ts=int(d["ts"]),
            value=float(d["value"]),
            version=int(d["version"]),
        )


def point_key(series: str, ts: int) -> tuple[str, int]:
    """主键：同一序列的同一时间点。"""
    return series, int(ts)


def encode_point(p: Point) -> str:
    """编码为一行 JSON（追加写日志/段文件的物理格式）。"""
    return json.dumps(p.to_dict(), ensure_ascii=False, separators=(",", ":"))


def decode_point(line: str) -> Point:
    return Point.from_dict(json.loads(line))
