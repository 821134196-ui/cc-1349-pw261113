"""文件系统辅助：原子写、fsync、目录统计。"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any


def fsync_dir(path: str | os.PathLike) -> None:
    """fsync 目录，保证其中的 rename/unlink 已落盘。"""
    fd = os.open(os.fspath(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def atomic_write_bytes(path: str | os.PathLike, data: bytes) -> None:
    """同目录临时文件 + fsync + rename + fsync 父目录的原子替换。"""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    fsync_dir(path.parent)


def atomic_write_json(path: str | os.PathLike, obj: Any) -> None:
    atomic_write_bytes(path, json.dumps(obj, ensure_ascii=False, indent=2).encode("utf-8"))


def human_bytes(n: int) -> str:
    """人类可读的字节数。"""
    units = ["B", "KiB", "MiB", "GiB"]
    f = float(n)
    for unit in units:
        if abs(f) < 1024.0 or unit == units[-1]:
            return f"{f:.1f}{unit}" if unit != "B" else f"{int(f)}B"
        f /= 1024.0
    return f"{f:.1f}GiB"


def directory_bytes(root: str | os.PathLike) -> int:
    """递归统计目录占用的逻辑字节数（演示用，不含块对齐开销）。"""
    root = Path(root)
    if not root.exists():
        return 0
    total = 0
    for dirpath, _dirnames, filenames in os.walk(root):
        for name in filenames:
            fp = Path(dirpath) / name
            try:
                total += fp.stat().st_size
            except FileNotFoundError:
                # 快照之外的文件可能正被另一线程逐段删除
                pass
    return total


def safe_rmtree(path: str | os.PathLike) -> None:
    """删除目录树；不存在即成功。"""
    import shutil

    shutil.rmtree(path, ignore_errors=True)
