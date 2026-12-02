"""明细归档：轮次彻底结束后，把逐条记录流式转存到本地磁盘。

设计要点：
- 归档文件本身就是 ``GET /runs/{id}/requests`` 的契约：按 seq 顺序的 JSON 数组，
  每个元素的字段与 ``RequestRecord.to_dict()`` 完全一致，因此归档后该接口可以
  直接用 :class:`~starlette.responses.FileResponse` 把文件分块发出去。
- 写盘按条序列化、分块写入临时文件，再 fsync + 原子 rename 发布；
  任何时刻读者都不会看到写了一半的归档，序列化/写盘的额外内存只与单条记录
  大小有关，不随记录条数增长。
- 磁盘 I/O 全部经 ``asyncio.to_thread`` 放到工作线程，不阻塞事件循环；
  归档期间同一进程里的其他轮次调度任务照常按计划时刻发包。
- 写盘失败只标记 ``failed`` 并保留内存中的逐条记录，查询接口不受影响，
  可在修复磁盘后调用 retry 重新归档。

归档目录由环境变量 ``ARCHIVE_DIR`` 指定，缺省为进程当前工作目录下的
``data/archives``（Docker Compose 中挂卷到 ``/data/archives``）。
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol

DEFAULT_ARCHIVE_DIR = Path.cwd() / "data" / "archives"


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class RecordLike(Protocol):
    """归档所需的最小记录接口（避免与 engine 循环导入）。"""

    def to_dict(self) -> dict[str, Any]: ...


@dataclass
class ArchiveState:
    """单个轮次的归档状态，随 ``GET /runs/{id}`` 一并返回。"""

    # pending（轮次运行中）-> archiving（转存中）-> archived / failed
    status: str = "pending"
    # 明细当前服务来源：memory（常驻记录）或 archive_file（磁盘归档）
    detail_source: str = "memory"
    directory: str | None = None
    path: str | None = None
    filename: str | None = None
    record_count: int = 0
    bytes: int | None = None
    sha256: str | None = None
    attempts: int = 0
    started_at: str | None = None
    archived_at: str | None = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "detail_source": self.detail_source,
            "directory": self.directory,
            "path": self.path,
            "filename": self.filename,
            "record_count": self.record_count,
            "bytes": self.bytes,
            "sha256": self.sha256,
            "attempts": self.attempts,
            "started_at": self.started_at,
            "archived_at": self.archived_at,
            "error": self.error,
        }


@dataclass(frozen=True)
class ArchiveInfo:
    path: Path
    filename: str
    record_count: int
    bytes: int
    sha256: str


def _fsync_directory(directory: Path) -> None:
    """rename 后 fsync 目录，保证发布动作落盘；个别文件系统不支持时忽略。"""
    try:
        fd = os.open(directory, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def stream_write_json_array(
    tmp_path: Path,
    final_path: Path,
    records: list[RecordLike],
) -> ArchiveInfo:
    """把 records 按 seq 顺序流式写成一个 JSON 数组文件并原子发布。

    全程不构造完整 JSON 字符串、不一次性读入文件，额外内存 O(单条记录)。
    该函数是同步阻塞函数，调用方应放在线程中执行。
    """
    tmp_path.parent.mkdir(parents=True, exist_ok=True)

    digest = hashlib.sha256()

    def emit(fh: Any, chunk: bytes) -> None:
        fh.write(chunk)
        digest.update(chunk)

    with open(tmp_path, "wb") as fh:
        emit(fh, b"[")
        for index, record in enumerate(records):
            if index:
                emit(fh, b",")
            # 紧凑分隔符：归档是机器消费的明细，保持与接口同字段、同顺序
            payload = json.dumps(
                record.to_dict(),
                ensure_ascii=False,
                separators=(",", ":"),
            )
            emit(fh, payload.encode("utf-8"))
        emit(fh, b"]")
        fh.flush()
        os.fsync(fh.fileno())

    os.replace(tmp_path, final_path)  # 原子发布：读者只会看到完整文件
    _fsync_directory(final_path.parent)

    stat_result = final_path.stat()
    return ArchiveInfo(
        path=final_path,
        filename=final_path.name,
        record_count=len(records),
        bytes=stat_result.st_size,
        sha256=digest.hexdigest(),
    )


class ArchiveStore:
    """归档目录与写盘入口。"""

    def __init__(self, root: Path) -> None:
        self.root = root

    @classmethod
    def from_env(cls) -> "ArchiveStore":
        raw = os.environ.get("ARCHIVE_DIR", "").strip()
        root = Path(raw).expanduser() if raw else DEFAULT_ARCHIVE_DIR
        return cls(root)

    def path_for(self, run_id: str) -> Path:
        return self.root / f"{run_id}.json"

    async def archive(self, run_id: str, records: list[RecordLike]) -> ArchiveInfo:
        """在线程中完成一次转存与发布；失败时异常原样抛给调用方标记 failed。"""
        final_path = self.path_for(run_id)
        tmp_path = self.root / (
            f".{run_id}.json.tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        )
        try:
            return await asyncio.to_thread(
                stream_write_json_array, tmp_path, final_path, records
            )
        finally:
            # 正常路径下 tmp 已被 rename 走；失败路径下清理残留临时文件
            try:
                tmp_path.unlink()
            except FileNotFoundError:
                pass
            except OSError:
                pass


# 进程级单例：目录在进程启动时由 ARCHIVE_DIR 决定
archive_store = ArchiveStore.from_env()
