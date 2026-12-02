"""开环压测调度引擎。

核心语义：
- 按固定间隔（1/速率）在持续时间内排出全部计划时刻，后续计划时刻不受发送情况影响（开环）；
- 到点有空位就发；满了按策略 skip（直接漏发）或 wait（在本间隔内等空位，等不到漏发）；
- 发出后在响应时限内未收完响应记超时；HTTP 调用继续，结束才归还名额，迟到的响应仍算超时；
- 成功请求分开记录发前等待（实发时刻-计划时刻）和响应耗时（实发到收完响应）。
"""
from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from statistics import fmean

import httpx

from .archive import ArchiveState, archive_store
from .schemas import OnFullPolicy, RunConfig


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _r(value: float | None, ndigits: int = 3) -> float | None:
    return round(value, ndigits) if value is not None else None


def _stats(values: list[float]) -> dict | None:
    if not values:
        return None
    return {
        "count": len(values),
        "min": round(min(values), 3),
        "avg": round(fmean(values), 3),
        "max": round(max(values), 3),
    }


class SlotPool:
    """在途名额池。名额只在 HTTP 调用彻底结束时归还。"""

    def __init__(self, capacity: int) -> None:
        self.capacity = capacity
        self.in_use = 0
        self.peak = 0
        self._cond = asyncio.Condition()

    def _take(self) -> None:
        self.in_use += 1
        self.peak = max(self.peak, self.in_use)

    def try_acquire_now(self) -> bool:
        """到点立即抢名额：有空位就占，没有就返回 False。"""
        if self.in_use < self.capacity:
            self._take()
            return True
        return False

    async def acquire_within(self, timeout: float) -> bool:
        """在 timeout 秒内等一个空位：等到就占名额，超时返回 False。"""
        if self.try_acquire_now():
            return True
        if timeout <= 0:
            return False
        try:
            async with self._cond:
                await asyncio.wait_for(
                    self._cond.wait_for(lambda: self.in_use < self.capacity),
                    timeout,
                )
                self._take()
                return True
        except asyncio.TimeoutError:
            return False

    async def release(self) -> None:
        async with self._cond:
            self.in_use -= 1
            self._cond.notify()


@dataclass
class HttpOutcome:
    ok: bool
    latency_ms: float
    status_code: int | None = None
    error: str | None = None


@dataclass
class RequestRecord:
    """单次计划请求的记录。"""

    seq: int
    planned_offset: float  # 计划时刻，相对压测起点的秒数
    planned_at: datetime  # 计划时刻（墙钟）
    planned_mono: float  # 计划时刻（单调钟，内部调度用）
    status: str = "pending"  # pending/in_flight/success/timeout/error/missed
    actual_send_offset: float | None = None  # 实发时刻，相对压测起点的秒数
    actual_send_at: datetime | None = None
    wait_before_send_ms: float | None = None  # 发前等待 = 实发时刻 - 计划时刻
    response_latency_ms: float | None = None  # 响应耗时 = 实发到收完响应
    status_code: int | None = None
    error: str | None = None
    # 超时后 HTTP 调用仍在继续，迟到结果只作信息记录，状态保持 timeout
    late_response_received: bool | None = None
    late_response_latency_ms: float | None = None
    late_status_code: int | None = None
    late_error: str | None = None

    def to_dict(self) -> dict:
        return {
            "seq": self.seq,
            "planned_offset_seconds": round(self.planned_offset, 6),
            "planned_at": self.planned_at.isoformat(),
            "status": self.status,
            "actual_send_offset_seconds": _r(self.actual_send_offset, 6),
            "actual_send_at": self.actual_send_at.isoformat() if self.actual_send_at else None,
            "wait_before_send_ms": _r(self.wait_before_send_ms),
            "response_latency_ms": _r(self.response_latency_ms),
            "status_code": self.status_code,
            "error": self.error,
            "late_response_received": self.late_response_received,
            "late_response_latency_ms": _r(self.late_response_latency_ms),
            "late_status_code": self.late_status_code,
            "late_error": self.late_error,
        }


class Run:
    """一次压测：调度循环 + 全部请求记录。"""

    def __init__(self, config: RunConfig) -> None:
        self.id = uuid.uuid4().hex[:12]
        self.config = config
        self.interval = 1.0 / config.rate
        self.planned_count = max(1, int(round(config.duration_seconds * config.rate)))
        self.slots = SlotPool(config.max_in_flight)
        self.state = "running"  # running -> finished（全部 HTTP 调用彻底结束后）
        self.created_at = _utcnow()
        self.started_at: datetime | None = None
        self.finished_at: datetime | None = None
        self.scheduler_done = False
        self.records: list[RequestRecord] = []
        self._start_mono = 0.0
        # 归档状态：pending -> archiving -> archived / failed
        self.archive = ArchiveState(directory=str(archive_store.root))
        self._archive_lock = asyncio.Lock()
        # 结束瞬间冻结的汇总：归档释放 records 后汇总仍可照常查询
        self._final_summary: dict | None = None
        # 硬超时兜底：防止目标永不响应导致名额永不归还
        self.hard_timeout = config.http_timeout_seconds or max(
            30.0, 4.0 * config.response_timeout_seconds
        )
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(self.hard_timeout),
            limits=httpx.Limits(
                max_connections=max(100, config.max_in_flight),
                max_keepalive_connections=max(100, config.max_in_flight),
            ),
        )
        self._task: asyncio.Task | None = None
        self._archive_task: asyncio.Task | None = None

    def start(self) -> None:
        self._task = asyncio.create_task(self._run())

    def start_archive(self) -> asyncio.Task:
        """供 retry 接口后台触发归档；在 Run 上持有任务引用防止被提前回收。"""
        task = asyncio.create_task(self.archive_now())
        self._archive_task = task

        def _clear(done: asyncio.Task) -> None:
            if self._archive_task is done:
                self._archive_task = None

        task.add_done_callback(_clear)
        return task

    def start(self) -> None:
        self._task = asyncio.create_task(self._run())

    async def _run(self) -> None:
        loop = asyncio.get_running_loop()
        self.started_at = _utcnow()
        self._start_mono = loop.time()
        # 按固定间隔排出全部计划时刻
        self.records = [
            RequestRecord(
                seq=i,
                planned_offset=i * self.interval,
                planned_at=self.started_at + timedelta(seconds=i * self.interval),
                planned_mono=self._start_mono + i * self.interval,
            )
            for i in range(self.planned_count)
        ]
        in_flight: set[asyncio.Task] = set()
        try:
            for rec in self.records:
                # 睡到计划时刻；若已晚点则立即处理，后续计划时刻照旧
                remaining = rec.planned_mono - loop.time()
                if remaining > 0:
                    await asyncio.sleep(remaining)
                if await self._take_slot(rec):
                    task = asyncio.create_task(self._execute(rec))
                    in_flight.add(task)
                    task.add_done_callback(in_flight.discard)
                else:
                    rec.status = "missed"
        finally:
            self.scheduler_done = True
        # 等所有已发请求彻底结束（含超时后仍在进行的 HTTP 调用），
        # 此时迟到结果已全部写进记录，才允许发布归档
        if in_flight:
            await asyncio.gather(*in_flight, return_exceptions=True)
        self.finished_at = _utcnow()
        self.state = "finished"
        # 先冻结汇总，再转存明细；归档成功后会释放 self.records
        self._final_summary = self.summary()
        await self._client.aclose()
        await self.archive_now()

    async def archive_now(self) -> ArchiveState:
        """把逐条明细流式转存到本地磁盘并原子发布。

        - 成功：写入归档文件、校验信息入状态，随后释放常驻的 ``records``；
        - 失败：标记 ``failed`` 并保留全部记录，``/requests`` 仍返回完整明细，
          可通过 ``POST /runs/{id}/archive/retry`` 重试。
        磁盘写盘在线程中进行，不阻塞事件循环，不影响其他轮次调度。
        """
        async with self._archive_lock:
            st = self.archive
            if st.status == "archived":
                return st
            st.status = "archiving"
            st.started_at = _utcnow().isoformat()
            st.error = None
            st.attempts += 1
            try:
                info = await archive_store.archive(self.id, self.records)
            except Exception as exc:  # 目录不可建/只读/磁盘满等：保留内存明细
                st.status = "failed"
                st.detail_source = "memory"
                st.error = f"{type(exc).__name__}: {exc}"
                return st
            # 发布成功：汇总已在结束时冻结；这里补齐归档元数据后释放逐条记录
            self._final_summary = self.summary()
            st.status = "archived"
            st.detail_source = "archive_file"
            st.directory = str(archive_store.root)
            st.path = str(info.path)
            st.filename = info.filename
            st.record_count = info.record_count
            st.bytes = info.bytes
            st.sha256 = info.sha256
            st.archived_at = _utcnow().isoformat()
            st.error = None
            self.records = []
            return st

    async def _take_slot(self, rec: RequestRecord) -> bool:
        """到点抢名额：有空位就发；满了按策略跳过或在本间隔内等空位。"""
        if self.slots.try_acquire_now():
            return True
        if self.config.on_full == OnFullPolicy.skip:
            return False
        loop = asyncio.get_running_loop()
        deadline = rec.planned_mono + self.interval  # 只在本间隔内等
        return await self.slots.acquire_within(deadline - loop.time())

    async def _execute(self, rec: RequestRecord) -> None:
        loop = asyncio.get_running_loop()
        send_mono = loop.time()
        rec.status = "in_flight"
        rec.actual_send_offset = send_mono - self._start_mono
        rec.actual_send_at = self.started_at + timedelta(seconds=rec.actual_send_offset)
        rec.wait_before_send_ms = max(0.0, (send_mono - rec.planned_mono) * 1000.0)
        http_task = asyncio.create_task(self._do_http())
        done, _ = await asyncio.wait(
            {http_task}, timeout=self.config.response_timeout_seconds
        )
        if http_task in done:
            # 时限内收完响应，归还名额
            self._apply(rec, http_task.result())
            await self.slots.release()
            return
        # 到时未收完：记超时；HTTP 调用继续，结束才归还名额，迟到响应仍算超时
        rec.status = "timeout"
        try:
            outcome = await http_task
            rec.late_response_received = outcome.ok
            rec.late_response_latency_ms = outcome.latency_ms
            rec.late_status_code = outcome.status_code
            rec.late_error = outcome.error
        finally:
            await self.slots.release()

    async def _do_http(self) -> HttpOutcome:
        loop = asyncio.get_running_loop()
        t0 = loop.time()
        try:
            resp = await self._client.get(self.config.target_url)
            return HttpOutcome(
                ok=True,
                latency_ms=(loop.time() - t0) * 1000.0,
                status_code=resp.status_code,
            )
        except Exception as exc:  # 连接失败、硬超时等传输层错误
            return HttpOutcome(
                ok=False,
                latency_ms=(loop.time() - t0) * 1000.0,
                error=f"{type(exc).__name__}: {exc}",
            )

    @staticmethod
    def _apply(rec: RequestRecord, outcome: HttpOutcome) -> None:
        rec.response_latency_ms = outcome.latency_ms
        if outcome.ok:
            rec.status = "success"
            rec.status_code = outcome.status_code
        else:
            rec.status = "error"
            rec.error = outcome.error

    def summary(self) -> dict:
        counts: dict[str, int] = {}
        for rec in self.records:
            counts[rec.status] = counts.get(rec.status, 0) + 1
        sent = sum(counts.get(s, 0) for s in ("in_flight", "success", "timeout", "error"))
        latencies = [
            rec.response_latency_ms
            for rec in self.records
            if rec.status == "success" and rec.response_latency_ms is not None
        ]
        waits = [
            rec.wait_before_send_ms
            for rec in self.records
            if rec.wait_before_send_ms is not None
        ]
        return {
            "planned": len(self.records),
            "sent": sent,
            "missed": counts.get("missed", 0),
            "timeout": counts.get("timeout", 0),
            "success": counts.get("success", 0),
            "error": counts.get("error", 0),
            "in_flight": counts.get("in_flight", 0),
            "pending": counts.get("pending", 0),
            "peak_in_flight": self.slots.peak,
            "response_latency_ms": _stats(latencies),
            "wait_before_send_ms": _stats(waits),
        }

    def brief(self) -> dict:
        return {
            "id": self.id,
            "state": self.state,
            "created_at": self.created_at.isoformat(),
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "finished_at": self.finished_at.isoformat() if self.finished_at else None,
            "planned_count": self.planned_count,
            "interval_seconds": round(self.interval, 6),
            "hard_timeout_seconds": self.hard_timeout,
            "config": self.config.model_dump(),
        }

    def report(self) -> dict:
        rep = self.brief()
        rep["summary"] = (
            self._final_summary if self._final_summary is not None else self.summary()
        )
        rep["archive"] = self.archive.to_dict()
        # 归档成功释放记录后该值为 0；转存中/失败/运行中等于计划条数
        rep["records_in_memory"] = len(self.records)
        return rep
