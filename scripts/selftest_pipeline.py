#!/usr/bin/env python3
"""归档流水线的进程内确定性自测（需要 target 样例在 127.0.0.1:8001 运行）。

三类核对：
1. 转存窗口：把归档存储包一层「先在工作线程睡 0.8s 再真写盘」的慢盘，
   轮次 finished 后应能观察到 archive.status=archiving 且 records 仍为全量；
   归档成功后 status=archived、records 释放为 []、磁盘文件 seq 完整。
2. 慢盘转存期间并发启动另一轮小压测：小轮的发前等待 max 应远小于间隔，
   端到端耗时贴合 2s 计划窗口——证明归档 I/O 不阻塞事件循环、不影响其他轮次发包。
3. 写盘失败状态机：注入总是抛错的存储 -> archive_now 标记 failed 且记录保留；
   换回真实存储再 retry（直接再调 archive_now）-> archived 且记录释放。

直接运行：python3 scripts/selftest_pipeline.py
依赖 app 包（本仓库 requirements）；若依赖装在 .pydeps，用：
  PYTHONPATH=/workspace/.pydeps python3 scripts/selftest_pipeline.py
"""
from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
# 本脚本只导入本仓库自己的代码，显式加入仓库根目录，避免依赖运行目录
sys.path.insert(0, str(REPO))
os.environ.setdefault("ARCHIVE_DIR", str(REPO / "data" / "selftest-pipeline"))

from app.loadgen import engine as engine_mod  # noqa: E402
from app.loadgen.archive import ArchiveStore  # noqa: E402
from app.loadgen.engine import RequestRecord, Run  # noqa: E402
from app.loadgen.schemas import OnFullPolicy, RunConfig  # noqa: E402

PASS = 0
FAIL = 0


def check(name: str, ok: bool, detail: str = "") -> None:
    global PASS, FAIL
    if ok:
        PASS += 1
        print(f"[PASS] {name}" + (f" -- {detail}" if detail else ""))
    else:
        FAIL += 1
        print(f"[FAIL] {name}" + (f" -- {detail}" if detail else ""))


async def wait_until(predicate, timeout: float, interval: float = 0.01) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        await asyncio.sleep(interval)
    return False


class SlowStore:
    """装饰真实 ArchiveStore：archive 先在线程里停顿，模拟慢盘/大文件转存窗口。"""

    def __init__(self, real: ArchiveStore, delay: float) -> None:
        self._real = real
        self._delay = delay
        self.root = real.root

    async def archive(self, run_id, records):
        await asyncio.to_thread(time.sleep, self._delay)
        return await self._real.archive(run_id, records)


class FailingStore:
    def __init__(self, root: Path) -> None:
        self.root = root

    async def archive(self, run_id, records):
        raise PermissionError("injected disk write failure (read-only)")


def cfg_fast_big() -> RunConfig:
    return RunConfig(
        target_url="http://127.0.0.1:8001/echo?delay_ms=5",
        rate=2000,
        duration_seconds=3,
        max_in_flight=200,
        response_timeout_seconds=2,
        on_full=OnFullPolicy.skip,
    )


def cfg_small() -> RunConfig:
    return RunConfig(
        target_url="http://127.0.0.1:8001/echo?delay_ms=20",
        rate=50,
        duration_seconds=2,
        max_in_flight=20,
        response_timeout_seconds=2,
        on_full=OnFullPolicy.skip,
    )


async def main() -> int:
    real_store = engine_mod.archive_store
    print(f"真实归档目录: {real_store.root}")

    # ---------- 1+2：慢盘转存窗口 + 并发轮次调度 ----------
    engine_mod.archive_store = SlowStore(real_store, delay=0.8)
    big = Run(cfg_fast_big())
    big.start()
    planned_big = big.planned_count
    print(f"[big] id={big.id} planned={planned_big}")

    ok = await wait_until(lambda: big.state == "finished", timeout=20)
    check("大轮次调度+HTTP 收尾结束", ok, f"state={big.state}")
    await asyncio.sleep(0.05)  # 让 archive_now 把状态切到 archiving

    check("转存中状态为 archiving", big.archive.status == "archiving", big.archive.status)
    check("转存期间逐条记录仍完整保留", len(big.records) == planned_big,
          f"records={len(big.records)} planned={planned_big}")
    rep_mid = big.report()
    check("单轮报告可见 archiving 状态", rep_mid["archive"]["status"] == "archiving"
          and rep_mid["records_in_memory"] == planned_big)
    # 转存期间汇总照常
    check("转存期间汇总可查且恒等式成立",
          rep_mid["summary"]["planned"] == rep_mid["summary"]["sent"] + rep_mid["summary"]["missed"])

    # 此刻启动小轮次：它的 2s 计划窗口与大轮的慢归档（0.8s+写盘）重叠。
    # 注意 SlowStore 会给所有归档加 0.8s 停顿，所以调度节拍只看 state=finished
    # 时刻与结束时冻结的汇总（归档成功后 records 会释放，不能再遍历 records）。
    small = Run(cfg_small())
    t0 = time.monotonic()
    small.start()
    ok = await wait_until(lambda: small.state == "finished", timeout=20)
    small_schedule_wall = time.monotonic() - t0
    check("并发小轮次调度与 HTTP 收尾结束", ok and small.state == "finished", f"state={small.state}")
    small_frozen = small.report()["summary"]
    waits_stat = small_frozen.get("wait_before_send_ms") or {}
    max_wait = waits_stat.get("max")
    check("慢盘转存期间小轮调度节拍未被阻塞（发前等待 max < 100ms）",
          max_wait is not None and max_wait < 100, f"max_wait={max_wait}ms avg={waits_stat.get('avg')}")
    check("小轮调度窗口贴合 2s 计划（finished 耗时 < 4s）",
          small_schedule_wall < 4, f"wall={small_schedule_wall:.2f}s")
    check("小轮全部成功",
          small_frozen["success"] == small_frozen["planned"] and small_frozen["missed"] == 0,
          f"success={small_frozen['success']} planned={small_frozen['planned']} missed={small_frozen['missed']}")
    ok = await wait_until(lambda: small.archive.status in ("archived", "failed"), timeout=15)
    check("并发小轮次随后归档成功", ok and small.archive.status == "archived",
          f"archive={small.archive.status} err={small.archive.error}")

    ok = await wait_until(lambda: big.archive.status in ("archived", "failed"), timeout=15)
    check("大轮慢归档最终成功", ok and big.archive.status == "archived",
          f"status={big.archive.status} err={big.archive.error}")
    check("归档成功后大轮内存记录已释放", big.records == [] and big.report()["records_in_memory"] == 0)
    check("归档元数据条数/校验和", big.archive.record_count == planned_big and bool(big.archive.sha256),
          f"count={big.archive.record_count} bytes={big.archive.bytes}")
    disk = json.loads(Path(big.archive.path).read_text(encoding="utf-8"))
    check("磁盘归档为 JSON 数组且 seq 完整",
          isinstance(disk, list) and len(disk) == planned_big
          and [r["seq"] for r in disk] == list(range(planned_big)))
    contract_keys = list(
        RequestRecord(seq=0, planned_offset=0.0, planned_at=datetime.now(timezone.utc),
                      planned_mono=0.0).to_dict().keys()
    )
    check("磁盘归档字段契约一致", all(list(r.keys()) == contract_keys for r in disk[:50]))

    # ---------- 3：写盘失败 -> 状态保留 -> 重试成功释放 ----------
    engine_mod.archive_store = FailingStore(real_store.root)
    fail_run = Run(cfg_small())
    fail_run.records = [
        RequestRecord(
            seq=0,
            planned_offset=0.0,
            planned_at=datetime.now(timezone.utc),
            planned_mono=0.0,
            status="timeout",
            late_response_received=True,
            late_response_latency_ms=1200.0,
            late_status_code=200,
        )
    ]
    st = await fail_run.archive_now()
    check("写盘失败标记 failed", st.status == "failed" and "injected disk write failure" in (st.error or ""),
          st.error or "")
    check("失败后记录保留在内存", len(fail_run.records) == 1 and fail_run.report()["records_in_memory"] == 1)
    check("失败状态 detail_source=memory", fail_run.archive.detail_source == "memory")

    engine_mod.archive_store = real_store
    st2 = await fail_run.archive_now()
    check("修复后重试归档成功", st2.status == "archived", st2.error or "")
    check("重试成功后记录释放", fail_run.records == [] and fail_run.report()["records_in_memory"] == 0)
    retry_disk = json.loads(Path(st2.path).read_text(encoding="utf-8"))
    check("重试归档文件含迟到字段",
          len(retry_disk) == 1 and retry_disk[0]["status"] == "timeout"
          and retry_disk[0]["late_status_code"] == 200
          and retry_disk[0]["late_response_latency_ms"] == 1200.0)

    print("\n" + "=" * 60)
    print(f"进程内自测：{PASS} 通过 / {FAIL} 失败")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
