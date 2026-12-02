#!/usr/bin/env python3
"""归档功能端到端自测（仅用 Python 标准库）。

前置：target 样例服务与两个 loadgen 实例已启动，例如：

    # 主实例（归档目录可正常写）
    ARCHIVE_DIR=/workspace/data/archives \
      python3 -m uvicorn app.loadgen.main:app --host 127.0.0.1 --port 8000
    # 写盘失败实例（ARCHIVE_DIR 指向一个普通文件路径，建目录必失败）
    ARCHIVE_DIR=/dev/null \
      python3 -m uvicorn app.loadgen.main:app --host 127.0.0.1 --port 8002
    # 目标样例
    python3 -m uvicorn app.target.main:app --host 127.0.0.1 --port 8001

核对内容：
  A. 迟到响应场景：超时记录的 late_* 字段写齐；全部 HTTP 收尾后自动归档；
     GET /runs/{id} 可见归档状态与冻结汇总；归档后 /requests 仍是按 seq 的
     原字段 JSON 数组，且与磁盘归档文件逐 JSON 相等、sha256/字节数一致；
     下载端点字节一致。并在轮次刚结束时抢拍一次 /requests，比对归档前后内容。
  B. 大明细（8000 条）归档后，用分块流式下载该归档的同时另起一轮小压测，
     验证下载期间其他轮次照常按计划发包、时序正常。
  C. 写盘失败实例：archive.status=failed 且 error 非空；已结束轮次的
     /requests 仍返回完整明细（含迟到结果），汇总恒等式成立；retry 被接受
     （202），磁盘仍坏时再次 failed，但明细始终不丢。

退出码 0 表示全部硬性核对通过（失败实例不可达时 C 段记 SKIP）。
"""
from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

EXPECTED_KEYS = [
    "seq",
    "planned_offset_seconds",
    "planned_at",
    "status",
    "actual_send_offset_seconds",
    "actual_send_at",
    "wait_before_send_ms",
    "response_latency_ms",
    "status_code",
    "error",
    "late_response_received",
    "late_response_latency_ms",
    "late_status_code",
    "late_error",
]

CHECKS: list[tuple[str, bool, str]] = []
SKIPS: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    CHECKS.append((name, bool(ok), detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if detail else ""))
    return bool(ok)


def skip(name: str, detail: str) -> None:
    SKIPS.append(name)
    print(f"[SKIP] {name} -- {detail}")


def http_json(method: str, url: str, payload: dict | None = None, timeout: float = 15.0):
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = resp.read()
        return resp.status, dict(resp.headers), json.loads(body.decode("utf-8"))


def http_get_bytes(url: str, timeout: float = 60.0) -> tuple[object, bytes]:
    with urllib.request.urlopen(url, timeout=timeout) as resp:
        # 返回 HTTPMessage，其 .get 对 header 名大小写不敏感
        return resp.headers, resp.read()


def wait_report(base: str, run_id: str, timeout: float = 40.0, interval: float = 0.05):
    """轮询单轮报告；返回最后一次报告与观察到的 archive 状态序列。"""
    deadline = time.monotonic() + timeout
    seen_statuses: list[str] = []
    last = None
    while time.monotonic() < deadline:
        try:
            _, _, report = http_json("GET", f"{base}/runs/{run_id}", timeout=5)
        except Exception as exc:  # 服务瞬时不可用不应直接判死
            last = None
            time.sleep(interval)
            continue
        last = report
        st = report.get("archive", {}).get("status")
        if st and (not seen_statuses or seen_statuses[-1] != st):
            seen_statuses.append(st)
        if report.get("state") == "finished" and st in ("archived", "failed"):
            return report, seen_statuses
        time.sleep(interval)
    return last, seen_statuses


def post_late_run(base: str, target: str) -> dict:
    cfg = {
        "target_url": target,
        "rate": 10,
        "duration_seconds": 2,
        "max_in_flight": 3,
        "response_timeout_seconds": 0.3,
        "on_full": "skip",
    }
    _, _, run = http_json("POST", f"{base}/runs", cfg)
    return run


def validate_records_shape(records: list[dict], planned: int) -> bool:
    if len(records) != planned:
        check("明细条数 == planned", False, f"got {len(records)} want {planned}")
        return False
    seqs = [r.get("seq") for r in records]
    if seqs != list(range(planned)):
        check("明细按 seq 0..N-1 排列", False, "seq 不连续")
        return False
    key_sets = {tuple(sorted(r.keys())) for r in records}
    if key_sets != {tuple(sorted(EXPECTED_KEYS))}:
        check("每条记录字段与原契约一致", False, f"keys={key_sets}")
        return False
    check("明细条数/seq/原字段集合", True, f"{planned} 条，14 个原字段")
    return True


def section_late_and_archive(args) -> str | None:
    print("\n=== A. 迟到响应 + 自动归档 + 归档前后明细一致 ===")
    base = args.good_base
    run = post_late_run(base, args.target)
    rid = run["id"]
    print(f"run_id={rid} target={args.target}")

    # 抢拍：刚观察到 finished 就立刻拉一次明细（可能命中转存中内存，也可能已切到文件）
    early_snapshot: dict | None = None
    early_report: dict | None = None
    early_src_status: str | None = None
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        _, _, rep = http_json("GET", f"{base}/runs/{rid}")
        if rep.get("state") == "finished":
            early_report = rep
            early_src_status = rep.get("archive", {}).get("status")
            _, body = http_get_bytes(f"{base}/runs/{rid}/requests")
            early_snapshot = json.loads(body.decode("utf-8"))
            break
        time.sleep(0.01)

    report, seen = wait_report(base, rid)
    if report is None:
        check("轮次结束并归档", False, "轮询超时无报告")
        return None
    print("观察到的 archive 状态序列:", " -> ".join(seen))
    check("轮次状态 finished", report.get("state") == "finished", report.get("state"))
    arch = report.get("archive", {})
    check(
        "归档终态 archived",
        arch.get("status") == "archived",
        f"status={arch.get('status')} error={arch.get('error')}",
    )
    if arch.get("status") != "archived":
        return rid

    summary = report["summary"]
    check(
        "汇总恒等式 planned=sent+missed",
        summary["planned"] == summary["sent"] + summary["missed"],
        f"planned={summary['planned']} sent={summary['sent']} missed={summary['missed']}",
    )
    check(
        "汇总恒等式 sent=success+timeout+error",
        summary["sent"]
        == summary["success"] + summary["timeout"] + summary["error"] + summary["in_flight"],
        json.dumps({k: summary[k] for k in ("sent", "success", "timeout", "error", "in_flight")}, ensure_ascii=False),
    )
    check("迟到场景确实产生超时", summary["timeout"] > 0, f"timeout={summary['timeout']}")
    check("在途峰值不超过名额", summary["peak_in_flight"] <= 3, f"peak={summary['peak_in_flight']}")
    check("归档成功后内存逐条记录已释放", report.get("records_in_memory") == 0,
          f"records_in_memory={report.get('records_in_memory')}")
    check("归档元数据完整", bool(arch.get("path")) and arch.get("record_count") == summary["planned"]
          and bool(arch.get("sha256")) and bool(arch.get("bytes")),
          f"bytes={arch.get('bytes')} record_count={arch.get('record_count')}")

    # 归档后通过 /requests 拿数组（FileResponse 流式路径）
    headers, body = http_get_bytes(f"{base}/runs/{rid}/requests")
    served = json.loads(body.decode("utf-8"))
    validate_records_shape(served, summary["planned"])
    check("/requests 响应为 JSON 数组", isinstance(served, list))
    check("/requests Content-Type 为 application/json",
          headers.get("Content-Type", "").startswith("application/json"),
          headers.get("Content-Type", ""))
    check("/requests Content-Length 与归档字节数一致",
          int(headers.get("Content-Length", -1)) == arch["bytes"],
          f"header={headers.get('Content-Length')} archive={arch['bytes']}")

    # 迟到结果写齐核对
    late = [r for r in served if r.get("late_response_received") is True]
    check("超时记录均带迟到响应", len(late) == summary["timeout"] and len(late) > 0,
          f"timeout={summary['timeout']} late_filled={len(late)}")
    if late:
        l0 = late[0]
        check("迟到响应状态码/耗时已记录",
              l0.get("late_status_code") == 200 and 900 <= (l0.get("late_response_latency_ms") or 0) <= 3000,
              f"code={l0.get('late_status_code')} latency={l0.get('late_response_latency_ms')}ms")
        check("超时记录主状态保持 timeout", all(r["status"] == "timeout" for r in late))

    # 与磁盘归档文件逐 JSON 相等 + 校验和
    archive_path = Path(arch["path"])
    disk_bytes = archive_path.read_bytes()
    disk_records = json.loads(disk_bytes.decode("utf-8"))
    check("磁盘归档文件存在且为 JSON 数组", isinstance(disk_records, list))
    check("/requests 内容 == 磁盘归档文件", served == disk_records)
    check("磁盘文件 sha256 == 报告值",
          hashlib.sha256(disk_bytes).hexdigest() == arch["sha256"],
          arch["sha256"][:16])
    check("磁盘文件字节数 == 报告值", len(disk_bytes) == arch["bytes"], f"{len(disk_bytes)} vs {arch['bytes']}")

    # 归档前后抢拍内容一致性
    if early_snapshot is not None:
        check("归档边缘抢拍的明细 == 归档后明细", early_snapshot == served,
              f"抢拍时 archive.status={early_src_status}")
        if early_report is not None:
            check("归档前后汇总保持一致（冻结）",
                  early_report.get("summary") == report.get("summary"))
            check("抢拍时明细条数完整", len(early_snapshot) == summary["planned"],
                  f"early={len(early_snapshot)} status={early_src_status}")
    else:
        check("归档边缘抢拍明细", False, "未在 40s 内观察到 finished")

    # 下载端点
    dl_headers, dl_body = http_get_bytes(f"{base}/runs/{rid}/archive/download")
    check("下载端点字节 == 磁盘归档", dl_body == disk_bytes)
    cd = dl_headers.get("Content-Disposition", "")
    check("下载端点带附件文件名", "attachment" in cd and arch["filename"] in cd, cd)

    # GET /runs 列表也能看到归档状态
    _, _, runs = http_json("GET", f"{base}/runs")
    listed = next((r for r in runs if r["id"] == rid), None)
    check("GET /runs 列表含该轮归档状态",
          listed is not None and listed.get("archive", {}).get("status") == "archived")
    return rid


def section_big_and_concurrent_small(args) -> None:
    print("\n=== B. 大归档流式下载期间，其他轮次照常发包 ===")
    base = args.good_base
    # 用「高频计划 + 单名额 + 超长慢目标 + 短时限 + skip」低成本造出 8000 条明细：
    # 第 1 条发出后占住唯一名额直到 15s 慢响应结束（远长于高频调度循环本身），
    # 因此其余 7999 条在整个计划窗口内全部立即记漏发，严格只有 1 条实发；
    # 不把 8000 个请求压到样例目标，归档文件仍约 2.8MB / 8000 条。
    base_target = args.target.split("?")[0]
    big_cfg = {
        "target_url": f"{base_target}?delay_ms=15000",
        "rate": 4000,
        "duration_seconds": 2,
        "max_in_flight": 1,
        "response_timeout_seconds": 0.2,
        "on_full": "skip",
    }
    _, _, big_run = http_json("POST", f"{base}/runs", big_cfg)
    bid = big_run["id"]
    planned_big = big_run["planned_count"]
    print(f"big run_id={bid} planned={planned_big} (1 sent + {planned_big - 1} missed 设计)")
    big_report, _ = wait_report(base, bid, timeout=60)
    arch = big_report.get("archive", {}) if big_report else {}
    check("大轮次归档成功", arch.get("status") == "archived",
          f"status={arch.get('status')} err={arch.get('error')} bytes={arch.get('bytes')}")
    if big_report:
        bs = big_report["summary"]
        check("大轮次条数结构符合设计（1 实发 + 其余漏发，恒等式成立）",
              bs["planned"] == planned_big and bs["sent"] == 1 and bs["missed"] == planned_big - 1
              and bs["timeout"] == 1 and bs["planned"] == bs["sent"] + bs["missed"],
              json.dumps({k: bs[k] for k in ("planned", "sent", "missed", "timeout")}, ensure_ascii=False))
        check("8000 条归档后内存记录已释放", big_report.get("records_in_memory") == 0,
              f"records_in_memory={big_report.get('records_in_memory')}")
    check("大归档文件有足够体量验证分块（>1MB）", (arch.get("bytes") or 0) > 1_000_000,
          f"bytes={arch.get('bytes')}")

    # 后台分块流式下载大归档，边下边算 sha256，记录耗时与块数
    download_result: dict = {}

    def streaming_download() -> None:
        t0 = time.monotonic()
        conn = http.client.HTTPConnection(base.replace("http://", ""), timeout=60)
        try:
            conn.request("GET", f"/runs/{bid}/requests", headers={"Accept": "application/json"})
            resp = conn.getresponse()
            digest = hashlib.sha256()
            nbytes = 0
            chunks = 0
            while True:
                chunk = resp.read(65536)
                if not chunk:
                    break
                digest.update(chunk)
                nbytes += len(chunk)
                chunks += 1
            download_result["status"] = resp.status
            download_result["bytes"] = nbytes
            download_result["sha256"] = digest.hexdigest()
            download_result["chunks"] = chunks
            download_result["seconds"] = time.monotonic() - t0
        except Exception as exc:
            download_result["error"] = f"{type(exc).__name__}: {exc}"
        finally:
            conn.close()

    t = threading.Thread(target=streaming_download, daemon=True)
    t.start()
    time.sleep(0.2)  # 确保下载已开始

    # 下载进行中另起一轮小压测（2s 计划窗口）
    small_target = args.target.split("?")[0] + "?delay_ms=20"
    small_cfg = {
        "target_url": small_target,
        "rate": 50,
        "duration_seconds": 2,
        "max_in_flight": 20,
        "response_timeout_seconds": 2,
        "on_full": "skip",
    }
    t_small_start = time.monotonic()
    _, _, small_run = http_json("POST", f"{base}/runs", small_cfg)
    sid = small_run["id"]
    small_report, _ = wait_report(base, sid, timeout=30)
    small_wall = time.monotonic() - t_small_start
    t.join(timeout=30)

    check("流式下载大归档完成", download_result.get("status") == 200
          and download_result.get("bytes") == arch.get("bytes"),
          f"result={download_result} archive_bytes={arch.get('bytes')}")
    if arch.get("sha256"):
        check("流式下载 sha256 与归档一致", download_result.get("sha256") == arch["sha256"],
              f"{download_result.get('chunks')} chunks, {download_result.get('bytes')} bytes, "
              f"{download_result.get('seconds'):.3f}s")
    print(f"  大归档流式下载：{download_result.get('bytes')} 字节 / "
          f"{download_result.get('chunks')} 个 64KiB 块 / {download_result.get('seconds'):.3f}s")

    if small_report:
        ss = small_report["summary"]
        waits = []
        _, body = http_get_bytes(f"{base}/runs/{sid}/requests")
        small_records = json.loads(body.decode("utf-8"))
        waits = [r["wait_before_send_ms"] for r in small_records
                 if r.get("wait_before_send_ms") is not None]
        max_wait = max(waits) if waits else None
        check("下载期间小轮次正常结束并归档",
              small_report.get("state") == "finished"
              and small_report.get("archive", {}).get("status") == "archived",
              f"state={small_report.get('state')} archive={small_report.get('archive', {}).get('status')}")
        check("下载期间小轮次全部成功无漏发",
              ss["success"] == ss["planned"] and ss["missed"] == 0 and ss["timeout"] == 0,
              json.dumps({k: ss[k] for k in ("planned", "success", "missed", "timeout")}, ensure_ascii=False))
        check("下载期间调度时刻未被阻塞（发前等待 max < 100ms）",
              max_wait is not None and max_wait < 100, f"max_wait={max_wait}ms wall={small_wall:.2f}s")
        check("小轮次端到端耗时符合 2s 计划窗口（< 6s）", small_wall < 6, f"wall={small_wall:.2f}s")


def section_failure(args) -> None:
    print("\n=== C. 写盘失败实例：明细不丢、状态可见、可重试 ===")
    base = args.fail_base
    try:
        http_json("GET", f"{base}/healthz", timeout=3)
    except Exception as exc:
        skip("C 写盘失败核对", f"失败实例 {base} 不可达（{exc}）；请用 ARCHIVE_DIR=/dev/null 启动 8002")
        return

    run = post_late_run(base, args.target)
    rid = run["id"]
    print(f"fail run_id={rid}")
    report, seen = wait_report(base, rid, timeout=40)
    if report is None:
        check("失败实例轮次结束", False, "轮询超时")
        return
    arch = report.get("archive", {})
    print("观察到的 archive 状态序列:", " -> ".join(seen))
    check("写盘失败被标记 failed", arch.get("status") == "failed",
          f"status={arch.get('status')} error={arch.get('error')}")
    check("失败原因已记录", bool(arch.get("error")), arch.get("error") or "")
    check("失败后明细来源仍为内存", arch.get("detail_source") == "memory")
    check("失败后内存记录仍在", report.get("records_in_memory") == report["summary"]["planned"],
          f"records_in_memory={report.get('records_in_memory')}")

    _, body = http_get_bytes(f"{base}/runs/{rid}/requests")
    reqs = json.loads(body.decode("utf-8"))
    validate_records_shape(reqs, report["summary"]["planned"])
    late = [r for r in reqs if r.get("late_response_received") is True]
    check("失败后仍可查完整迟到明细", len(late) == report["summary"]["timeout"] and len(late) > 0,
          f"late={len(late)} timeout={report['summary']['timeout']}")
    s = report["summary"]
    check("失败后轮次汇总恒等式仍成立",
          s["planned"] == s["sent"] + s["missed"]
          and s["sent"] == s["success"] + s["timeout"] + s["error"],
          json.dumps({k: s[k] for k in ("planned", "sent", "missed", "success", "timeout", "error")}, ensure_ascii=False))

    # retry：磁盘仍坏 -> 202 接受，再次 failed，明细依旧完整
    try:
        status, _, retry_report = http_json("POST", f"{base}/runs/{rid}/archive/retry", payload={})
    except urllib.error.HTTPError as exc:
        status = exc.code
        retry_report = json.loads(exc.read().decode())
    check("retry 返回 202", status == 202, f"HTTP {status}")
    report2, _ = wait_report(base, rid, timeout=20)
    arch2 = report2.get("archive", {}) if report2 else {}
    check("重试后仍为 failed（坏目录未修复）且 attempts 增加",
          arch2.get("status") == "failed" and arch2.get("attempts", 0) >= 2,
          f"status={arch2.get('status')} attempts={arch2.get('attempts')}")
    _, body2 = http_get_bytes(f"{base}/runs/{rid}/requests")
    reqs2 = json.loads(body2.decode("utf-8"))
    check("重试失败后明细仍完整", len(reqs2) == s["planned"])

    # 已失败轮次的下载端点应 409
    try:
        http_get_bytes(f"{base}/runs/{rid}/archive/download")
        check("失败轮次下载端点返回 409", False, " unexpectedly 200")
    except urllib.error.HTTPError as exc:
        check("失败轮次下载端点返回 409", exc.code == 409, f"HTTP {exc.code}")


def main() -> int:
    parser = argparse.ArgumentParser(description="归档功能端到端自测")
    parser.add_argument("--good-base", default="http://127.0.0.1:8000")
    parser.add_argument("--archive-dir", default=str(Path(__file__).resolve().parent.parent / "data" / "archives"))
    parser.add_argument("--target", default="http://127.0.0.1:8001/echo?delay_ms=1200")
    parser.add_argument("--fail-base", default="http://127.0.0.1:8002")
    args = parser.parse_args()

    print(f"good loadgen : {args.good_base}")
    print(f"archive dir  : {args.archive_dir}")
    print(f"target       : {args.target}")
    print(f"fail loadgen : {args.fail_base}")

    rid_a = section_late_and_archive(args)
    if rid_a is not None:
        section_big_and_concurrent_small(args)
    section_failure(args)

    passed = sum(1 for _, ok, _ in CHECKS if ok)
    failed = sum(1 for _, ok, _ in CHECKS if not ok)
    print("\n" + "=" * 64)
    print(f"核对项：{passed} 通过 / {failed} 失败 / {len(SKIPS)} 跳过")
    if SKIPS:
        print("跳过：" + "; ".join(SKIPS))
    if failed:
        print("失败项：")
        for name, ok, detail in CHECKS:
            if not ok:
                print(f"  - {name} -- {detail}")
        return 1
    print("全部硬性核对通过 ✓")
    return 0


if __name__ == "__main__":
    sys.exit(main())
