#!/usr/bin/env python3
"""试跑工具：发起一次压测，等轮次结束与归档落盘后打印汇总、归档状态与明细抽样。仅用标准库。

用法:
    python3 scripts/run_scenario.py <target_url> <rate> <duration_s> <max_in_flight> <timeout_s> <skip|wait>

示例:
    python3 scripts/run_scenario.py 'http://localhost:8001/echo?delay_ms=1200' 10 2 3 0.3 skip
"""
import json
import sys
import time
import urllib.request

BASE = "http://localhost:8000"


def post(path: str, payload: dict) -> dict:
    req = urllib.request.Request(
        BASE + path,
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req) as resp:
        return json.load(resp)


def get(path: str):
    with urllib.request.urlopen(BASE + path) as resp:
        return json.load(resp)


def main() -> None:
    target_url, rate, duration, max_in_flight, timeout, on_full = (
        sys.argv[1],
        float(sys.argv[2]),
        float(sys.argv[3]),
        int(sys.argv[4]),
        float(sys.argv[5]),
        sys.argv[6],
    )
    run = post(
        "/runs",
        {
            "target_url": target_url,
            "rate": rate,
            "duration_seconds": duration,
            "max_in_flight": max_in_flight,
            "response_timeout_seconds": timeout,
            "on_full": on_full,
        },
    )
    run_id = run["id"]
    print(f"run_id={run_id} planned={run['planned_count']} interval={run['interval_seconds']}s")

    report = run
    while True:
        time.sleep(0.5)
        report = get(f"/runs/{run_id}")
        archive_status = report.get("archive", {}).get("status")
        if report["state"] == "finished" and archive_status in ("archived", "failed"):
            break

    print("\n== 汇总 ==")
    print(json.dumps(report["summary"], ensure_ascii=False, indent=2))

    archive = report.get("archive", {})
    print("\n== 归档 ==")
    print(json.dumps(archive, ensure_ascii=False, indent=2))
    print(f"records_in_memory={report.get('records_in_memory')}")

    reqs = get(f"/runs/{run_id}/requests")
    s = report["summary"]
    assert s["planned"] == s["sent"] + s["missed"] + s["pending"], "planned != sent + missed"
    assert s["sent"] == s["success"] + s["timeout"] + s["error"] + s["in_flight"]
    assert s["peak_in_flight"] <= max_in_flight, "在途峰值超过上限!"
    assert [r["seq"] for r in reqs] == list(range(s["planned"])), "明细未按 seq 排列!"
    if archive["status"] == "archived":
        assert report["records_in_memory"] == 0, "归档成功后内存记录应已释放"
        assert len(reqs) == archive["record_count"] == s["planned"]
    print("核对: planned == sent + missed ✓  peak_in_flight <= 上限 ✓  seq 连续 ✓")
    if archive["status"] == "archived":
        print(f"核对: 归档成功且内存记录已释放 ✓  明细来源={archive['detail_source']}")
    elif archive["status"] == "failed":
        print(f"提示: 归档写盘失败（{archive.get('error')}），明细仍由内存完整提供；"
              f"修复 ARCHIVE_DIR 后可 POST /runs/{run_id}/archive/retry 重试")

    print("\n== 明细抽样（前 3 条 + 后 3 条） ==")
    for rec in reqs[:3] + reqs[-3:]:
        print(json.dumps(rec, ensure_ascii=False))


if __name__ == "__main__":
    main()
