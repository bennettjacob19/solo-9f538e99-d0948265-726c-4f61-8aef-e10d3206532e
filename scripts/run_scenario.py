#!/usr/bin/env python3
"""试跑工具：发起一次压测，等结束后打印汇总与明细抽样。仅用标准库。

用法:
    python3 scripts/run_scenario.py <target_url> <rate> <duration_s> <max_in_flight> <timeout_s> <skip|wait>

示例:
    python3 scripts/run_scenario.py 'http://localhost:8001/echo?delay_ms=20' 50 4 20 2 skip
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

    while True:
        time.sleep(0.5)
        report = get(f"/runs/{run_id}")
        if report["state"] == "finished":
            break

    print("\n== 汇总 ==")
    print(json.dumps(report["summary"], ensure_ascii=False, indent=2))

    reqs = get(f"/runs/{run_id}/requests")
    s = report["summary"]
    assert s["planned"] == s["sent"] + s["missed"] + s["pending"], "planned != sent + missed"
    assert s["sent"] == s["success"] + s["timeout"] + s["error"] + s["in_flight"]
    assert s["peak_in_flight"] <= max_in_flight, "在途峰值超过上限!"
    print("核对: planned == sent + missed ✓  peak_in_flight <= 上限 ✓")

    print("\n== 明细抽样（前 3 条 + 后 3 条） ==")
    for rec in reqs[:3] + reqs[-3:]:
        print(json.dumps(rec, ensure_ascii=False))


if __name__ == "__main__":
    main()
