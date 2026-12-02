"""开环压测服务 API。

- POST /runs                发起一次压测（填速率/持续时间/在途上限/响应时限/占满策略）
- GET  /runs                列出全部压测及汇总
- GET  /runs/{run_id}       单次压测的配置、状态与汇总（计划/实发/漏发/超时等）
- GET  /runs/{run_id}/requests  按计划时刻列出各次结果与实发时刻
"""
from fastapi import FastAPI, HTTPException

from .engine import Run
from .schemas import RunConfig

app = FastAPI(
    title="开环压测服务",
    description=(
        "按固定间隔排出计划并实发请求的开环压测工具。"
        "到点有空位就发，满了可跳过或在本间隔内等空位；"
        "发出后到时未收完响应记超时，HTTP 调用继续、结束才归还名额，迟到响应仍算超时。"
    ),
    version="1.0.0",
)

RUNS: dict[str, Run] = {}


def _get_run(run_id: str) -> Run:
    run = RUNS.get(run_id)
    if run is None:
        raise HTTPException(status_code=404, detail=f"run {run_id!r} not found")
    return run


@app.get("/")
def index() -> dict:
    return {
        "service": "open-loop load generator",
        "docs": "/docs",
        "endpoints": ["POST /runs", "GET /runs", "GET /runs/{id}", "GET /runs/{id}/requests"],
    }


@app.get("/healthz")
def healthz() -> dict:
    return {"status": "ok"}


@app.post("/runs", status_code=201)
async def create_run(config: RunConfig) -> dict:
    """发起一次压测，立即返回 run id 与计划数，后台按固定间隔实发。"""
    run = Run(config)
    RUNS[run.id] = run
    run.start()
    return run.report()


@app.get("/runs")
def list_runs() -> list[dict]:
    return [run.report() for run in RUNS.values()]


@app.get("/runs/{run_id}")
def get_run(run_id: str) -> dict:
    """配置、状态与汇总：计划、实发、漏发、超时、成功数及时延统计。"""
    return _get_run(run_id).report()


@app.get("/runs/{run_id}/requests")
def get_run_requests(run_id: str) -> list[dict]:
    """按计划时刻（seq）列出各次结果：状态、实发时刻、发前等待、响应耗时等。"""
    return [rec.to_dict() for rec in _get_run(run_id).records]
