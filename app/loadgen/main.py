"""开环压测服务 API。

- POST /runs                          发起一次压测（填速率/持续时间/在途上限/响应时限/占满策略）
- GET  /runs                          列出全部压测及汇总（含归档状态）
- GET  /runs/{run_id}                 单次压测的配置、状态、汇总与归档状态
- GET  /runs/{run_id}/requests        按计划时刻（seq）返回原字段 JSON 数组；
                                       归档后直接流式返回磁盘归档文件，内存不随条数增长
- GET  /runs/{run_id}/archive/download 下载归档明细文件（JSON 数组，分块传输）
- POST /runs/{run_id}/archive/retry   写盘失败后重试归档（成功后释放内存记录）

归档流水线：轮次调度结束 -> 等全部 HTTP 调用收尾、迟到结果写齐 ->
流式转存本地磁盘（临时文件 + 原子 rename）-> 发布归档 -> 释放常驻逐条记录。
转存中或写盘失败时，/requests 仍由内存中的完整记录提供。
"""
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse

from .engine import Run
from .schemas import RunConfig

app = FastAPI(
    title="开环压测服务",
    description=(
        "按固定间隔排出计划并实发请求的开环压测工具。"
        "到点有空位就发，满了可跳过或在本间隔内等空位；"
        "发出后到时未收完响应记超时，HTTP 调用继续、结束才归还名额，迟到响应仍算超时。"
        "轮次在全部 HTTP 收尾、迟到结果写齐后自动把逐条明细流式归档到本地磁盘，"
        "归档成功即释放内存记录；GET /runs/{id}/requests 归档后改为流式读取归档文件，"
        "契约不变。"
    ),
    version="1.1.0",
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
        "endpoints": [
            "POST /runs",
            "GET /runs",
            "GET /runs/{id}",
            "GET /runs/{id}/requests",
            "GET /runs/{id}/archive/download",
            "POST /runs/{id}/archive/retry",
        ],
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
    """配置、状态、汇总与归档状态：计划、实发、漏发、超时、成功数及时延统计。"""
    return _get_run(run_id).report()


@app.get("/runs/{run_id}/requests")
def get_run_requests(run_id: str):
    """按 seq 返回各次结果的原字段 JSON 数组。

    - 运行中 / 转存中 / 归档失败：直接返回内存记录（转存与失败期间明细完整可查）；
    - 已归档：返回磁盘上的归档 JSON 数组文件，FileResponse 分块发送，
      服务端额外内存不随记录条数增长。
    """
    run = _get_run(run_id)
    st = run.archive
    if st.status == "archived" and st.path:
        archive_path = Path(st.path)
        if archive_path.is_file():
            return FileResponse(archive_path, media_type="application/json")
        raise HTTPException(
            status_code=410,
            detail=f"run {run_id!r} archive is marked archived but file is missing: {st.path}",
        )
    return [rec.to_dict() for rec in run.records]


@app.get("/runs/{run_id}/archive/download")
def download_archive(run_id: str) -> FileResponse:
    """下载归档明细文件（即按 seq 排列的原字段 JSON 数组），分块传输。"""
    run = _get_run(run_id)
    st = run.archive
    if st.status != "archived" or not st.path:
        raise HTTPException(
            status_code=409,
            detail=f"archive not published yet (archive.status={st.status})",
        )
    archive_path = Path(st.path)
    if not archive_path.is_file():
        raise HTTPException(
            status_code=410,
            detail=f"archive file missing or moved: {st.path}",
        )
    return FileResponse(
        archive_path,
        media_type="application/json",
        filename=st.filename or archive_path.name,
    )


@app.post("/runs/{run_id}/archive/retry", status_code=202)
async def retry_archive(run_id: str) -> dict:
    """写盘失败后重试归档；后台执行，可轮询 GET /runs/{id} 看 archive.status。"""
    run = _get_run(run_id)
    st = run.archive
    if st.status == "archived":
        raise HTTPException(status_code=409, detail="该轮次已归档，无需重试")
    if st.status == "archiving":
        raise HTTPException(status_code=409, detail="归档正在进行中，请稍后查询")
    if run.state != "finished":
        raise HTTPException(
            status_code=409,
            detail="轮次尚未结束；归档在全部 HTTP 收尾、迟到结果写齐后自动进行",
        )
    run.start_archive()
    return run.report()
