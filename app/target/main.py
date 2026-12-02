"""可调响应时延的本地 HTTP 样例服务。

- GET  /echo?delay_ms=200   按指定时延（毫秒）后返回；不传则用全局默认时延
- GET  /config              查看全局默认时延
- POST /config              调整全局默认时延，body: {"delay_ms": 200}
- GET  /healthz             健康检查（无时延）
"""
import asyncio
from datetime import datetime, timezone

from fastapi import FastAPI
from pydantic import BaseModel, Field

MAX_DELAY_MS = 60_000.0

app = FastAPI(
    title="可调时延样例服务",
    description="压测目标样例：响应前按可调时延等待，支持逐请求覆盖与全局默认值。",
    version="1.0.0",
)

_STATE = {"delay_ms": 100.0}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


class DelayConfig(BaseModel):
    delay_ms: float = Field(..., ge=0, le=MAX_DELAY_MS, description="全局默认响应时延，毫秒")

    model_config = {"json_schema_extra": {"examples": [{"delay_ms": 800}]}}


@app.get("/echo")
async def echo(delay_ms: float | None = None) -> dict:
    """等待 delay_ms（缺省用全局默认）后返回。"""
    if delay_ms is None:
        delay = _STATE["delay_ms"]
    else:
        delay = min(max(delay_ms, 0.0), MAX_DELAY_MS)
    started = _now()
    await asyncio.sleep(delay / 1000.0)
    return {"delay_ms": delay, "started_at": started, "finished_at": _now()}


@app.get("/config")
def get_config() -> dict:
    return {"delay_ms": _STATE["delay_ms"], "max_delay_ms": MAX_DELAY_MS}


@app.post("/config")
def set_config(config: DelayConfig) -> dict:
    _STATE["delay_ms"] = config.delay_ms
    return {"delay_ms": _STATE["delay_ms"]}


@app.get("/healthz")
def healthz() -> dict:
    return {"status": "ok"}
