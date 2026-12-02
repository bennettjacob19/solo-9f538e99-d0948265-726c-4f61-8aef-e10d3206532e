"""压测服务的请求模型。"""
from enum import Enum

from pydantic import BaseModel, Field


class OnFullPolicy(str, Enum):
    """在途名额占满时的处理策略。"""

    skip = "skip"  # 直接跳过，记为漏发
    wait = "wait"  # 在本间隔内等空位，等不到才记漏发


class RunConfig(BaseModel):
    """一次开环压测的参数。"""

    target_url: str = Field(
        ...,
        description="目标地址，例如 http://target:8001/echo?delay_ms=50",
        examples=["http://target:8001/echo"],
    )
    rate: float = Field(..., gt=0, le=5000, description="压测速率，计划请求数/秒")
    duration_seconds: float = Field(..., gt=0, le=3600, description="持续时间，秒")
    max_in_flight: int = Field(..., ge=1, le=10000, description="在途上限（并发名额）")
    response_timeout_seconds: float = Field(
        ..., gt=0, le=600, description="响应时限：发出后超过该时长未收完响应即记超时"
    )
    on_full: OnFullPolicy = Field(
        default=OnFullPolicy.skip,
        description="名额占满时：skip=直接跳过记漏发；wait=在本间隔内等空位，等不到记漏发",
    )
    http_timeout_seconds: float | None = Field(
        default=None,
        gt=0,
        le=3600,
        description="底层 HTTP 调用的硬超时（兜底，防止名额永不归还）。缺省取 max(30, 4×响应时限)",
    )

    model_config = {
        "json_schema_extra": {
            "examples": [
                {
                    "summary": "快响应（目标 20ms 时延，名额充足）",
                    "value": {
                        "target_url": "http://target:8001/echo?delay_ms=20",
                        "rate": 50,
                        "duration_seconds": 4,
                        "max_in_flight": 20,
                        "response_timeout_seconds": 2,
                        "on_full": "skip",
                    },
                },
                {
                    "summary": "名额占满（目标 800ms 时延，名额仅 4，skip）",
                    "value": {
                        "target_url": "http://target:8001/echo?delay_ms=800",
                        "rate": 20,
                        "duration_seconds": 5,
                        "max_in_flight": 4,
                        "response_timeout_seconds": 0.3,
                        "on_full": "skip",
                    },
                },
                {
                    "summary": "名额占满（等空位策略 wait）",
                    "value": {
                        "target_url": "http://target:8001/echo?delay_ms=800",
                        "rate": 20,
                        "duration_seconds": 5,
                        "max_in_flight": 4,
                        "response_timeout_seconds": 0.3,
                        "on_full": "wait",
                    },
                },
                {
                    "summary": "迟到响应 + 明细归档（1200ms 时延、时限 0.3s）",
                    "value": {
                        "target_url": "http://target:8001/echo?delay_ms=1200",
                        "rate": 10,
                        "duration_seconds": 2,
                        "max_in_flight": 3,
                        "response_timeout_seconds": 0.3,
                        "on_full": "skip",
                    },
                },
            ]
        }
    }
