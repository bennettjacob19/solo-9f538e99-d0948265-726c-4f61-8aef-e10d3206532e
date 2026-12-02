# 开环压测服务 + 可调时延样例

发版前压测工具：`loadgen` 按固定间隔排出计划并向目标实发请求（开环），`target` 是响应时延可调的本地 HTTP 样例。值班员可分别核算压测端的漏发与目标端的响应耗时。

## 快速开始

```bash
docker compose up --build
# 压测服务:  http://localhost:8000/docs
# 样例服务:  http://localhost:8001/docs
```

无 Docker 时本地直跑（效果与 compose 相同的两条命令）：

```bash
pip install -r requirements.txt
uvicorn app.target.main:app --port 8001 &
uvicorn app.loadgen.main:app --port 8000 &
# 此时 target_url 用 http://localhost:8001/echo（compose 网络内用 http://target:8001/echo）
```

## 从 /docs 试跑

1. 打开 `http://localhost:8000/docs` → `POST /runs` → Try it out。
2. 请求体内置三个示例，直接选用即可：
   - **快响应**：目标 20ms 时延、名额 20 → 预期全部成功，无漏发无超时；
   - **名额占满（skip）**：目标 800ms 时延、名额仅 4、时限 0.3s → 预期大量漏发 + 超时；
   - **名额占满（wait）**：同上但等空位 → 部分请求在本间隔内等到名额后发出。
3. 用返回的 `id` 调 `GET /runs/{id}` 看汇总，`GET /runs/{id}/requests` 看逐次明细。
4. 样例服务的时延可在 `http://localhost:8001/docs` 调：`POST /config` 改全局默认，`GET /echo?delay_ms=X` 逐请求覆盖。

命令行复跑（仅标准库）：`python3 scripts/run_scenario.py '<target_url>' <rate> <duration> <max_in_flight> <timeout> <skip|wait>`

## 压测参数（POST /runs）

| 字段 | 含义 |
|---|---|
| `target_url` | 目标地址 |
| `rate` | 压测速率（计划请求数/秒），间隔 = 1/rate |
| `duration_seconds` | 持续时间；计划数 = rate × duration |
| `max_in_flight` | 在途上限（并发名额） |
| `response_timeout_seconds` | 响应时限：发出后到时未收完响应即记超时 |
| `on_full` | 名额占满时：`skip` 直接跳过记漏发；`wait` 在本间隔内等空位，等不到记漏发 |
| `http_timeout_seconds` | 可选，底层 HTTP 硬超时兜底，缺省 max(30, 4×响应时限) |

## 语义约定

- **开环**：全部计划时刻启动前一次性排定，发送情况不影响后续计划时刻。
- **到点处理**：有空位就发；满了按 `on_full` 跳过或只在本间隔内等空位；等到的按实际发出时刻记发前等待。
- **超时**：发出后 `response_timeout_seconds` 内未收完响应记 `timeout`；HTTP 调用不中断，**结束才归还名额**，迟到的响应仍算超时（结果记入 `late_*` 字段）。
- **名额**：只在 HTTP 调用彻底结束时归还，因此慢目标会真实占住名额、挤压后续计划。
- **计时**：成功请求分开记录 `wait_before_send_ms`（实发−计划）与 `response_latency_ms`（实发→收完响应）。

## 报告

- `GET /runs/{id}` → 汇总：`planned / sent / missed / timeout / success / error / peak_in_flight`，以及成功请求的响应耗时与发前等待统计（min/avg/max）。
- `GET /runs/{id}/requests` → 按计划时刻（seq）列出各次：状态、计划/实发时刻（相对偏移 + 墙钟）、发前等待、响应耗时、状态码、迟到结果。
- 状态取值：`pending`（未到时）、`in_flight`、`success`、`timeout`、`error`（传输层失败）、`missed`（漏发）。
- 恒等式便于核算：`planned = sent + missed`，`sent = success + timeout + error`（运行中另有 `pending/in_flight`）。

## 实测结果（本环境直跑 uvicorn，与 compose 同命令）

| 场景 | 参数 | 结果 |
|---|---|---|
| A 快响应 | 20ms 时延，rate=50，4s，名额 20，时限 2s，skip | 计划 200 / 实发 200 / 漏发 0 / 超时 0；响应耗时 avg 23.8ms；发前等待 avg 0.28ms；在途峰值 2 |
| B 名额占满 skip | 800ms 时延，rate=20，5s，名额 4，时限 0.3s | 计划 100 / 实发 24 / 漏发 76 / 超时 24；在途峰值 4（未超上限）；超时请求迟到响应 ~805ms 仍记 timeout |
| C 名额占满 wait | 同 B，on_full=wait | 实发 28 / 漏发 72；等到空位的请求发前等待最大 31ms（< 间隔 50ms） |
| D 目标不可达 | http://localhost:9999，rate=5，1s | 实发 5 / error 5（ConnectError），名额正常归还 |
| E 等待后成功 | 120ms 时延，rate=20，3s，名额 2，时限 2s，wait | 实发 49 全成功；响应耗时 avg 123ms 与发前等待 avg 25ms 分开记录；漏发 11 |

核对均通过：`planned = sent + missed`、`peak_in_flight ≤ max_in_flight`。

## 文件结构

```
app/loadgen/engine.py   调度引擎：计划排布、名额池、超时判定、记录
app/loadgen/main.py     压测服务 API
app/loadgen/schemas.py  参数模型（含 /docs 示例）
app/target/main.py      可调时延样例服务
scripts/run_scenario.py 试跑/核对脚本（仅标准库）
Dockerfile / docker-compose.yml
```

## 待补项

- 本环境无 Docker 守护进程，`docker-compose.yml` 未实际执行过；已用与 compose 完全相同的 uvicorn 命令本地验证两个服务。建议在有 Docker 的机器上 `docker compose up --build` 复核一次。
- 仅支持 GET、无自定义请求头/请求体；压测目标鉴权、POST 压测需扩展。
- 运行历史仅存内存、无保留期与清理；无中途取消接口（DELETE /runs/{id}）。
- 无速率突变/爬坡（ramp-up）计划，无分位数（p95/p99）统计，目前只有 min/avg/max。
- 高并发（>数千 RPS）未压测过；如需大规模，建议多 worker 或分布式改造。
