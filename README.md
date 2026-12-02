# 开环压测服务 + 可调时延样例

发版前压测工具：`loadgen` 按固定间隔排出计划并向目标实发请求（开环），`target` 是响应时延可调的本地 HTTP 样例。值班员可分别核算压测端的漏发与目标端的响应耗时；轮次结束后逐条明细会自动流式转存到本地磁盘，归档发布成功即释放常驻内存记录，并可从磁盘按原契约下载。

## 快速开始

```bash
docker compose up --build
# 压测服务:  http://localhost:8000/docs
# 样例服务:  http://localhost:8001/docs
# 归档目录:  宿主机 ./data/archives（容器内 /data/archives，已挂卷）
```

无 Docker 时本地直跑（效果与 compose 相同的两条命令；归档目录可用 `ARCHIVE_DIR` 覆盖，缺省 `./data/archives`）：

```bash
pip install -r requirements.txt
ARCHIVE_DIR=/workspace/data/archives \
  uvicorn app.target.main:app --port 8001 &
ARCHIVE_DIR=/workspace/data/archives \
  uvicorn app.loadgen.main:app --port 8000 &
# 此时 target_url 用 http://localhost:8001/echo（compose 网络内用 http://target:8001/echo）
```

## 从 /docs 试跑（含迟到响应与归档核对）

1. 打开 `http://localhost:8000/docs` → `POST /runs` → Try it out。
2. 请求体内置四个示例，直接选用：
   - **快响应**：目标 20ms 时延、名额 20 → 预期全部成功，无漏发无超时；
   - **名额占满（skip）**：目标 800ms 时延、名额仅 4、时限 0.3s → 预期大量漏发 + 超时；
   - **名额占满（wait）**：同上但等空位 → 部分请求在本间隔内等到名额后发出；
   - **迟到响应 + 明细归档**：目标 1200ms 时延、名额 3、时限 0.3s、rate=10、2s → 实测 **计划 20 / 实发 6 / 漏发 14 / 超时 6**，6 条超时的迟到响应（~1205ms、HTTP 200）全部写入 `late_*` 字段，随后自动归档。
3. 用返回的 `id` 调 `GET /runs/{id}`：先看 `state` 与 `summary`，再看新增的 `archive` 块（`status: pending→archiving→archived/failed`、`detail_source`、文件路径、字节数、sha256、`records_in_memory`）。
4. `GET /runs/{id}/requests` 仍返回按 `seq` 排序的原字段 JSON 数组：归档前由内存提供，归档后由磁盘归档文件分块流式提供，内容逐字节一致。
5. `GET /runs/{id}/archive/download` 下载归档文件（附件名即 `<id>.json`，内容就是同一个 JSON 数组）；若归档写盘失败，`POST /runs/{id}/archive/retry` 可在修复磁盘后重试。
6. 样例服务的时延可在 `http://localhost:8001/docs` 调：`POST /config` 改全局默认，`GET /echo?delay_ms=X` 逐请求覆盖。

命令行复跑（仅标准库）：`python3 scripts/run_scenario.py '<target_url>' <rate> <duration> <max_in_flight> <timeout> <skip|wait>`，脚本会等到归档终态并打印归档块与核对断言。

归档功能的交付自测脚本（仅标准库，需先起服务）：

```bash
python3 scripts/verify_archive.py \
  --good-base http://127.0.0.1:8000 \
  --archive-dir /workspace/data/archives \
  --target 'http://127.0.0.1:8001/echo?delay_ms=1200' \
  --fail-base http://127.0.0.1:8002
# 写盘失败实例（ARCHIVE_DIR 指向 /dev/null，建目录必然失败）：
ARCHIVE_DIR=/dev/null uvicorn app.loadgen.main:app --port 8002
# 进程内确定性流水线自测（慢盘窗口 / 并发不阻塞 / 失败重试状态机，21 项）：
PYTHONPATH=.pydeps python3 scripts/selftest_pipeline.py
```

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

环境变量 `ARCHIVE_DIR`：归档目录，缺省为进程工作目录下 `data/archives`；Compose 中固定为 `/data/archives` 并绑定挂载 `./data/archives`。

## 语义约定

- **开环**：全部计划时刻启动前一次性排定，发送情况不影响后续计划时刻。
- **到点处理**：有空位就发；满了按 `on_full` 跳过或只在本间隔内等空位；等到的按实际发出时刻记发前等待。
- **超时**：发出后 `response_timeout_seconds` 内未收完响应记 `timeout`；HTTP 调用不中断，**结束才归还名额**，迟到的响应仍算超时（结果记入 `late_*` 字段）。
- **名额**：只在 HTTP 调用彻底结束时归还，因此慢目标会真实占住名额、挤压后续计划。
- **计时**：成功请求分开记录 `wait_before_send_ms`（实发−计划）与 `response_latency_ms`（实发→收完响应）。

## 明细归档（本次新增）

值班长轮压测结束后还要查漏发与迟到响应，归档流水线保证「**先收尾、后发布、成功才释放**」：

1. **收尾闸门**：调度循环结束后，引擎 `gather` 全部已发请求的执行任务——包括超时后仍在飞行的 HTTP 调用；只有所有 HTTP 调用彻底结束、`late_*` 迟到结果全部写进记录，才把轮次置为 `finished` 并启动归档。
2. **流式转存**：`app/loadgen/archive.py` 把 `records` 按 `seq` 顺序逐条 `to_dict()`、紧凑序列化，分块写入 `<ARCHIVE_DIR>/<run_id>.json.tmp-*` 临时文件；写完 `flush + fsync` 后 `os.replace` **原子发布**为 `<run_id>.json`，并 fsync 目录。归档文件本身就是 `GET /runs/{id}/requests` 的契约：按 seq 排列的原字段 JSON 数组（14 个字段不变）。
3. **状态可见**：`GET /runs/{id}` 的 `archive` 块给出 `status`（`pending/archiving/archived/failed`）、`detail_source`（`memory/archive_file`）、`path/filename/record_count/bytes/sha256/attempts/started_at/archived_at/error`，顶层另有 `records_in_memory`。
4. **成功释放**：归档发布成功后先冻结汇总（`_final_summary`），再把 `records` 置空，常驻逐条记录释放；此后 `/requests` 与下载端点都走磁盘文件。
5. **失败保明细**：建目录/写临时文件/rename 任一环节抛错（目录不存在且不可建、只读、磁盘满等），状态置 `failed` 并记录 `error`，**内存记录原样保留**：转存中与失败时 `/requests` 仍返回完整数组，汇总用结束时冻结的统计照常可查。修复磁盘后 `POST /runs/{id}/archive/retry`（返回 202，后台执行，带任务强引用与锁）重新归档；已归档再调重试返回 409。
6. **内存不随条数增长**：写盘侧按条序列化、64KiB 级缓冲分块写；读侧归档后的 `/requests` 直接返回 `FileResponse`（Starlette 分块发送，带 `Content-Length/ETag`），下载端点同理。服务端归档读写的额外内存只与单条记录/块大小有关。
7. **不阻塞其他轮次**：所有磁盘 I/O 经 `asyncio.to_thread` 在线程池执行；每个轮次是独立 asyncio 任务与独立归档锁，转存/下载期间其他轮次的调度循环照常按计划时刻发包（见实测 B 与进程内自测）。
8. **接口行为矩阵**：

   | 轮次/归档状态 | `GET /runs/{id}/requests` | `GET /runs/{id}/archive/download` |
   |---|---|---|
   | 运行中（pending） | 内存实时数组（含 pending/in_flight） | 409 |
   | 已结束、archiving | 内存完整数组 | 409（尚未发布） |
   | 已结束、failed | 内存完整数组（含迟到结果） | 409 |
   | archived 且文件在 | 磁盘 JSON 数组（FileResponse 流式） | 200 附件下载 |
   | archived 但文件丢失 | 410 Gone | 410 Gone |

## 报告

- `GET /runs/{id}` → 汇总：`planned / sent / missed / timeout / success / error / peak_in_flight`，以及成功请求的响应耗时与发前等待统计（min/avg/max）；归档后汇总来自结束瞬间的冻结值，不依赖已释放的记录。
- `GET /runs/{id}/requests` → 按计划时刻（seq）列出各次：状态、计划/实发时刻（相对偏移 + 墙钟）、发前等待、响应耗时、状态码、迟到结果。归档后响应体与磁盘 `<run_id>.json` 完全相同。
- 状态取值：`pending`（未到时）、`in_flight`、`success`、`timeout`、`error`（传输层失败）、`missed`（漏发）。
- 恒等式便于核算：`planned = sent + missed`，`sent = success + timeout + error`（运行中另有 `pending/in_flight`）。

## 实测结果

### 基线场景（本环境直跑 uvicorn，与 compose 同命令；2026-12-02 复跑与原记录一致）

| 场景 | 参数 | 结果 |
|---|---|---|
| A 快响应 | 20ms 时延，rate=50，4s，名额 20，时限 2s，skip | 计划 200 / 实发 200 / 漏发 0 / 超时 0；响应耗时 avg 23.8ms；发前等待 avg 0.28ms；在途峰值 2 |
| B 名额占满 skip | 800ms 时延，rate=20，5s，名额 4，时限 0.3s | 计划 100 / 实发 24 / 漏发 76 / 超时 24；在途峰值 4；超时请求迟到响应 ~805ms 仍记 timeout |
| C 名额占满 wait | 同 B，on_full=wait | 实发 28 / 漏发 72；等到空位的请求发前等待最大 31ms（< 间隔 50ms） |
| D 目标不可达 | http://localhost:9999，rate=5，1s | 实发 5 / error 5（ConnectError），名额正常归还 |
| E 等待后成功 | 120ms 时延，rate=20，3s，名额 2，时限 2s，wait | 实发 49 全成功；响应耗时 avg 123ms 与发前等待 avg 25ms 分开记录；漏发 11 |

### 归档功能自测（本次交付，Python 3.11 + fastapi 0.165 + uvicorn 0.55 + httpx 0.29；12 核/15G 沙箱）

`python3 scripts/verify_archive.py`：**46 项核对全部通过**（最终干净复跑日志 `/tmp/final-verify.log`；先重启两个实例并清空 `data/archives` 后执行，数字随运行有几字节/毫秒级波动）。

| 核对组 | 实测结果（最终复跑） |
|---|---|
| A 迟到+归档+前后一致 | 1200ms 场景（run `5bf53cf1b2b3`）：20 计划 / 6 实发 / 14 漏发 / 6 超时；6 条迟到响应 latency 约 1204–1207ms、`late_status_code=200`，主状态保持 timeout。状态序列实测 `archiving -> archived`；轮询在结束边缘抢拍到 `archiving` 时的内存明细，与归档后 `/requests`、磁盘文件三者 deep-equal；归档 7211B、sha256 与报告一致；`Content-Length=7211`、`Content-Type: application/json`；下载端点字节与磁盘一致且带 `Content-Disposition: attachment; filename="<id>.json"`；归档前后汇总相等；`records_in_memory=0` |
| B 大归档流式下载+并发轮次 | 8000 条夹具（run `77f21ea7884f`，rate=4000×2s、名额 1、目标 15s、时限 0.2s）严格 1 实发/1 超时/7999 漏发；归档 2,856,705B；裸 HTTP 客户端按 64KiB 分 44 块流式下载 0.017s，边下边算 sha256 与归档一致；下载进行中并发的小轮（100 计划、rate=50、2s、20ms 目标）100/100 成功、漏发 0、发前等待 max 1.0ms、端到端 2.09s |
| C 写盘失败+重试 | `ARCHIVE_DIR=/dev/null` 实例（run `ee39441fb437`）：归档 `failed`，error=`FileExistsError: [Errno 17] File exists: '/dev/null'`；`detail_source=memory`、`records_in_memory=20`；`/requests` 仍返回 20 条且 6 条迟到字段齐全；恒等式成立；retry 返回 202，坏目录未修复时 attempts 升到 2 且仍 failed，明细始终 20 条；失败轮下载端点 409 |
| 进程内流水线 `scripts/selftest_pipeline.py` | **21 项全部通过**（日志 `/tmp/final-pipeline.log`）：慢盘装饰器（归档线程先 sleep 0.8s）下稳定观察到 `archiving` 且 6000 条记录全在；同期启动的 100 条小轮 `state=finished` 墙钟 2.01s、发前等待 max 42.4ms/avg 1.78ms、100 全成功；6000 条归档 2,153,573B、磁盘数组 seq 0..5999 完整、14 字段契约一致；注入 PermissionError → failed 且记录保留 → 换回真实存储再归档 → archived、记录释放、文件内含迟到字段 |
| 写盘性能/内存微基准 | 50,000 条记录 / 17,972,891B 流式写盘 604ms（≈28.4 MiB/s），回读解析 50000 条 seq 完整；tracemalloc 测得写盘调用期间逐次分配的峰值约 0.02MiB（2k/20k/100k 条同量级），不随条数增长 |
| 工程核对 | 全部 Python 文件 `py_compile` 通过；`/openapi.json` 含 7 个路径（含 2 个新归档端点）与 4 个 /docs 请求示例；`docker-compose.yml` 通过 YAML 解析且 loadgen 含 `ARCHIVE_DIR=/data/archives` 与 `./data/archives:/data/archives`；两个服务 `/docs` 均返回 200；运行日志无 traceback、无 5xx、无 `.tmp-*` 残留 |

核对均通过：`planned = sent + missed`、`peak_in_flight ≤ max_in_flight`、明细 seq 连续且字段集合不变、归档前后内容一致。

## 文件结构

```
app/loadgen/engine.py      调度引擎：计划排布、名额池、超时判定、记录、归档状态机与汇总冻结
app/loadgen/archive.py     新增：ArchiveState、ArchiveStore、流式 JSON 数组写盘（临时文件+原子发布+sha256）
app/loadgen/main.py        压测服务 API：/requests 归档后流式返回、归档下载、失败重试
app/loadgen/schemas.py     参数模型（含 /docs 四个示例，含迟到+归档场景）
app/target/main.py         可调时延样例服务
scripts/run_scenario.py   试跑/核对脚本（仅标准库，已展示归档状态与断言）
scripts/verify_archive.py  新增：归档端到端自测（迟到/前后一致/大文件流式+并发/写盘失败+重试，46 项）
scripts/selftest_pipeline.py 新增：进程内确定性流水线自测（慢盘窗口/并发不阻塞/失败重试，21 项）
Dockerfile / docker-compose.yml  （compose 为 loadgen 挂载归档卷并注入 ARCHIVE_DIR）
```

## 待补项

- **本沙箱无 Docker 守护进程也无 docker CLI，`docker compose up --build` 未实际执行**；已用与 compose 完全相同的 uvicorn 命令（含 `ARCHIVE_DIR` 与端口）在本机完成全部实测，compose YAML 已通过解析校验。建议在有 Docker 的机器上 `docker compose up --build` 复核一次卷挂载与 `/docs` 演示。
- 运行历史注册表（`RUNS`）仍只在进程内存：服务重启后 `GET /runs/{id}` 会 404，但已发布的 `<id>.json` 归档文件留在 `./data/archives`；后续可加启动时扫描归档目录重建只读轮次索引/列表。
- 归档目前无保留期/清理/配额（长期长轮压测会持续占用磁盘）；可加按天数或总容量的轮转清理，以及归档目录磁盘水位告警。
- 归档文件为紧凑 JSON 数组（便于与 `/requests` 同契约直接流式下发）；如需更易追加/分片的格式可另出 JSONL 或按 seq 分片。
- 仅支持 GET、无自定义请求头/请求体；压测目标鉴权、POST 压测需扩展。
- 无中途取消接口（DELETE /runs/{id}）；无速率突变/爬坡（ramp-up）计划，无分位数（p95/p99）统计，目前只有 min/avg/max。
- 超高 RPS（本次自测中 rate=2000 全量打单进程样例曾造成目标排队、时延秒级，属既有容量边界）未做系统压测；归档路径本身在 5 万条/18MB 下写盘 0.6s、流式下载正常。如需大规模，建议多 worker、目标与压测分离部署或分布式改造。
