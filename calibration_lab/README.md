# 硬件实验室校准队列服务

一个零第三方依赖（仅 Python 3.9+ 标准库）的校准队列系统，包含四个可独立
启动的组件：

| 组件 | 文件 | 角色 |
| --- | --- | --- |
| 队列服务 | `queue_service.py` | HTTP API + SQLite 持久化，管理请求状态、租约、执行位与仪器互斥 |
| 工作进程 | `worker.py` | 领取请求、在仪器上启动/接管校准、续约、回报结果，可同时跑多个 |
| 仪器模拟器 | `simulator.py` | 模拟仪器上的校准代理；校准由模拟器自身线程执行，进程退出不影响校准 |
| 集成测试 | `integration_test.py` | 真实子进程驱动的一键本地集成测试 |

辅助脚本：`run_integration_test.sh`（一条命令跑测试）、`smoke_simulator.py`
（模拟器冒烟）、`smoke_e2e_timed.py`（timed 模式全自动端到端冒烟）、
`common.py`（HTTP 工具）。

---

## 1. 快速开始

需要三个终端（也可用 `smoke_e2e_timed.py` 一键体验全自动流程）：

```bash
# 终端 1：队列服务（未完成上限 100、执行位 2、租约 15 秒）
python3 -I queue_service.py --port 8080 --db ./data/queue/queue.db \
    --max-unfinished 100 --max-execution-slots 2 --lease-seconds 15

# 终端 2：仪器模拟器（manual 模式：校准何时结束完全由调用方控制）
python3 -I simulator.py --port 8100 --state-dir ./data/simulator \
    --instruments INST-A,INST-B,INST-C --mode manual

# 终端 3、4…：工作进程（可起任意多个，它们并发领取不同仪器的请求）
python3 -I worker.py --queue http://127.0.0.1:8080 \
    --simulator http://127.0.0.1:8100 --worker-id worker-1 --lease-seconds 10
```

### 一条命令跑集成测试（自带数据，80 秒预算）

```bash
./run_integration_test.sh
# 等价于：python3 -I integration_test.py
```

测试用真实子进程启动队列、模拟器和 4 个工作进程，随机选择本地端口，
数据写在临时目录（结束时打印路径，日志保留在其中），约 15 秒跑完，
覆盖提交上限、非队头阻塞、执行位、仪器互斥、慢校准续约、工作进程被
SIGKILL、队列 SIGKILL 后重启、过期重领、迟到/伪造回执等 26 项检查。

---

## 2. 核心语义

### 2.1 请求生命周期

```
QUEUED ──claim──▶ RUNNING ──complete(success=true)──▶ SUCCEEDED
                     │  └──────complete(success=false)─▶ FAILED
                     └──租约过期后可被任意 worker 重新 claim（reclaim）
```

- 每次 claim 生成新的 `attempt_id`，`attempts` 计数 +1。
- 只有 **状态为 RUNNING、`attempt_id` 匹配且租约未过期** 的回执才被接受；
  其他一切续约/回执（过期 attempt、伪造 attempt、终态后的迟到回执）一律
  `409` 拒绝，**请求状态与已确认结果不发生任何变化**。
- 终态（SUCCEEDED/FAILED）不可变。

### 2.2 租约（lease）与慢校准

- claim 时携带 `lease_seconds`，worker 后台线程按租约 1/3 周期持续续约。
- **只要续约持续有效，校准想跑多久就跑多久**，不会被别人重领
  （集成测试场景 6 显式验证跨越 2 个租约周期的慢校准）。
- 持有租约的 worker 退出（崩溃/SIGKILL）后续约停止；租约过期后，
  等仪器空闲，其他 worker 可以重新领取并重新执行该请求。

### 2.3 仪器互斥、执行位与非队头阻塞

- 同一台仪器同一时刻最多一项 RUNNING 校准（SQLite 事务内原子判定）。
- 全局同时运行的校准数受 `--max-execution-slots` 约束。
- claim 的候选选择：**按 FIFO 扫描队列，但跳过仪器正忙的请求**——
  忙碌仪器排在队头的积压不会挡住空闲仪器排在队尾的请求开工。
- 执行位占满时，只允许重领租约已过期的 RUNNING（不新增运行数），
  QUEUED 请求继续等待，绝不突破执行位上限。

### 2.4 校准与工作进程解耦

- 校准启动后由**仪器模拟器自己的线程**执行；worker 退出甚至被 SIGKILL，
  仪器上的校准继续运行并继续占用仪器。
- worker 重领过期请求后，若发现仪器仍被旧校准占用，会等待仪器空闲，
  再用新的 `attempt_id` 重新执行一次校准。

### 2.5 持久化与强制重启

- 队列全部状态在 SQLite（WAL 模式），写操作在 `BEGIN IMMEDIATE` 事务中
  原子提交；模拟器状态在本地 JSON 文件（原子 rename 落盘）。
- 队列被 `SIGKILL` 后用同一个 `--db` 重启：
  - SUCCEEDED/FAILED 的结果原样可查；
  - QUEUED 请求继续可领取；
  - RUNNING 请求仍是 RUNNING，**继续占用仪器与执行位**，
    租约过期后可被重领。
- 模拟器重启后，运行中的校准继续占用仪器，已完成的回执仍可取回。

### 2.6 提交容量上限

- 未完成请求 = QUEUED + RUNNING，数量受 `--max-unfinished` 限制。
- 满了之后提交明确返回 `503`，带 `retryable: true`、`retry_after_seconds`
  和中文提示，提交方按提示重试即可。

---

## 3. HTTP 接口

所有请求/响应均为 JSON。

### 3.1 队列服务（默认 8080）

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查 |
| `POST /requests` | 提交校准请求 |
| `POST /requests/claim` | 工作进程领取（新任务或过期重领） |
| `POST /requests/{id}/renew` | 续约 |
| `POST /requests/{id}/complete` | 回报完成结果 |
| `GET /requests/{id}` | 查询单条请求状态与结果 |
| `GET /requests?state=RUNNING` | 列出请求（可选状态过滤） |
| `GET /snapshot` | 状态计数与 RUNNING 明细（运维观察） |

#### 提交请求

```bash
curl -s -X POST http://127.0.0.1:8080/requests \
  -H 'Content-Type: application/json' \
  -d '{"instrument_id":"INST-A","payload":{"range":"10V"}}'
# 201
# {"request":{"id":"REQ-xxxx","instrument_id":"INST-A","state":"QUEUED", ...}}

# 队列满时：
# 503 {"error":"queue capacity reached","limit":100,"unfinished":100,
#      "retryable":true,"retry_after_seconds":2,"hint":"未完成请求数已达上限，请稍后重试提交。"}
```

#### 领取

```bash
curl -s -X POST http://127.0.0.1:8080/requests/claim \
  -d '{"worker_id":"worker-1","lease_seconds":10}'
# 200 {"request":{... "state":"RUNNING","attempt_id":"ATT-xxxx",
#                 "_claim_mode":"new" | "reclaim", ...}}
# 无可领取工作：200 {"request":null,"reason":"no claimable work"}
# 可选字段 "instruments":["INST-A"] 限定只领取某些仪器
```

#### 续约 / 回报

```bash
curl -s -X POST http://127.0.0.1:8080/requests/REQ-xxxx/renew \
  -d '{"attempt_id":"ATT-xxxx","lease_seconds":10}'

curl -s -X POST http://127.0.0.1:8080/requests/REQ-xxxx/complete \
  -d '{"attempt_id":"ATT-xxxx","success":true,"result":{"gain":1.002}}'
# 失败回执：{"attempt_id":"...","success":false,"error":"out of tolerance"}
# 不匹配的 attempt / 已过期 / 终态后：409 {"error":"... (late receipt rejected)"}
```

#### 查询

```bash
curl -s http://127.0.0.1:8080/requests/REQ-xxxx
# {"request":{"id":...,"state":"SUCCEEDED","result":{...},"attempts":1,
#             "lease_active":false,"created_at":...,"updated_at":...}}
```

### 3.2 仪器模拟器（默认 8100）

| 方法与路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查 |
| `GET /instruments` | 全部仪器状态（idle/busy、当前 attempt、历史 attempt） |
| `GET /instruments/{id}` | 单台仪器状态 |
| `POST /instruments/{id}/calibrations` | 在仪器上启动校准（忙时 409） |
| `POST /instruments/{id}/finish` | **测试专用**：手动结束校准，控制结束时机与成败 |
| `GET /instruments/{id}/result?attempt_id=...` | 取某次校准的回执（未结束 404） |

```bash
# manual 模式：测试精确控制校准何时结束
curl -s -X POST http://127.0.0.1:8100/instruments/INST-A/finish \
  -d '{"attempt_id":"ATT-xxxx","success":true,"result":{"gain":1.002}}'
# 也可以模拟失败：{"attempt_id":"...","success":false,"error":"sensor drift"}
```

`timed` 模式下模拟器按 `--timed-duration`（或启动请求里的 `duration`）
自动结束校准，不需要调用 finish，适合演示与常规运行。

---

## 4. 命令行参数

### queue_service.py

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `--port` / `--host` | 8080 / 127.0.0.1 | 监听地址（端口传 0 表示系统分配） |
| `--db` | `./data/queue/queue.db` | SQLite 文件路径 |
| `--max-unfinished` | 100 | 未完成请求（QUEUED+RUNNING）上限 |
| `--max-execution-slots` | 2 | 全局同时运行校准数上限 |
| `--lease-seconds` | 15 | 默认租约时长（claim 可按请求覆盖） |

### simulator.py

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `--port` / `--host` | 8100 / 127.0.0.1 | 监听地址 |
| `--state-dir` | `./data/simulator` | 本地状态文件目录 |
| `--instruments` | `INST-A,INST-B,INST-C` | 逗号分隔的仪器 ID |
| `--mode` | `manual` | `manual`（测试控制结束）/ `timed`（自动结束） |
| `--timed-duration` | 5.0 | timed 模式下校准时长（秒） |

### worker.py

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `--queue` | `http://127.0.0.1:8080` | 队列服务地址 |
| `--simulator` | `http://127.0.0.1:8100` | 仪器模拟器地址 |
| `--worker-id` | 自动生成 | 工作进程标识（会记录在请求的 `claimed_by`） |
| `--lease-seconds` | 10 | 每次领取/续约的租约时长 |
| `--instruments` | 全部 | 可选，逗号分隔，只领取指定仪器的请求 |

---

## 5. 集成测试覆盖的场景

`integration_test.py` 以真实多进程方式验证（短租约 3 秒，加快过期类用例）：

1. **提交上限**：达到上限后第 11 次提交得到 503 + 可重试提示；完成一条
   腾出名额后提交恢复成功。
2. **非队头阻塞 + 执行位**：INST-1 队头积压时，队尾的 INST-2 请求先开工；
   执行位占满后再领取返回空；仪器未空闲前其积压不会被二次领取。
3. **迟到/伪造回执**：过期 attempt 的续约 409、完成回执 409 且状态/结果
   不变；伪造 attempt 409；重领成功后旧 attempt 再报失败仍 409，已确认
   结果保持不变。
4. **工作进程退出**：SIGKILL 持有校准的 worker，仪器上校准继续；租约
   过期后另一 worker 自动重领，等仪器空闲后用新 attempt 重新执行并完成；
   旧进程的迟到回执被拒。
5. **队列强制重启**：SIGKILL 队列并同端口重启后，已确认结果可查、
   RUNNING 校准继续占用仪器与执行位、QUEUED 请求继续被处理。
6. **慢校准续约**：校准持续超过 2 个租约周期，持续续约下始终由同一
   attempt 执行并正常完成。
7. **端到端校验**：全部请求 SUCCEEDED、所有仪器回到空闲。

测试结束打印形如：

```
============================================================
全部通过：26 项检查 ✓  用时 15.2s（预算 80s）
日志与数据保留在: /tmp/caliblab-it-xxxxxxxx
```

失败时自动打印各进程日志最后 40 行，便于定位。

---

## 6. 设计说明与边界

- **存储**：队列用 SQLite WAL + 短连接，写操作串行化并在单条
  `BEGIN IMMEDIATE` 事务内完成「检查容量/仪器/执行位 → 写入」，
  保证多 worker 并发 claim 的原子性；读请求不阻塞写。
- **时钟**：租约时间使用各进程本地 `time.time()`，部署时要求节点时钟
  基本同步（本机一体化部署天然满足）。
- **队列重启窗口**：worker 的所有 HTTP 调用都有连接级重试，队列恢复后
  自动接回；窗口内租约若过期，恢复后按正常的过期重领流程处理。
- **模拟器 manual 模式的 finish** 仅用于测试控制，真实仪器对接时替换为
  仪器侧的校准完成事件/回调即可，队列与 worker 协议不变。
- 全部入口支持 `python -I`（隔离模式）运行，脚本目录在入口处显式加入
  `sys.path`，不依赖当前工作目录。
