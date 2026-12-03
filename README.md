# clawhunt-2108-gateway-sse

会员空间平台 · 模型网关流式响应（S5-GW-006）。本仓库实现 OpenAI 兼容的
`stream=true` 流式转发：上游 SSE 逐块透传、首字超时（TTFT）、总时长上限、
客户端断开传播取消、已出首块后不切备用厂商，以及每次流式调用的调用日志。

## 1. 交付内容

| 路径 | 内容 |
| --- | --- |
| `app/gateway/sse.py` | `SSEGateway.relay()` 流式转发核心：帧透传、`data: [DONE]`、`event: error`、TTFT 与总时长两个独立时钟、断开取消、备用策略 |
| `app/gateway/disconnect.py` | `DisconnectWatcher`：把 ASGI `http.disconnect` 变成一个可与上游读取同时等待的事件，断开一发生就取消上游 |
| `app/gateway/upstream.py` | `UpstreamClient` 协议、`SlowUpstreamMock`（可注入首字延迟/块间隔/中途报错）、`RecordingUpstream`（记录调用次数与取消） |
| `app/gateway/errors.py` | 错误体系与机器码（`TTFT_TIMEOUT` / `UPSTREAM_ERROR` 等） |
| `app/config.py` | 配置装载：`DATABASE_URL` 必填、无默认；两个超时环境变量优先、缺省取需求文档值 15000 / 120000，并记录来源（`env` / `default`）供 `/healthz` 回显 |
| `app/models.py` + `alembic/versions/0001_call_log.py` | `gw_call_log` 调用日志表（含 `first_token_ms`、即工单口径的 `ttft_ms`） |
| `app/usage.py` | `InMemorySink`（测试）与 `DatabaseSink`（生产落库） |
| `app/api.py` / `app/main.py` | FastAPI 路由与演示应用 |
| `docs/on_chunk.md` | `on_chunk` 钩子接口说明（脱敏还原工单的接入点） |
| `scripts/ac_states.py` | 四条 AC 的机器可读证据日志（`docs/checks/ac-states.log`） |
| `scripts/ac_real_timing.py` | 可导入的计时模块（`classify_ttft()` / `run_ttft_case()` / `run_disconnect_case()`）：命令行下用**默认 15 秒**超时与 20 秒首字延迟、1 秒断开实测真实时长；同一批函数被标准套件以缩放时钟复用 |
| `scripts/collect_evidence.py` | 一次跑完迁移 + 全量用例 + 两个证据脚本，写 `docs/checks/` |

## 2. 环境变量（只从环境变量读）

| 变量 | 必填 | 缺省值 | 说明 |
| --- | --- | --- | --- |
| `DATABASE_URL` | 是 | 无 | PostgreSQL 16 连接串（SQLAlchemy + psycopg 3 格式）。**没有默认值**，缺失时 `load_database_url()` 抛 `ConfigError`，进程启动失败 |
| `GW_TTFT_TIMEOUT_MS` | 否 | 15000 | 首字超时毫秒数，允许区间 1–120000；设为空串等同未设置 |
| `GW_STREAM_MAX_MS` | 否 | 120000 | 整条流总时长上限毫秒数，允许区间 (0, 3600000]，且不得小于首字超时 |

两类值的行为不同，是刻意区分的：连接串属于机密，**没有**默认值，缺失即失败；两个超时的默认值来自需求原文（15000 / 120000），所以环境变量优先、缺省回落到文档值，并通过 `GatewaySettings.ttft_source` / `stream_max_source`（`env` 或 `default`）在 `GET /healthz` 与调用日志里回显。
有默认值不等于跳过校验：越界、非整数、空串以外的畸形值一律 `ConfigError`，首字超时大于总时长也拒绝。仓库里没有连接串、密钥或口令。

## 3. 安装与运行

```
python -m pip install -r requirements.txt
$env:DATABASE_URL = "postgresql+psycopg://<user>:<password>@<host>:<port>/<database>"
$env:GW_TTFT_TIMEOUT_MS = "15000"
$env:GW_STREAM_MAX_MS = "120000"
python -m alembic upgrade head
python -m uvicorn app.main:app --host <bind-address> --port 8000
```

接口：

- `GET /healthz`
- `POST /v1/chat/completions`，请求头必须带 `X-Org-Id` 与 `X-Site-Id`（UUID，缺失或
  非法返回 422），请求体 `{"model": "...", "stream": true, "messages": [...]}`，
  响应 `Content-Type: text/event-stream`。

## 4. 测试

```
python -m pytest -q                  # 全量 52 条（db 组需要 DATABASE_URL 与已迁移的库）
python -m pytest -q -m "not db"      # 51 条，不连数据库
python scripts/ac_states.py          # 四条 AC 证据日志，末行 RESULT: PASS
python scripts/ac_real_timing.py     # 真实 15s 超时 / 1s 断开计时，末行 RESULT: PASS
python scripts/collect_evidence.py   # 一次生成 docs/checks/ 下全部日志
```

AC2 与 AC3 在标准套件里可离线复现：`tests/test_real_timing_offline.py` 调用
`scripts/ac_real_timing.py` 暴露的同一批运行函数，把首字预算缩到 200 ms、断开时点缩到
100 ms，走的是与生产完全相同的 `relay()` 分支；墙钟 15 s / 1 s 的版本另由脚本产证。

用例分布：

| 文件 | 用例数 |
| --- | --- |
| `tests/test_normal_stream.py` | 5 |
| `tests/test_ttft_timeout.py` | 6 |
| `tests/test_client_disconnect.py` | 5 |
| `tests/test_fallback_policy.py` | 4 |
| `tests/test_logging_and_status.py` | 6（含 1 条真实库用例） |
| `tests/test_config.py` | 11 |
| `tests/test_disconnect_signal.py` | 3 |
| `tests/test_on_chunk_hook.py` | 3 |
| `tests/test_api_contract.py` | 5 |
| `tests/test_stream_max.py` | 2 |
| `tests/test_real_timing_offline.py` | 2 |
| **合计** | **52** |

## 5. 对接点（mock 与他单）

- 上游厂商：本单不接真实模型，用 `SlowUpstreamMock` 桩替代。接真实厂商只需实现
  `UpstreamClient`（`stream(prompt)` 异步迭代 + `aclose()`），再传给
  `build_app(primary=...)`。
- 脱敏还原：`on_chunk` 钩子，默认原样返回；接入方式见 `docs/on_chunk.md`。
- 备用厂商：`build_app(fallbacks=[...])`。首字之前失败允许切一次备用；**首字已输出
  后一律不切**，只发 `event: error` 结束。
- 调用日志：`DatabaseSink(factory, org_id=..., site_id=...)` 落 `gw_call_log`；
  `build_app(sink_factory=...)` 可按租户头逐请求派生 sink。

## 6. 取证日志

`docs/checks/` 下由 `scripts/collect_evidence.py` 生成，字段固定为
`命令 | 退出码 | 摘要`；`ac-states.log` 字段为 `AC | 检查项 | 期望 | 实测 | 证据 | 判定`。
所有日志只用虚构数据。
