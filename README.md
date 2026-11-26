# 站内文档搜索 · 影子对照网关

换版前的值班核对工具：同一个搜索词同时打给**旧版**和**新版**搜索服务。
浏览器提交后**立刻拿到旧版响应**，新版请求在后台以「影子」方式发出，结果只用于逐条比对。

```
浏览器 ──► gateway (FastAPI, :8000)
              ├─► legacy-search    :8000  旧版排序，即时应答
              └─► candidate-search :8000  新版排序，可调延迟，影子调用
```

## 启动

```bash
docker compose up --build
```

打开 <http://localhost:8000/>。三个服务：

| 服务 | 宿主端口 | 说明 |
| --- | --- | --- |
| `gateway` | 8000 | 对照网关 + 网页 |
| `legacy-search` | 8101 | 旧版排序算法 |
| `candidate-search` | 8102 | 新版排序算法（compose 中基准延迟 600ms） |

新版延迟可以在网关上随时调整（0–60000ms），对**之后发起**的影子请求生效；
compose 里的 `SEARCH_DELAY_MS` 只是新版服务的基准延迟，网关的调节值会叠加在它之上。

## 使用流程

1. 页面打开时已自动开启第 1 轮；点「开启一轮对照」可随时换成新一轮（旧轮自动封存）。
2. 输入搜索词提交 —— 页面立即显示旧版返回的文档编号顺序，新版在后台比对。
3. 每条请求的状态：**进行中 / 一致 / 不一致 / 失败 / 跳过 / 未完成**。
   前 10 个文档编号按排名逐位并排展示，不一致的行标红。
4. **点开任意一条记录**可展开「新版处理轨迹」：标明新版当前阶段
   （排队中 → 模拟延迟中 → 检索中 → 已完成/失败），并用分段条和毫秒数列出
   **排队、模拟延迟、检索本身**各自的耗时与总耗时；新版还在处理时面板会自动刷新。
5. 每条记录头部都有**原请求编号**（形如 `r1-ab12cd34-q1`，点击可复制）。
   对照因等待新版超时被记为**失败**后，失败状态不会改变；值班员仍可在
   「按原请求编号查询新版轨迹」卡片（或展开该记录）里查看新版后续进度和最终耗时。
6. **未发起影子请求**（在途上限跳过 / 旧版失败）与**影子已发起但新版查不到轨迹**
   （轨迹被最近 100 条结束记录淘汰或新版重启）是两种不同的提示，不会混淆。
7. 「封存本轮并另开一轮」把当前轮结果冻结，并立即开启新一轮。
   封存时仍在途的影子请求记为**未完成**，之后到达的响应会被丢弃，不会改动已封存结果。
8. 当本轮**至少 1 条请求且全部一致**时，顶部提示「可以切换」。

同一个搜索词并发提交时，网关为每次提交生成全局唯一的原请求编号，并把它作为
`request_id`（同时放在 `X-Request-ID` 头）传给新版；新版按该编号保存轨迹，
因此每条轨迹只归属于自己的请求，不会串号。

## 新版轨迹保留策略

- 所有**仍在处理**的轨迹始终保留、随时可查，不受数量上限影响。
- 轨迹结束后进入最多 **100 条**的最近结束历史（MRU）；超出后最早结束的轨迹被淘汰，
  再用原编号查询会得到「新版查不到轨迹」。可用 `TRAJECTORY_RETENTION` 调整上限。
- compose 中新版 `SEARCH_MAX_CONCURRENCY=2`：网关最多 4 个在途影子，超出新版
  处理槽位的请求会真实排队，因此「排队」段可能出现可观察的毫秒耗时；
  不设置或设为 `0` 时不限制并发。

## 规则实现

- **在途上限 4**：所有轮次合计最多 4 个在途影子请求（`MAX_INFLIGHT_SHADOWS`）。
  已达上限时新提交照常拿到旧版响应，但影子请求被跳过，记为**跳过**并计入本轮。
  封存轮次的在途请求仍占用名额，直到它们真正结束（结束后才释放）。
- **迟到响应**：结果写回前检查轮次是否已封存；封存后一律丢弃，只释放名额。
  已经落为失败（例如等待新版超时）的状态同样不会被后续结果覆盖（失败状态照旧）。
- **切换判定**：只看本轮的请求记录；`null`/空轮次永远不可切换。
- **请求与阈值**：比对固定取前 `COMPARISON_LIMIT`（默认 10）条；超过长度的列表也会逐位标出差异。

## 接口

### 网关 :8000

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 网页 |
| GET | `/api/state` | 当前轮 + 全部轮次摘要 + 在途数 |
| GET | `/api/rounds` | 轮次摘要列表（新→旧） |
| GET | `/api/rounds/{id}` | 单轮完整明细 |
| GET | `/api/requests` | 全部原请求编号索引（新→旧） |
| GET | `/api/requests/{request_id}` | 单条请求 + 新版实时轨迹信封 |
| GET | `/api/requests/{request_id}/trajectory` | 按原请求编号查新版轨迹（同信封） |
| GET | `/api/trajectories/{request_id}` | 同上（轨迹资源风格别名，另有 `/api/trajectory/`、`/api/traces/`、`/api/shadow/` 别名） |
| POST | `/api/rounds` | 封存当前轮（如有）并开启新一轮 |
| POST | `/api/rounds/{id}/seal` | 封存指定轮次；若为当前轮则同时开新轮（`?open_new=false` 可关闭） |
| POST | `/api/shadow-delay` | `{"delay_ms": 0..60000}` |
| POST | `/api/search` | `{"query": "...", "round_id": "可选", "request_id": "可选"}`，立即返回旧版结果 |
| GET | `/api/health` | 网关与两版搜索服务的连通性 |

轨迹信封的关键判别字段：

- `shadow_launched: false` + `reason: "not_launched"`：**未发起影子请求**。
- `shadow_launched: true` + `found: false` + `reason: "trajectory_not_found"`：
  **已发起，但新版查不到轨迹**（已淘汰 / 重启）。
- `found: true`：顶层即带新版轨迹的 `stage`、`timings`、`segments` 等字段，
  完整轨迹另嵌在 `trajectory`；`comparison_status` 是不会被查询改变的对照状态。
- 网关不认识且新版也没有的编号返回 `404`（`code: "request_not_found"`）。

### 新版搜索服务 :8102（容器内 :8000）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/search?q=...&request_id=...&delay_ms=...` | 搜索；响应体与 `X-Request-ID` 头回带编号，结束时附 `trajectory`/`timings` |
| GET | `/trajectories/{request_id}` | 单条实时轨迹（另有 `/trajectory/`、`/traces/`、`/requests/{id}/trajectory` 等别名） |
| GET | `/trajectories` | `active` / `finished` 轨迹与保留上限统计；也支持 `?request_id=` 查单条 |

轨迹耗时字段同时给出多组别名，核心为
`timings.queue_ms`（排队）、`timings.delay_ms` / `simulated_delay_ms`（模拟延迟）、
`timings.search_ms`（检索本身）、`timings.total_ms`（端到端总耗时）；
`segments`（等同 `stages`/`steps`）逐段给出 `status`（`pending/active/done`）与 `elapsed_ms`。

`POST /api/search` 响应示例：

```json
{
  "round_id": "r1-79f905a9",
  "seq": 1,
  "legacy": { "doc_ids": ["DOC-002", "DOC-001"], "results": [], "error": null },
  "shadow": { "status": "pending", "launched": true }
}
```

向已封存轮次提交返回 `409`。

## 本地开发 / 测试

```bash
pip install -r gateway/requirements.txt fastapi 'uvicorn[standard]' httpx pytest
pytest tests -q
```

不依赖 Docker 直接跑（三个终端）：

```bash
cd services/search_service && SEARCH_RANK_VARIANT=legacy    uvicorn app.main:app --port 8101
cd services/search_service && SEARCH_RANK_VARIANT=candidate SEARCH_DELAY_MS=600 uvicorn app.main:app --port 8102
cd gateway && LEGACY_SEARCH_URL=http://127.0.0.1:8101 CANDIDATE_SEARCH_URL=http://127.0.0.1:8102 uvicorn app.main:app --port 8000
```

## 说明

- 状态保存在网关进程内存里，重启即清空；`uvicorn` 必须以单 worker 运行（Dockerfile 已固定）。
- 两版搜索服务共用 `services/search_service/app/data/documents.json`，
  排序算法由 `SEARCH_RANK_VARIANT` 区分，所以同一批词会稳定地出现一致 / 不一致两类结果。
