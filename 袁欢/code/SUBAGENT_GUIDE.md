# SUBAGENT_GUIDE — 在 Harness 中派发子代理（第 12 周作业实现）

## 1. 作业目标

在本项目的 Harness 中实现「派发子代理（subagent）」：主图里的检索节点作为父代理，把研究任务拆成子任务，交给隔离的子代理执行；子代理只把摘要和结构化证据交回父代理，不把自己的完整上下文塞进主状态。

实现后仍保持原来的六个节点、8 步/6 步退回公式和离线 7 个示例的结果不变，只是两个检索节点内部从「直接调工具」升级成了「派发子代理」。

## 2. 实现位置

| 文件 | 作用 |
|---|---|
| [`multi_agent/subagent.py`](multi_agent/subagent.py) | 子代理任务、运行器、并发派发、预算/深度/权限/超时、结构化结果 |
| [`multi_agent/nodes.py`](multi_agent/nodes.py) | `make_retriever_rag` / `make_retriever_kg` 两个父代理：拆任务、派发、合并结果 |
| [`multi_agent/state.py`](multi_agent/state.py) | 新增 `subagents: Annotated[list[dict], operator.add]`，两路并发结果拼接 |
| [`multi_agent/graph.py`](multi_agent/graph.py) | 检索节点改用 `make_retriever_rag(offline)` / `make_retriever_kg(offline)` |
| [`multi_agent/run_team.py`](multi_agent/run_team.py) | 初始状态加 `subagents: []`；CLI 逐条打印子代理摘要 |
| [`multi_agent/page/index.html`](multi_agent/page/index.html) | 右侧共享状态账本增加「子代理」一栏 |

## 3. 派发链路

```text
main graph（六节点不变）
  │
  ├─ retriever_rag（父代理）
  │    ├─ 把 plan 里每个子问题拆成 rag-1/rag-2/rag-3 三个任务
  │    ├─ dispatch_subagents(tasks, offline=...)
  │    │    └─ ThreadPoolExecutor（最多 4 个并发）
  │    │         ├─ 子代理 rag-1：只拿任务 brief + search_report 权限
  │    │         ├─ 子代理 rag-2：...
  │    │         └─ 子代理 rag-3：...
  │    └─ 只合并 evidence（去重、截到 MAX_EVIDENCE=12），并记录 subagents 审计
  │
  └─ retriever_kg（父代理）
       ├─ 拆成 kg-1 一个图谱任务
       ├─ dispatch_subagents
       │    └─ 子代理 kg-1：只拿任务 brief + query_graph 权限
       └─ 只合并 evidence（去重、截断），并记录 subagents 审计
```

两个父节点仍然并行（LangGraph 的静态边），`analyst` 仍等两路都完成才跑。

## 4. 子代理的关键设计（对应本周 PPT 的六个问题）

| PPT 关注点 | 本项目做法 | 代码位置 |
|---|---|---|
| 初始上下文 | 子代理只拿 `goal / companies / years / allowed_tools` 任务 brief，不读父代理的 `log / draft / review / 完整 state` | `run_subagent` 开头构造私有变量 |
| 生命周期 | 同步派发：父节点调用 `dispatch_subagents`，等所有子代理返回后才写回状态；没有后台任务 | `dispatch_subagents` |
| 预算与深度 | `MAX_DEPTH=1`（子代理不能再派子代理）、`MAX_SUBAGENTS=8`、`MAX_CONCURRENCY=4`、`MAX_STEPS=6`、每个子代理 20s 等待上限 | `subagent.py` 顶部常量 |
| 工具与权限 | `allowed_tools` 白名单；年报子代理只能用 `search_report`，图谱子代理只能用 `query_graph`；`dispatch_subagents` 不在子代理工具表里 | `_TOOLS`、`call_tool` |
| 产出 | 统一结构化结果：`status / summary / evidence / numbers / missing / steps / step_count / elapsed_ms / model_calls`；父节点只合并 `evidence`，`summary` 作为子代理结论保留在审计记录里，`steps` 仅审计 | `_result` |
| 隔离与传输 | 同进程，各自独立私有状态；子代理不直接改 `TeamState`；父节点在派发结束后统一合并 `evidence` 与 `subagents` | `make_retriever_rag` / `make_retriever_kg` |

补充说明：

- **离线模式**：子代理只调用确定性工具，`model_calls=0`，结果可复现。
- **真模型模式**：默认也只走确定性摘要，`model_calls=0`，因此原有模型调用次数和实验基线不变。把 `subagent.py` 里的 `USE_MODEL_SUMMARY` 改成 `True` 后，每个有证据的子代理会再调用一次模型，把证据压成 1—2 句结论（`model_calls=1`）；模型失败则回退确定性摘要，不阻断父图。
- **结果返回**：子代理的 `evidence` 会进入主 `evidence`（供 analyst/writer/reviewer 使用），但子代理的 `steps`、内部临时变量不会进入主 `context`；`subagents` 列表只用于页面/日志审计。
- **超时**：`dispatch_subagents` 用 `future.result(timeout=...)` 等待；超时会记一条 `status="timeout"` 的结果。Python 线程不能强杀，所以这是「等待上限」，不是硬杀进程。

## 5. 运行方式

在 `code/` 目录下：

```powershell
# 跑主图：CLI 会在检索节点下面打印每个子代理的摘要
python multi_agent/run_team.py

# 单独演示派发器（不依赖 LangGraph 编译）
python -m multi_agent.subagent

# 看完整 JSON：final.subagents 和 updates[*].delta.subagents 都在
python multi_agent/run_team.py --json > run.json

# 网页：右侧共享状态账本会多出「子代理」一栏
python serve.py --port 8010
```

离线默认题预期（子代理数量为新增信息，原有计数不变）：

```text
第 2/3 步  [retriever_kg] / [retriever_rag]（先后可能互换）
    年报检索：派发 3 个子代理，拿到 5 条片段（只留结论与出处）
    -> 子代理 rag-1 [report] ok：找到 2 条年报证据（... ms，2 步，模型调用 0）
    -> 子代理 rag-2 [report] ok：...
    -> 子代理 rag-3 [report] ok：...
    图谱检索：派发 1 个子代理，拿到 9 条关系边
    -> 子代理 kg-1 [graph] ok：找到 9 条图谱关系边（... ms，1 步，模型调用 0）
```

默认题的离线基线保持不变：8 步、退回 1 次、证据 20 条（年报 5、图谱 9、取数 6）、6 个数字、5 个派生值。

## 6. 离线 7 个示例的子代理数量

| 示例 | 子代理数 | 组成 |
|---|---:|---|
| 营收与研发占比 | 4 | 3 个年报 + 1 个图谱 |
| 跨年研发投入 | 4 | 3 个年报 + 1 个图谱 |
| 单家资产与每股收益 | 3 | 2 个年报 + 1 个图谱 |
| 研发资本化 | 3 | 2 个年报 + 1 个图谱 |
| 应拒答：2025 年 | 2 | 1 个年报 + 1 个图谱 |
| 应拒答：预测明年 | 3 | 2 个年报 + 1 个图谱 |
| 应拒答：市盈率 | 1 | 0 个年报 + 1 个图谱 |

## 7. 如何验证

### 7.1 单独跑子代理

```powershell
python -m multi_agent.subagent
```

预期：派发 2 个子代理，均 `ok`；年报子代理返回 2 条证据、图谱子代理返回 2 条关系边。

### 7.2 验证限制

```python
from multi_agent.subagent import dispatch_subagents

# 深度超限：depth=2 > MAX_DEPTH=1
r = dispatch_subagents([{
    "id": "d", "kind": "report", "goal": "营业收入",
    "companies": ["太极股份"], "years": ["2024"],
    "depth": 2, "allowed_tools": ["search_report"],
}], offline=True)["data"][0]
assert r["status"] == "refused" and r["error_type"] == "max_depth"

# 工具越权：report 子代理只允许 search_report，却给了 query_graph
r = dispatch_subagents([{
    "id": "p", "kind": "report", "goal": "营业收入",
    "companies": ["太极股份"], "years": ["2024"],
    "depth": 1, "allowed_tools": ["query_graph"],
}], offline=True)["data"][0]
assert r["status"] == "error" and r["error_type"] == "permission_denied"
```

### 7.3 回归

离线跑 7 个示例，原有计数应与 [`ARCHITECTURE.md`](ARCHITECTURE.md) 的基线一致；新增的子代理数量见上表。

本次用 Python 3.12 + `langgraph` 跑完整离线图的结果：默认题 8 步、退回 1 次、证据 20 条（年报 5、图谱 9、取数 6）、6 个数字、5 个派生值、4 个子代理（均 `ok`，`model_calls=0`），`review.passed=True`；`serve.py` 的 `/api/team/run` 返回 `final.subagents` 4 条，`/team/` 页面 200 且账本含「子代理」栏。两路检索的先后顺序可能是 `retriever_rag` 先、也可能是 `retriever_kg` 先，不影响计数。

## 8. 已知边界与可扩展方向

- 子代理与父代理在同一进程、同一份语料上跑；没有独立工作树、没有独立进程。这是课堂演示的简化，便于讲清「上下文隔离 + 权限白名单 + 结构化返回」。
- 子代理类型目前只有 `report` 和 `graph`；要再加 `lookup`/`calculate`，把工具加进 `_TOOLS` 和任务的 `allowed_tools` 即可，但要注意预算与结果合并。
- 父节点只合并子代理的 `evidence`；`summary` 目前用于审计和页面展示。如果想让子代理的结论参与最终撰稿，可以把摘要作为一条证据或加一个 `subagent_briefs` 字段，但要重新设计审查规则。
- 超时是等待上限，不是强杀；子代理模型调用失败会回退确定性摘要。
- 真模型模式默认不额外调用模型；若把 `USE_MODEL_SUMMARY` 设为 `True`，每个有证据的子代理会多一次总结调用，对成本敏感时保持默认即可。
- 子代理不能再派子代理（`MAX_DEPTH=1`）；要支持递归派发，需要放开深度、把派发工具加进白名单，并补上并发/费用上限。

## 9. 简历/汇报可用的一句话

> 在 LangGraph 投研小组的检索节点上实现子代理派发：按子问题拆任务，线程池并发（上限 4），子代理只拿任务 brief 与受限工具白名单（年报/图谱二选一），受深度 1、单代理 6 步、20s 等待上限约束；返回统一结构化摘要与证据，由父节点合并进共享状态并在页面审计；离线 7 个示例的原有计数与退回轨迹保持不变。
