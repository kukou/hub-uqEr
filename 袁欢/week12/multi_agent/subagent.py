"""
子代理（subagent）派发 —— 第 12 周「开源 Harness 对比」作业实现。

主图里的两个检索节点是「父代理」：它们把任务拆成若干个子任务，交给
`dispatch_subagents`。每个子代理：

  1. 初始上下文：只拿到任务说明（goal / 公司 / 年份 / 允许的工具），
     不读父代理的 log、draft、review，也不继承父代理的完整状态；
  2. 生命周期：父节点同步派发，等子代理返回结构化结果；
  3. 预算与深度：MAX_DEPTH=1、MAX_SUBAGENTS=8、MAX_CONCURRENCY=4、
     MAX_STEPS=6、TIMEOUT_SECONDS=20；
  4. 工具与权限：allowed_tools 白名单；子代理不能调用派发工具，也不能越权；
  5. 产出：只回 summary + evidence + numbers + missing，内部 steps 仅作审计；
  6. 隔离与传输：同进程、各自独立私有状态，不直接改 TeamState；由父节点合并。

离线模式不调用模型；真模型模式下子代理默认也只用确定性摘要，以保持模型调用次数
与既有实验基线一致。把 USE_MODEL_SUMMARY 改成 True，可让每个有证据的子代理额外
交一次模型调用，把证据压成 1—2 句结论。

单独运行演示（在 code/ 根目录）：
    python -m multi_agent.subagent
"""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError

from common import llm_client
from tools import graph_tools, report_tools
from tools.base import err, ok

MAX_DEPTH = 1              # 子代理最多 1 层：子代理不能再派子代理
MAX_SUBAGENTS = 8          # 一次派发最多 8 个子代理
MAX_CONCURRENCY = 4        # 同时最多跑 4 个
MAX_STEPS = 6              # 单个子代理最多 6 次工具调用
TIMEOUT_SECONDS = 20.0     # 单个子代理的等待上限（秒）
USE_MODEL_SUMMARY = False  # 设为 True：真模型模式下每个有证据的子代理多一次总结调用

SUBAGENT_PROMPT = """你是投研小组的子代理。主代理只把任务和工具结果交给你，你只回结论，不要把证据原文整段复述。
只能使用给定证据，不要编造数字；证据不足就说明「证据不足」。
只输出 1—2 句中文结论，不要标题、不要 JSON。"""

# 子代理可以用的工具（按名字白名单放行）。dispatch_subagents 不在表里：
# 子代理即使想「再派一个子代理」也调用不到。
_TOOLS = {
    "search_report": report_tools.search_report,
    "query_graph": graph_tools.query_graph,
}


class _StepBudgetExceeded(RuntimeError):
    """单个子代理用完了自己的步数预算。"""


def _default_allowed(kind: str) -> tuple[str, ...]:
    if kind == "report":
        return ("search_report",)
    if kind == "graph":
        return ("query_graph",)
    return ()


def _as_list(value) -> list:
    if isinstance(value, (list, tuple)):
        return list(value)
    if value in (None, ""):
        return []
    return [value]


def _result(agent_id: str, kind: str, goal: str, *, depth: int, max_depth: int,
            allowed_tools: tuple[str, ...] | list[str], status: str, summary: str,
            max_steps: int = MAX_STEPS, evidence=None, numbers=None, missing=None,
            steps=None, error_type: str | None = None, model_calls: int = 0,
            t0: float | None = None) -> dict:
    """子代理返回给父代理的结构化结果。"""
    steps = list(steps or [])
    return {
        "agent_id": agent_id,
        "kind": kind,
        "goal": goal,
        "status": status,
        "summary": summary,
        "evidence": list(evidence or []),
        "numbers": list(numbers or []),
        "missing": list(missing or []),
        "steps": steps,
        "step_count": len(steps),
        "max_steps": max_steps,
        "depth": depth,
        "max_depth": max_depth,
        "allowed_tools": list(allowed_tools),
        "elapsed_ms": int((time.perf_counter() - t0) * 1000) if t0 is not None else 0,
        "model_calls": model_calls,
        "error_type": error_type,
    }


def run_subagent(task: dict, *, offline: bool = True, max_depth: int = MAX_DEPTH,
                 use_model_summary: bool | None = None) -> dict:
    """
    执行一个子代理任务。

    task 形如：
      {"id": "rag-1", "kind": "report", "goal": "各自的营业收入是多少？",
       "companies": ["太极股份", "海康威视"], "years": ["2024"],
       "depth": 1, "max_steps": 6, "allowed_tools": ["search_report"]}

    kind="report"：查年报，返回 source="rag" 的证据；
    kind="graph" ：查图谱，返回 source="graph" 的证据。
    """
    t0 = time.perf_counter()
    if not isinstance(task, dict):
        return _result("unknown", "unknown", "", depth=1, max_depth=max_depth,
                       allowed_tools=(), status="error", summary="任务格式不对：应为 dict",
                       error_type="bad_args", t0=t0)

    kind = str(task.get("kind") or "report")
    agent_id = str(task.get("id") or f"{kind}-{int(time.time() * 1000)}")
    depth = int(task.get("depth") or 1)
    max_steps = int(task.get("max_steps") or MAX_STEPS)
    raw_allowed = task.get("allowed_tools")
    allowed = (_default_allowed(kind) if raw_allowed is None
               else tuple(str(x) for x in _as_list(raw_allowed)))
    goal = str(task.get("goal") or task.get("question") or "").strip()
    companies = [str(c) for c in _as_list(task.get("companies"))]
    if not companies and task.get("company"):
        companies = [str(task["company"])]
    years = [str(y) for y in _as_list(task.get("years"))]
    if not years and task.get("year"):
        years = [str(task["year"])]

    if depth > max_depth:
        return _result(agent_id, kind, goal, depth=depth, max_depth=max_depth,
                       allowed_tools=allowed, max_steps=max_steps, status="refused",
                       summary=f"子代理深度 {depth} 超过上限 {max_depth}",
                       error_type="max_depth", t0=t0)

    steps: list[str] = []
    evidence: list[dict] = []
    numbers: list[dict] = []
    missing: list[str] = []
    error_type: str | None = None
    status = "ok"
    model_calls = 0

    def call_tool(name: str, **kwargs) -> dict:
        if name not in allowed:
            raise PermissionError(f"子代理无权使用工具：{name}")
        fn = _TOOLS.get(name)
        if fn is None:
            raise ValueError(f"未知工具：{name}")
        if len(steps) >= max_steps:
            raise _StepBudgetExceeded(f"超过步数上限 {max_steps}")
        res = fn(**kwargs)
        return res

    def handle_failure(name: str, res: dict) -> None:
        nonlocal status, error_type
        status = "partial"
        error_type = res.get("error_type") or "tool_error"
        detail = str(res.get("content") or "")[:80]
        steps.append(f"{name} 失败：{detail}")

    if kind == "report":
        if not goal or not companies or not years:
            return _result(agent_id, kind, goal, depth=depth, max_depth=max_depth,
                           allowed_tools=allowed, max_steps=max_steps, status="error",
                           summary="任务缺少 goal / companies / years", error_type="bad_args", t0=t0)

        # 延迟导入，避免 subagent 与 nodes 在模块加载时循环依赖。
        from .nodes import _best_line

        stop = False
        for company in companies:
            for year in years:
                try:
                    res = call_tool("search_report", query=goal, company=company,
                                    year=year, top_k=3)
                except _StepBudgetExceeded:
                    status, error_type = "partial", "max_steps"
                    stop = True
                    break
                except PermissionError as e:
                    return _result(agent_id, kind, goal, depth=depth, max_depth=max_depth,
                                   allowed_tools=allowed, max_steps=max_steps, status="error",
                                   summary=str(e), error_type="permission_denied", t0=t0)
                except Exception as e:  # 工具本身抛异常也兜住，不让整个父节点崩
                    status, error_type = "partial", "tool_error"
                    steps.append(f"search_report 异常：{type(e).__name__}: {e}")
                    continue

                if not (isinstance(res, dict) and res.get("ok")):
                    handle_failure("search_report", res if isinstance(res, dict) else {})
                    continue

                hits = res.get("data") or []
                kept = 0
                for hit in hits[:2]:
                    text = _best_line(str(hit.get("text") or ""), goal)
                    if not text:
                        continue
                    evidence.append({
                        "source": "rag",
                        "company": hit.get("company", company),
                        "year": hit.get("year", year),
                        "page": hit.get("page", 0),
                        "section": hit.get("section", ""),
                        "text": text,
                    })
                    kept += 1
                steps.append(f"search_report({company} {year}) → {len(hits)} 个命中，保留 {kept} 行")
            if stop:
                break

        summary = (f"找到 {len(evidence)} 条年报证据" if evidence
                   else "没有找到可用年报证据")

    elif kind == "graph":
        if not goal or not companies:
            return _result(agent_id, kind, goal, depth=depth, max_depth=max_depth,
                           allowed_tools=allowed, max_steps=max_steps, status="error",
                           summary="任务缺少 goal / companies", error_type="bad_args", t0=t0)

        question = goal + " " + " ".join(companies)
        for year in (years or [""]):
            try:
                res = call_tool("query_graph", question=question, year=year)
            except _StepBudgetExceeded:
                status, error_type = "partial", "max_steps"
                break
            except PermissionError as e:
                return _result(agent_id, kind, goal, depth=depth, max_depth=max_depth,
                               allowed_tools=allowed, max_steps=max_steps, status="error",
                               summary=str(e), error_type="permission_denied", t0=t0)
            except Exception as e:
                status, error_type = "partial", "tool_error"
                steps.append(f"query_graph 异常：{type(e).__name__}: {e}")
                continue

            if not (isinstance(res, dict) and res.get("ok")):
                handle_failure("query_graph", res if isinstance(res, dict) else {})
                continue

            edges = res.get("data") or []
            for e in edges:
                ev = str(e.get("evidence") or "")
                evidence.append({
                    "source": "graph",
                    "company": e.get("doc", ""),
                    "year": e.get("year", ""),
                    "page": e.get("page", 0),
                    "section": e.get("rel", ""),
                    "rel": e.get("rel", ""),
                    "src": e.get("src", ""),
                    "dst": e.get("dst", ""),
                    "text": f"{e.get('src', '')} -[{e.get('rel', '')}]-> {e.get('dst', '')}；证据：{ev[:60]}",
                })
            steps.append(f"query_graph({year or '全部年份'}) → {len(edges)} 条边")

        summary = (f"找到 {len(evidence)} 条图谱关系边" if evidence
                   else "没有找到可用图谱关系边")

    else:
        return _result(agent_id, kind, goal, depth=depth, max_depth=max_depth,
                       allowed_tools=allowed, max_steps=max_steps, status="error",
                       summary=f"未知的子代理类型：{kind}", error_type="bad_kind", t0=t0)

    # 真模型模式下，可选地让子代理自己把证据压成 1—2 句结论；失败则回退确定性摘要。
    if use_model_summary is None:
        should_model = (not offline) and USE_MODEL_SUMMARY
    else:
        should_model = bool(use_model_summary)
    if should_model and evidence:
        refs = "\n".join(
            f"- [{e['source']}] {e.get('company', '')} {e.get('year', '')} "
            f"第{e.get('page', 0)}页：{e.get('text', '')[:160]}"
            for e in evidence[:6]
        )
        model_calls += 1
        try:
            msg, _ = llm_client.chat([
                {"role": "system", "content": SUBAGENT_PROMPT},
                {"role": "user", "content": f"任务：{goal}\n\n证据：\n{refs}"},
            ], timeout=TIMEOUT_SECONDS)
            text = (msg.content or "").strip()
            if text:
                summary = text[:300]
        except Exception as e:  # 模型失败不阻断父图：保留确定性摘要
            steps.append(f"模型总结失败，回退确定性摘要：{type(e).__name__}: {e}")

    if error_type and not evidence:
        status = "error"
    elif error_type and status == "ok":
        status = "partial"

    return _result(agent_id, kind, goal, depth=depth, max_depth=max_depth,
                   allowed_tools=allowed, max_steps=max_steps, status=status,
                   summary=summary, evidence=evidence, numbers=numbers, missing=missing,
                   steps=steps, error_type=error_type, model_calls=model_calls, t0=t0)


def _fallback_result(task, status: str, summary: str, error_type: str, max_depth: int) -> dict:
    task = task if isinstance(task, dict) else {}
    kind = str(task.get("kind") or "unknown")
    goal = str(task.get("goal") or task.get("question") or "")
    raw_allowed = task.get("allowed_tools")
    allowed = (_default_allowed(kind) if raw_allowed is None
               else tuple(str(x) for x in _as_list(raw_allowed)))
    return _result(
        str(task.get("id") or f"{kind}-fallback"), kind, goal,
        depth=int(task.get("depth") or 1), max_depth=max_depth,
        allowed_tools=allowed,
        max_steps=int(task.get("max_steps") or MAX_STEPS),
        status=status, summary=summary, error_type=error_type, t0=None,
    )


def dispatch_subagents(tasks, *, offline: bool = True,
                       max_concurrency: int = MAX_CONCURRENCY,
                       max_depth: int = MAX_DEPTH,
                       timeout: float = TIMEOUT_SECONDS) -> dict:
    """
    派发一批子代理，返回统一的工具结果结构：
      {"ok": True, "content": "...", "error_type": None, "latency_ms": ...,
       "data": [子代理结果, ...], "dispatched": n, "ok_count": n, ...}

    并发上限、子代理总数上限、深度上限都在这里兜底；任务按传入顺序收集结果，
    保证同一批任务的父节点看到的顺序是稳定的。
    """
    t0 = time.perf_counter()
    if not isinstance(tasks, (list, tuple)):
        return err("tasks 必须是列表", "bad_args", t0)
    tasks = list(tasks)
    truncated = max(0, len(tasks) - MAX_SUBAGENTS)
    tasks = tasks[:MAX_SUBAGENTS]
    if not tasks:
        return ok("没有需要派发的子代理", t0, data=[], dispatched=0, ok_count=0,
                  error_count=0, truncated=truncated, max_concurrency=0, max_depth=max_depth)

    workers = max(1, min(int(max_concurrency or 1), len(tasks)))
    results: list[dict] = []
    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="subagent") as pool:
        futures = [pool.submit(run_subagent, task, offline=offline, max_depth=max_depth)
                   for task in tasks]
        for task, future in zip(tasks, futures):
            try:
                results.append(future.result(timeout=timeout))
            except FuturesTimeoutError:
                results.append(_fallback_result(task, "timeout",
                                                f"子代理超过 {timeout:.1f}s 未返回",
                                                "timeout", max_depth))
            except Exception as e:
                results.append(_fallback_result(
                    task, "error", f"子代理执行异常：{type(e).__name__}: {e}",
                    type(e).__name__, max_depth))

    ok_count = sum(1 for r in results if r.get("status") == "ok")
    error_count = len(results) - ok_count
    content = (f"派发 {len(tasks)} 个子代理：成功 {ok_count}，未完全成功 {error_count}"
               f"（并发上限 {workers}，深度上限 {max_depth}）")
    if truncated:
        content += f"；另有 {truncated} 个任务因超过上限 {MAX_SUBAGENTS} 未派发"
    return ok(content, t0, data=results, dispatched=len(tasks), ok_count=ok_count,
              error_count=error_count, truncated=truncated,
              max_concurrency=workers, max_depth=max_depth)


if __name__ == "__main__":
    demo_tasks = [
        {"id": "rag-demo", "kind": "report", "goal": "各自的营业收入是多少？",
         "companies": ["太极股份", "海康威视"], "years": ["2024"],
         "depth": 1, "allowed_tools": ["search_report"]},
        {"id": "kg-demo", "kind": "graph", "goal": "太极股份的控股股东是谁？",
         "companies": ["太极股份"], "years": ["2024"],
         "depth": 1, "allowed_tools": ["query_graph"]},
    ]
    demo = dispatch_subagents(demo_tasks, offline=True)
    print(demo["content"])
    for item in demo["data"]:
        print(f"[{item['agent_id']}] {item['status']} · {item['summary']}"
              f" · {item['elapsed_ms']}ms · 步骤 {item['step_count']}/{item['max_steps']}")
        for ev in item["evidence"][:2]:
            print(f"    {ev['source']}  {ev['company']} {ev['year']} 第{ev['page']}页：{ev['text']}")
