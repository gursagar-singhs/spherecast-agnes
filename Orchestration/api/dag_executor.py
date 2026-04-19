"""
DAG executor for Agnes pipelines.

Execution model:
  1. Build dependency graph from pipeline nodes.
  2. Topological sort → layers of nodes that can run in parallel.
  3. For each layer: asyncio.gather() all nodes with per-node timeouts,
     write events, collect outputs.
  4. Terminal node outputs are merged into AgnesContext.node_outputs.

Per-node timeouts protect against hanging LLM calls (Claude/Gemini) that
previously left runs stuck in status=running indefinitely.
"""
import asyncio
import time
import traceback
from pathlib import Path
from typing import Optional

from orchestration.api import db as _db
from orchestration.api.agnes_context import AgnesContext
from orchestration.api.agent_registry import get_agent, get_tool
from orchestration.api.conditions import evaluate
from orchestration.api.pipeline_def import Pipeline, PipelineNode
from orchestration.api.pipeline_loader import load as load_pipeline


_DB_PATH = Path(__file__).parent.parent.parent / "orchestration.db"

# Per-node timeout in seconds. Agents make LLM calls so they need more room;
# deterministic tools should never legitimately exceed 60s.
AGENT_TIMEOUT_S = 180
TOOL_TIMEOUT_S = 60


def _topological_layers(nodes: list[PipelineNode]) -> list[list[PipelineNode]]:
    """Kahn's algorithm — returns node layers (each layer runs in parallel)."""
    in_degree = {n.id: len(n.depends_on) for n in nodes}
    dependents: dict[str, list[str]] = {n.id: [] for n in nodes}
    by_id = {n.id: n for n in nodes}

    for n in nodes:
        for dep in n.depends_on:
            dependents[dep].append(n.id)

    ready = [n for n in nodes if in_degree[n.id] == 0]
    layers: list[list[PipelineNode]] = []

    while ready:
        layers.append(ready)
        next_ready = []
        for node in ready:
            for child_id in dependents[node.id]:
                in_degree[child_id] -= 1
                if in_degree[child_id] == 0:
                    next_ready.append(by_id[child_id])
        ready = next_ready

    if sum(len(l) for l in layers) != len(nodes):
        raise ValueError("Cycle detected in pipeline DAG")
    return layers


def _node_timeout(node: PipelineNode) -> float:
    """Default timeout for a node. Agents get the LLM-sized budget."""
    if node.agent_class:
        return AGENT_TIMEOUT_S
    return TOOL_TIMEOUT_S


async def _invoke_node(node: PipelineNode, ctx: AgnesContext) -> Optional[dict]:
    """Run a single node's tool or agent function. Runs tools in an executor
    so blocking SQLite / network code doesn't starve the event loop."""
    if node.tool_class:
        fn = get_tool(node.tool_class)
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, fn, ctx)
    if node.agent_class:
        fn = get_agent(node.agent_class)
        return await fn(ctx)
    raise ValueError(f"Node {node.id!r} has neither agent_class nor tool_class")


async def _run_node(node: PipelineNode, ctx: AgnesContext) -> tuple[str, Optional[dict], Optional[str]]:
    """Returns (node_id, output_dict | None, error | None).

    - (id, None, None) means the node was skipped by its `when:` guard.
    - (id, {...}, None) means the node produced output.
    - (id, None, "TypeError: ...") means the node failed or timed out.
    """
    start = time.monotonic()
    await _db.write_event(ctx.run_id, "node_started", node.id, {}, ctx.orchestration_db_path)

    # when: guard — evaluated before any work so skipped nodes contribute
    # nothing to context or timing.
    try:
        if node.when and not evaluate(node.when, ctx):
            return node.id, None, None  # skipped
    except Exception as exc:
        return node.id, None, f"ConditionError: {type(exc).__name__}: {exc}\n{traceback.format_exc()}"

    timeout = _node_timeout(node)
    try:
        output = await asyncio.wait_for(_invoke_node(node, ctx), timeout=timeout)
    except asyncio.TimeoutError:
        elapsed = int((time.monotonic() - start) * 1000)
        return node.id, None, (
            f"TimeoutError: node {node.id!r} exceeded {timeout}s "
            f"(elapsed {elapsed}ms before cancellation)"
        )
    except Exception as exc:
        return node.id, None, f"{type(exc).__name__}: {exc}\n{traceback.format_exc()}"

    elapsed = int((time.monotonic() - start) * 1000)
    return node.id, {**(output or {}), "_elapsed_ms": elapsed}, None


async def execute_pipeline(
    pipeline_name: str,
    trigger_source: str,
    trigger_payload: dict,
    db_path: Path = _DB_PATH,
) -> str:
    """Start a pipeline run. Returns run_id immediately; execution is background."""
    run_id = _db.create_run(pipeline_name, trigger_source, trigger_payload, db_path)
    asyncio.create_task(_execute(pipeline_name, run_id, trigger_source, trigger_payload, db_path))
    return run_id


async def _execute(
    pipeline_name: str,
    run_id: str,
    trigger_source: str,
    trigger_payload: dict,
    db_path: Path,
) -> None:
    ctx = AgnesContext(
        run_id=run_id,
        pipeline_name=pipeline_name,
        trigger_source=trigger_source,
        trigger_payload=trigger_payload,
        orchestration_db_path=db_path,
    )
    try:
        pipeline: Pipeline = load_pipeline(pipeline_name)
        await _db.write_event(run_id, "pipeline_started", data={"pipeline": pipeline_name}, db_path=db_path)

        layers = _topological_layers(pipeline.nodes)

        for layer in layers:
            # return_exceptions=True so one failing sibling doesn't hide the
            # status of the others; we emit a node_failed event per sibling
            # and only then decide whether to abort.
            results = await asyncio.gather(
                *[_run_node(n, ctx) for n in layer],
                return_exceptions=True,
            )

            first_error: str | None = None
            first_error_node: str | None = None

            for raw in results:
                if isinstance(raw, BaseException):
                    # _run_node should never leak exceptions, but belt-and-braces.
                    err_str = f"{type(raw).__name__}: {raw}"
                    await _db.write_event(
                        run_id, "node_failed", None, {"error": err_str}, db_path
                    )
                    if first_error is None:
                        first_error = err_str
                        first_error_node = "<unknown>"
                    continue

                node_id, output, error = raw
                if error:
                    await _db.write_event(run_id, "node_failed", node_id, {"error": error}, db_path)
                    if first_error is None:
                        first_error = error
                        first_error_node = node_id
                elif output is None:
                    await _db.write_event(run_id, "node_skipped", node_id, {}, db_path)
                else:
                    ctx.node_outputs[node_id] = output
                    await _db.write_event(run_id, "node_completed", node_id, {"node_output": output}, db_path)

            if first_error is not None:
                _db.update_run_status(
                    run_id,
                    "failed",
                    error=f"Node {first_error_node} failed: {first_error[:400]}",
                    db_path=db_path,
                )
                return

        await _db.write_event(run_id, "pipeline_completed", data={"pipeline": pipeline_name}, db_path=db_path)
        _db.update_run_status(run_id, "completed", db_path=db_path)

    except Exception as exc:
        err = f"{type(exc).__name__}: {exc}\n{traceback.format_exc()}"
        await _db.write_event(run_id, "pipeline_failed", data={"error": err}, db_path=db_path)
        _db.update_run_status(run_id, "failed", error=err[:800], db_path=db_path)
