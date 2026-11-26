"""FastAPI shadow-comparison gateway.

Before switching the in-house document search to the new build, an on-call
operator submits the same queries to both versions.  The gateway answers the
browser with the legacy response straight away and mirrors ("shadows") the
query to the candidate build in the background.

* At most ``MAX_INFLIGHT_SHADOWS`` (4) shadow calls may be in flight at once
  across all rounds.  When the cap is reached a submission is recorded as
  *skipped* instead of launching a shadow call.
* A round can be sealed at any time.  Sealing freezes its results and (by
  default) opens a fresh round.  Late shadow responses for a sealed round are
  discarded and can never change the frozen comparison.
* A round is switch-ready only when it holds at least one request and every
  request matched.
"""
from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from pathlib import Path
from typing import List, Optional

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .compare import compare_doc_ids
from .config import Settings
from .search_client import HttpSearchBackend, SearchBackendError, extract_doc_ids
from .state import (
    FAILED,
    MATCHED,
    MISMATCH,
    PENDING,
    SKIPPED,
    GatewayState,
)

logger = logging.getLogger("shadow_gateway")

STATIC_DIR = Path(__file__).parent / "static"


class SearchSubmission(BaseModel):
    query: str = Field(..., min_length=1, max_length=200)
    round_id: Optional[str] = None
    # Optional caller-chosen original request number.  The gateway otherwise
    # mints a globally unique one and returns it as ``request_id``.
    request_id: Optional[str] = Field(default=None, max_length=128)


class DelayUpdate(BaseModel):
    delay_ms: int = Field(..., ge=0, le=60_000)


def create_app(
    settings: Optional[Settings] = None,
    transport: Optional[httpx.AsyncBaseTransport] = None,
) -> FastAPI:
    settings = settings or Settings.from_env()
    state = GatewayState(
        max_inflight=settings.max_inflight,
        default_delay_ms=settings.default_delay_ms,
    )

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI):
        client = httpx.AsyncClient(transport=transport)
        app.state.http_client = client
        app.state.backend = HttpSearchBackend(settings, client)
        try:
            yield
        finally:
            # Cancel shadow calls still in flight so shutdown is clean.
            pending = []
            for round_obj in list(state.rounds.values()):
                pending.extend(round_obj.tasks)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            await client.aclose()

    app = FastAPI(title="Document Search Shadow Gateway", lifespan=lifespan)
    app.state.settings = settings
    app.state.gateway = state
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

    def shadow_timeout_s(delay_ms: int) -> float:
        # The candidate may be deliberately slowed down, so the shadow call gets
        # the configured budget plus the requested delay.
        return (settings.shadow_timeout_ms + delay_ms) / 1000.0

    async def run_shadow(
        backend: HttpSearchBackend,
        round_id: str,
        request_id: str,
        query: str,
        limit: int,
        delay_ms: int,
        legacy_doc_ids: List[str],
    ) -> None:
        current_task = asyncio.current_task()
        status = FAILED
        candidate_doc_ids = None
        candidate_results = None
        detail = None
        error = None
        timed_out = False
        trajectory = None
        state.mark_shadow_started(request_id)
        started_mono = time.perf_counter()

        # Fixed comparison-wait budget.  When it elapses the comparison is
        # recorded as failed-timeout immediately; the underlying HTTP call is
        # NOT cancelled here (its own adaptive budget may be longer when an
        # artificial delay was requested), so the candidate can finish and the
        # operator can still read its final trajectory by request id.  Any
        # later completion is discarded because the record is no longer
        # pending ("failure status stays as it was").
        loop = asyncio.get_running_loop()
        wait_budget_s = settings.shadow_timeout_ms / 1000.0

        def _on_wait_timeout() -> None:
            message = (
                "请求超时：等待新版响应超过 "
                f"{settings.shadow_timeout_ms}ms，对照已记为失败；"
                "新版可能仍在处理，可凭原请求编号查询其后续轨迹与最终耗时"
            )
            if state.mark_shadow_timeout(
                request_id, settings.shadow_timeout_ms, message
            ):
                logger.info("comparison wait timed out for %s", request_id)

        timeout_handle = loop.call_later(wait_budget_s, _on_wait_timeout)
        try:
            payload = await backend.search(
                "candidate",
                query,
                limit,
                delay_ms=delay_ms,
                timeout_s=shadow_timeout_s(delay_ms),
                request_id=request_id,
            )
            timeout_handle.cancel()
            candidate_results = payload["results"]
            candidate_doc_ids = extract_doc_ids(payload)
            trajectory = payload.get("trajectory")
            comparison = compare_doc_ids(legacy_doc_ids, candidate_doc_ids)
            detail = comparison["positions"]
            status = MATCHED if comparison["identical"] else MISMATCH
        except SearchBackendError as exc:
            timeout_handle.cancel()
            status = FAILED
            error = str(exc)
            timed_out = getattr(exc, "code", None) == "timeout"
        except asyncio.CancelledError:
            timeout_handle.cancel()
            # Shutdown: release the slot, leave the record untouched.
            state.release_shadow(request_id)
            state.finish_task(round_id, current_task)
            raise
        except Exception:  # never let a background task die silently
            timeout_handle.cancel()
            status = FAILED
            error = "影子请求出现未预期错误"
            logger.exception("unexpected shadow failure for %s", request_id)
        finally:
            timeout_handle.cancel()
            duration_ms = int(round((time.perf_counter() - started_mono) * 1000))
            applied = state.complete_shadow(
                round_id,
                request_id,
                status,
                candidate_doc_ids=candidate_doc_ids,
                candidate_results=candidate_results,
                detail=detail,
                error=error,
                timed_out=timed_out,
                duration_ms=duration_ms,
                trajectory=trajectory if isinstance(trajectory, dict) else None,
            )
            if not applied:
                logger.info(
                    "discarded late shadow response %s for round %s",
                    request_id,
                    round_id,
                )
            state.finish_task(round_id, current_task)

    # -------------------------------------------------------------- routes
    @app.get("/", response_class=HTMLResponse)
    async def index():
        return HTMLResponse((STATIC_DIR / "index.html").read_text(encoding="utf-8"))

    @app.get("/api/state")
    async def get_state():
        snapshot = state.state()
        snapshot["comparison_limit"] = settings.comparison_limit
        return snapshot

    @app.get("/api/rounds")
    async def get_rounds():
        return state.list_rounds()

    @app.get("/api/rounds/{round_id}")
    async def get_round(round_id: str):
        payload = state.get_round(round_id)
        if payload is None:
            raise HTTPException(status_code=404, detail="轮次不存在")
        return payload

    @app.post("/api/rounds")
    async def open_new_round():
        """Open a new round, sealing the current open one first if necessary."""
        result = state.open_round()
        return {
            "round": result["round"],
            "sealed_round": result["sealed_round"],
            "state": state.state(),
        }

    @app.post("/api/rounds/{round_id}/seal")
    async def seal_round(round_id: str, open_new: bool = True):
        """Seal a round.  If it was the current round, open a new one."""
        result = state.seal_and_maybe_open(round_id, open_new)
        if result is None:
            raise HTTPException(status_code=404, detail="轮次不存在")
        return {
            "round": result["round"],
            "new_round": result["new_round"],
            "state": state.state(),
        }

    @app.post("/api/shadow-delay")
    async def set_shadow_delay(update: DelayUpdate):
        value = state.set_shadow_delay(update.delay_ms)
        return {"shadow_delay_ms": value}

    @app.get("/api/health")
    async def health(request: Request):
        backend: HttpSearchBackend = request.app.state.backend
        return {
            "gateway": {"status": "ok"},
            "backends": await backend.health(),
        }

    def _not_launched_message(record_shadow: dict) -> str:
        reason = record_shadow.get("launch_reason")
        if reason == "inflight_limit" or record_shadow.get("status") == SKIPPED:
            detail = record_shadow.get("error") or (
                f"在途影子请求已达上限，本次跳过"
            )
            return f"未发起影子请求：{detail}"
        if reason == "legacy_error":
            detail = record_shadow.get("error") or "旧版请求失败"
            return f"未发起影子请求：{detail}"
        detail = record_shadow.get("error") or "本次提交未获得影子名额"
        return f"未发起影子请求：{detail}"

    async def _trajectory_envelope(request_id: str, request: Request) -> dict:
        """Shared implementation for every trajectory lookup route."""
        located = state.find_request(request_id)
        backend: HttpSearchBackend = request.app.state.backend

        if located is not None:
            record = located["record"]
            shadow = record.get("shadow") or {}
            launched = bool(shadow.get("launched")) and shadow.get(
                "status"
            ) != SKIPPED
            # Defensive: old/new records both encode skipped as not launched.
            if shadow.get("status") == SKIPPED:
                launched = False

            base_meta = {
                "request_id": request_id,
                "round_id": located["round_id"],
                "round_seq": located["round_seq"],
                "round_state": located["round_state"],
                "comparison_status": record["status"],
                "comparison_status_label": record["status_label"],
                "gateway_status": record["status"],
                "record": record,
                # Final trajectory snapshot captured from the /search response.
                "cached_trajectory": (shadow or {}).get("trajectory"),
                "gateway": {
                    "round_id": located["round_id"],
                    "round_state": located["round_state"],
                    "status": record["status"],
                    "status_label": record["status_label"],
                    "submitted_at": record.get("submitted_at"),
                    "shadow": shadow,
                },
            }

            if not launched:
                message = _not_launched_message(shadow)
                base_meta.update(
                    {
                        "available": False,
                        "found": False,
                        "upstream_found": False,
                        "shadow_launched": False,
                        "launched": False,
                        "reason": "not_launched",
                        "reason_code": "shadow_not_launched",
                        "code": "shadow_not_launched",
                        "kind": "not_launched",
                        "trajectory": None,
                        "message": message,
                        "detail": message,
                        # Keep the comparison's own status at top level.
                        "status": record["status"],
                        "status_label": record["status_label"],
                    }
                )
                return base_meta

            upstream = await backend.get_trajectory(request_id)
            traj = upstream.get("trajectory") if upstream.get("found") else None
            if traj is not None:
                # Surface the trajectory's own fields (stage, timings,
                # segments, ...) at the top level while keeping gateway facts
                # under explicit namespaces.
                payload = dict(traj)
                payload.update(base_meta)
                payload.update(
                    {
                        "available": True,
                        "found": True,
                        "upstream_found": True,
                        "shadow_launched": True,
                        "launched": True,
                        "reason": "found",
                        "reason_code": "found",
                        "trajectory": traj,
                        "trajectory_status": traj.get("status"),
                        "upstream_status": traj.get("status"),
                    }
                )
                # Never let a trajectory payload overwrite comparison status.
                payload["comparison_status"] = record["status"]
                payload["gateway_status"] = record["status"]
                return payload

            missing_reason = (
                "upstream_unavailable"
                if not upstream.get("not_found", True)
                and upstream.get("error")
                and "无法连接" in str(upstream.get("error"))
                else "trajectory_not_found"
            )
            if upstream.get("error") and "超时" in str(upstream.get("error")):
                missing_reason = "upstream_timeout"
            message = (
                "影子请求已发起（原请求编号 "
                f"{request_id}），但新版服务当前查不到对应轨迹；"
                "该轨迹可能已被最近结束的 100 条记录淘汰，或新版服务已重启。"
                "网关侧对照状态保持不变。"
            )
            base_meta.update(
                {
                    "available": False,
                    "found": False,
                    "upstream_found": False,
                    "shadow_launched": True,
                    "launched": True,
                    "reason": missing_reason,
                    "reason_code": missing_reason,
                    "code": missing_reason,
                    "kind": "launched_but_trajectory_missing",
                    "trajectory": None,
                    "upstream_error": upstream.get("error"),
                    "upstream_status_code": upstream.get("status_code"),
                    "message": message,
                    "detail": message,
                    "status": record["status"],
                    "status_label": record["status_label"],
                }
            )
            return base_meta

        # Gateway has never heard of this id: still probe the candidate so an
        # operator holding a raw candidate id can look it up.
        upstream = await backend.get_trajectory(request_id)
        traj = upstream.get("trajectory") if upstream.get("found") else None
        if traj is not None:
            payload = dict(traj)
            payload.update(
                {
                    "request_id": request_id,
                    "available": True,
                    "found": True,
                    "upstream_found": True,
                    "shadow_launched": None,
                    "launched": None,
                    "gateway_record": None,
                    "record": None,
                    "reason": "found_upstream_only",
                    "trajectory": traj,
                }
            )
            return payload

        if upstream.get("error") and not upstream.get("not_found", True):
            return JSONResponse(
                status_code=502,
                content={
                    "detail": "网关没有该请求编号，且查询新版轨迹失败："
                    f"{upstream.get('error')}",
                    "code": "trajectory_upstream_error",
                    "request_id": request_id,
                    "found": False,
                },
            )
        return JSONResponse(
            status_code=404,
            content={
                "detail": "原请求编号不存在，新版也查不到对应轨迹",
                "code": "request_not_found",
                "request_id": request_id,
                "found": False,
            },
        )

    @app.get("/api/requests")
    async def list_requests():
        return {"requests": state.list_request_ids()}

    @app.get("/api/requests/{request_id}")
    async def get_request(request_id: str, request: Request):
        result = await _trajectory_envelope(request_id, request)
        if isinstance(result, JSONResponse):
            return result
        return result

    @app.get("/api/requests/{request_id}/trajectory")
    @app.get("/api/requests/{request_id}/trace")
    async def get_request_trajectory(request_id: str, request: Request):
        result = await _trajectory_envelope(request_id, request)
        if isinstance(result, JSONResponse):
            return result
        return result

    # Aliases matching trajectory-resource style naming.
    @app.get("/api/trajectories/{request_id}")
    @app.get("/api/shadow/{request_id}")
    @app.get("/api/shadows/{request_id}")
    async def get_trajectory_alias(request_id: str, request: Request):
        result = await _trajectory_envelope(request_id, request)
        if isinstance(result, JSONResponse):
            return result
        return result

    @app.get("/api/trajectory/{request_id}")
    @app.get("/api/traces/{request_id}")
    async def get_trace_alias(request_id: str, request: Request):
        result = await _trajectory_envelope(request_id, request)
        if isinstance(result, JSONResponse):
            return result
        return result

    # Nested / alternative resource spellings of the same lookup.
    @app.get("/api/rounds/{round_id}/requests/{request_id}")
    @app.get("/api/rounds/{round_id}/requests/{request_id}/trajectory")
    async def get_round_request_trajectory(
        round_id: str, request_id: str, request: Request
    ):
        result = await _trajectory_envelope(request_id, request)
        if isinstance(result, JSONResponse):
            return result
        if isinstance(result, dict):
            result.setdefault("round_id", round_id)
        return result

    @app.get("/api/search/{request_id}/trajectory")
    @app.get("/api/searches/{request_id}/trajectory")
    async def get_search_trajectory_alias(request_id: str, request: Request):
        result = await _trajectory_envelope(request_id, request)
        if isinstance(result, JSONResponse):
            return result
        return result

    @app.get("/api/trajectories/{request_id}/raw")
    async def get_trajectory_raw(request_id: str, request: Request):
        """Pass-through of the candidate's raw trajectory response."""
        backend: HttpSearchBackend = request.app.state.backend
        upstream = await backend.get_trajectory(request_id)
        if upstream.get("found"):
            return upstream["trajectory"]
        return JSONResponse(
            status_code=404,
            content={
                "detail": "新版查不到该轨迹",
                "code": "trajectory_not_found",
                "request_id": request_id,
                "found": False,
            },
        )

    @app.post("/api/search")
    async def submit_search(submission: SearchSubmission, request: Request):
        """Answer with the legacy result immediately; shadow asynchronously."""
        query = submission.query.strip()
        if not query:
            raise HTTPException(status_code=422, detail="搜索词不能为空")

        round_obj = (
            state.rounds.get(submission.round_id)
            if submission.round_id
            else state.current_round()
        )
        if round_obj is None:
            raise HTTPException(status_code=404, detail="轮次不存在")
        if round_obj.sealed:
            raise HTTPException(
                status_code=409, detail="该轮次已封存，请开启新一轮后再提交"
            )

        backend: HttpSearchBackend = request.app.state.backend

        # 1) Legacy call, synchronously: the browser gets this response.
        legacy_doc_ids: Optional[List[str]] = None
        legacy_results = None
        legacy_error: Optional[str] = None
        try:
            payload = await backend.search(
                "legacy", query, settings.comparison_limit
            )
            legacy_results = payload["results"]
            legacy_doc_ids = extract_doc_ids(payload)
        except SearchBackendError as exc:
            legacy_error = str(exc)

        # 2) Record the request and reserve a shadow slot (atomic, under lock).
        delay_ms = state.snapshot_settings()["shadow_delay_ms"]
        record = state.begin_request(
            round_obj.id,
            query,
            settings.comparison_limit,
            legacy_doc_ids=legacy_doc_ids,
            legacy_results=legacy_results,
            legacy_error=legacy_error,
            client_request_id=submission.request_id,
        )
        if record is None:
            raise HTTPException(
                status_code=409, detail="该轮次已封存，请开启新一轮后再提交"
            )

        # 3) Fire-and-forget shadow call when a slot was reserved.
        if record.shadow.status == PENDING and legacy_doc_ids is not None:
            try:
                task = asyncio.create_task(
                    run_shadow(
                        backend,
                        round_obj.id,
                        record.id,
                        query,
                        settings.comparison_limit,
                        delay_ms,
                        legacy_doc_ids,
                    )
                )
            except Exception:
                state.complete_shadow(
                    round_obj.id, record.id, FAILED, error="无法启动影子任务"
                )
            else:
                state.register_task(round_obj.id, task)

        round_payload = state.get_round(round_obj.id)
        return {
            "round_id": round_obj.id,
            "request_id": record.id,
            "seq": record.seq,
            "query": query,
            "legacy": {
                "doc_ids": legacy_doc_ids or [],
                "results": legacy_results or [],
                "error": legacy_error,
            },
            "shadow": {
                "status": record.shadow.status,
                "launched": record.shadow.status == PENDING,
            },
            "round": round_payload,
        }

    return app


app = create_app()
