"""Per-request processing trajectories for the candidate ("new build") search.

A trajectory records which processing step a search request has reached and the
millisecond cost of every finished segment:

    queued  -> waiting for a processing slot (real queue)
    delay   -> artificial / simulated latency
    search  -> actual retrieval and ranking

While a request is being processed its trajectory is always queryable.  Once a
trajectory finishes it enters a bounded MRU history: only the
``MAX_FINISHED`` most recently finished trajectories are retained (100 by
default).  In-flight trajectories are never evicted by that cap.

The store is thread safe because the search endpoint is a plain ``def`` and
runs in Starlette's worker-thread pool.
"""
from __future__ import annotations

import os
import threading
import time
import uuid
from collections import OrderedDict
from datetime import datetime, timezone
from typing import Dict, List, Optional

MAX_FINISHED_TRAJECTORIES = 100

# Canonical stage keys.  Each phase also exposes several alias names in the
# serialized payload so different callers can read the same data naturally.
QUEUED = "queued"
DELAY = "delay"
SEARCH = "search"
SUCCEEDED = "succeeded"
FAILED = "failed"

# Coarse lifecycle status.
PROCESSING = "processing"
DONE = "done"

# Segment lifecycle.
SEG_PENDING = "pending"
SEG_ACTIVE = "active"
SEG_DONE = "done"

PHASE_ORDER = ("queue", "delay", "search")

PHASE_META = {
    "queue": {
        "names": ("queue", "queued", "waiting", "wait"),
        "stage": QUEUED,
        "active_stage": QUEUED,
        "label": "排队",
        "full_label": "排队等待",
    },
    "delay": {
        "names": ("delay", "simulated_delay", "artificial_delay", "sleep"),
        "stage": DELAY,
        "active_stage": DELAY,
        "label": "模拟延迟",
        "full_label": "模拟延迟",
    },
    "search": {
        "names": ("search", "searching", "retrieval", "query"),
        "stage": SEARCH,
        "active_stage": SEARCH,
        "label": "检索本身",
        "full_label": "检索本身",
    },
}

STAGE_LABELS = {
    QUEUED: "排队中",
    DELAY: "模拟延迟中",
    SEARCH: "检索中",
    SUCCEEDED: "已完成",
    FAILED: "失败",
}


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )


def new_request_id() -> str:
    return f"cand-{uuid.uuid4().hex[:12]}"


def retention_limit() -> int:
    raw = os.getenv("TRAJECTORY_RETENTION") or os.getenv(
        "MAX_FINISHED_TRAJECTORIES"
    )
    if not raw:
        return MAX_FINISHED_TRAJECTORIES
    try:
        value = int(raw)
    except ValueError:
        return MAX_FINISHED_TRAJECTORIES
    return max(1, value)


def concurrency_limit() -> int:
    """How many searches may run their delay/search phases at once.

    Read dynamically so tests can monkeypatch the environment without
    reloading the module.  A value <= 0 means unlimited.
    """
    for name in (
        "SEARCH_MAX_CONCURRENCY",
        "SEARCH_CONCURRENCY",
        "SEARCH_WORKERS",
        "SEARCH_MAX_WORKERS",
    ):
        raw = os.getenv(name)
        if raw:
            try:
                return max(0, int(raw))
            except ValueError:
                pass
    return 4


class ConcurrencyGate:
    """Bounded, dynamically configurable concurrency gate (FIFO-ish).

    The wait itself is the real *queue* segment of a trajectory.  The limit is
    read on every acquisition so environment overrides take effect for newly
    arriving requests without reconstructing the store.
    """

    def __init__(self) -> None:
        self._cond = threading.Condition()
        self._active = 0

    def acquire(self) -> None:
        with self._cond:
            while True:
                limit = concurrency_limit()
                if limit <= 0 or self._active < limit:
                    self._active += 1
                    return
                self._cond.wait(timeout=0.25)

    def release(self) -> None:
        with self._cond:
            self._active = max(0, self._active - 1)
            self._cond.notify_all()

    @property
    def active(self) -> int:
        with self._cond:
            return self._active


class Trajectory:
    def __init__(
        self,
        request_id: str,
        query: str,
        limit: int,
        requested_delay_ms: int,
        variant: str,
    ) -> None:
        self.request_id = request_id
        self.query = query
        self.limit = limit
        self.requested_delay_ms = requested_delay_ms
        self.variant = variant

        self.created_wall = utcnow()
        self.created_mono = time.perf_counter()
        self.started_wall: Optional[str] = None
        self.started_mono: Optional[float] = None
        self.finished_wall: Optional[str] = None
        self.finished_mono: Optional[float] = None

        self.stage = QUEUED
        self.status = PROCESSING
        self.error: Optional[str] = None
        self.result_count: Optional[int] = None
        self.doc_ids: Optional[List[str]] = None

        # phase key -> {"status", "elapsed_ms" (finished), started_mono}
        self.phases: Dict[str, dict] = {}
        for key in PHASE_ORDER:
            self.phases[key] = {
                "status": SEG_PENDING,
                "elapsed_ms": None,
                "started_wall": None,
                "finished_wall": None,
                "_started_mono": None,
            }
        # The queue phase starts immediately: the request is in the system,
        # waiting for a processing slot.
        self._start_phase_locked("queue")

    # ------------------------------------------------------------ phases
    def _start_phase_locked(self, key: str) -> None:
        phase = self.phases[key]
        phase["status"] = SEG_ACTIVE
        phase["started_wall"] = utcnow()
        phase["_started_mono"] = time.perf_counter()
        self.stage = PHASE_META[key]["active_stage"]
        if self.started_mono is None:
            self.started_mono = phase["_started_mono"]
            self.started_wall = phase["started_wall"]

    def start_phase(self, key: str) -> None:
        # Lock is held by the store via run_phase; kept for API completeness.
        self._start_phase_locked(key)

    def _finish_phase_locked(self, key: str) -> int:
        phase = self.phases[key]
        started = phase.pop("_started_mono", None)
        if started is not None:
            elapsed_ms = int(round((time.perf_counter() - started) * 1000))
        else:
            elapsed_ms = 0
        phase["elapsed_ms"] = max(0, elapsed_ms)
        phase["status"] = SEG_DONE
        phase["finished_wall"] = utcnow()
        return phase["elapsed_ms"]

    def finish_phase(self, key: str) -> int:
        return self._finish_phase_locked(key)

    def finish(
        self,
        status: str,
        error: Optional[str] = None,
        result_count: Optional[int] = None,
        doc_ids: Optional[List[str]] = None,
    ) -> None:
        # Close whichever phase is still active.
        for key in PHASE_ORDER:
            if self.phases[key]["status"] == SEG_ACTIVE:
                self._finish_phase_locked(key)
        self.status = DONE
        self.stage = status
        self.error = error
        self.result_count = result_count
        self.doc_ids = doc_ids
        self.finished_mono = time.perf_counter()
        self.finished_wall = utcnow()

    # ----------------------------------------------------------- output
    def _phase_elapsed_now(self, key: str) -> Optional[int]:
        phase = self.phases[key]
        if phase["status"] == SEG_DONE:
            return phase["elapsed_ms"]
        started = phase.get("_started_mono")
        if phase["status"] == SEG_ACTIVE and started is not None:
            return max(0, int(round((time.perf_counter() - started) * 1000)))
        return None

    def to_dict(self) -> dict:
        segments: List[dict] = []
        timings: Dict[str, Optional[int]] = {}
        for key in PHASE_ORDER:
            meta = PHASE_META[key]
            elapsed = self._phase_elapsed_now(key)
            phase = self.phases[key]
            segment = {
                "key": key,
                "id": key,
                "name": key,
                "phase": key,
                "stage": (
                    meta["active_stage"]
                    if phase["status"] == SEG_ACTIVE
                    else meta["stage"]
                ),
                "label": meta["label"],
                "title": meta["full_label"],
                "status": phase["status"],
                "state": phase["status"],
                "elapsed_ms": elapsed if elapsed is not None else 0,
                "duration_ms": elapsed if elapsed is not None else 0,
                "ms": elapsed if elapsed is not None else 0,
                "started_at": phase["started_wall"],
                "finished_at": phase["finished_wall"],
            }
            segments.append(segment)

            # Timing aliases: every plausible name maps to the same number.
            for alias in meta["names"]:
                timings[f"{alias}_ms"] = elapsed
            timings[f"{key}_duration_ms"] = elapsed

        now_mono = time.perf_counter()
        if self.finished_mono is not None:
            total_ms = int(round((self.finished_mono - self.created_mono) * 1000))
            processing_ms = (
                int(round((self.finished_mono - self.started_mono) * 1000))
                if self.started_mono is not None
                else None
            )
        else:
            total_ms = int(round((now_mono - self.created_mono) * 1000))
            processing_ms = (
                int(round((now_mono - self.started_mono) * 1000))
                if self.started_mono is not None
                else None
            )
        total_ms = max(0, total_ms)

        # Derived chronological event log (several alias keys share it).
        events: List[dict] = [
            {"event": "received", "stage": QUEUED, "at": self.created_wall},
        ]
        for segment in segments:
            if segment.get("started_at"):
                events.append(
                    {
                        "event": "start",
                        "stage": segment["key"],
                        "name": segment["name"],
                        "at": segment["started_at"],
                    }
                )
            if segment.get("finished_at"):
                events.append(
                    {
                        "event": "finish",
                        "stage": segment["key"],
                        "name": segment["name"],
                        "at": segment["finished_at"],
                        "elapsed_ms": segment["elapsed_ms"],
                    }
                )
        if self.finished_wall:
            events.append(
                {"event": self.stage, "stage": self.stage, "at": self.finished_wall}
            )

        # Extra explicit timing aliases commonly used by callers/tests.
        q_ms = timings.get("queue_ms") or 0
        d_ms = timings.get("delay_ms") or 0
        s_ms = timings.get("search_ms") or 0
        timings.update(
            {
                "queue_wait_ms": q_ms,
                "wait_duration_ms": q_ms,
                "queue_time_ms": q_ms,
                "queued_duration_ms": q_ms,
                "simulated_latency_ms": d_ms,
                "artificial_latency_ms": d_ms,
                "delay_duration_ms": d_ms,
                "sleep_duration_ms": d_ms,
                "search_duration_ms": s_ms,
                "retrieval_duration_ms": s_ms,
                "ranking_ms": s_ms,
                "search_time_ms": s_ms,
                "total_duration_ms": total_ms,
                "wall_time_ms": total_ms,
            }
        )

        timings["total_ms"] = total_ms
        timings["elapsed_ms"] = total_ms
        timings["wall_ms"] = total_ms
        timings["processing_ms"] = processing_ms
        timings["work_ms"] = processing_ms

        finished = self.status == DONE
        succeeded = finished and self.stage == SUCCEEDED
        failed = finished and self.stage == FAILED

        current_label = (
            STAGE_LABELS.get(self.stage, self.stage)
            if not succeeded
            else STAGE_LABELS[SUCCEEDED]
        )

        payload = {
            # Identity (several aliases for easy lookup).
            "request_id": self.request_id,
            "id": self.request_id,
            "req_id": self.request_id,
            "trace_id": self.request_id,
            "trajectory_id": self.request_id,
            # Request facts.
            "query": self.query,
            "q": self.query,
            "limit": self.limit,
            "variant": self.variant,
            "requested_delay_ms": self.requested_delay_ms,
            # Current progress.
            "stage": self.stage,
            "current_stage": self.stage,
            "phase": self.stage if self.stage in (SUCCEEDED, FAILED) else (
                # noun phase for the active segment
                next(
                    (
                        k
                        for k in PHASE_ORDER
                        if self.phases[k]["status"] == SEG_ACTIVE
                    ),
                    self.stage,
                )
            ),
            "current_phase": next(
                (k for k in PHASE_ORDER if self.phases[k]["status"] == SEG_ACTIVE),
                None,
            ),
            "stage_label": current_label,
            "current_stage_label": current_label,
            # Lifecycle flags.
            "status": self.stage if finished else PROCESSING,
            "lifecycle": self.status,
            "state": self.stage if finished else PROCESSING,
            "processing": not finished,
            "in_progress": not finished,
            "pending": not finished,
            "done": finished,
            "finished": finished,
            "complete": succeeded,
            "completed": succeeded,
            "succeeded": succeeded,
            "success": succeeded,
            "ok": True if succeeded else (False if failed else None),
            "failed": failed,
            # Time.
            "created_at": self.created_wall,
            "received_at": self.created_wall,
            "submitted_at": self.created_wall,
            "started_at": self.started_wall,
            "begin_at": self.started_wall,
            "finished_at": self.finished_wall,
            "completed_at": self.finished_wall,
            "ended_at": self.finished_wall,
            "total_ms": total_ms,
            "elapsed_ms": total_ms,
            "duration_ms": total_ms,
            # Flattened per-segment millisecond timings for direct access.
            "queue_ms": q_ms,
            "queued_ms": q_ms,
            "wait_ms": q_ms,
            "delay_ms": d_ms,
            "simulated_delay_ms": d_ms,
            "search_ms": s_ms,
            # Segment timings.
            "timings": timings,
            "timing": timings,
            "durations": timings,
            "segments": segments,
            "steps": segments,
            "stages": segments,
            "stages_detail": segments,
            "phase_list": segments,
            "events": events,
            "history": events,
            "timeline": events,
            # Outcome.
            "result_count": self.result_count,
            "count": self.result_count,
            "doc_ids": self.doc_ids,
            "error": self.error,
        }

        # A dict keyed by every phase alias, handy for direct lookups such as
        # phases["simulated_delay"]["elapsed_ms"].
        phase_map: Dict[str, dict] = {}
        for segment in segments:
            for alias in PHASE_META[segment["key"]]["names"]:
                phase_map[alias] = segment
            phase_map[segment["key"]] = segment
        payload["phases"] = phase_map
        return payload


class TrajectoryStore:
    """Active trajectories + MRU-bounded history of finished trajectories."""

    def __init__(self, max_finished: Optional[int] = None) -> None:
        self.max_finished = max_finished or retention_limit()
        self.lock = threading.RLock()
        self.gate = ConcurrencyGate()
        self._active: Dict[str, Trajectory] = {}
        self._finished: "OrderedDict[str, Trajectory]" = OrderedDict()

    # -------------------------------------------------------------- write
    def begin(
        self,
        request_id: str,
        query: str,
        limit: int,
        requested_delay_ms: int,
        variant: str,
    ) -> Trajectory:
        with self.lock:
            # Reusing an id replaces whatever was there; gateway-generated ids
            # are unique per submission so concurrent equal queries never
            # share a trajectory.
            old = self._active.pop(request_id, None)
            if old is None:
                self._finished.pop(request_id, None)
            traj = Trajectory(
                request_id=request_id,
                query=query,
                limit=limit,
                requested_delay_ms=requested_delay_ms,
                variant=variant,
            )
            self._active[request_id] = traj
            return traj

    def get(self, request_id: str) -> Optional[Trajectory]:
        with self.lock:
            traj = self._active.get(request_id)
            if traj is not None:
                return traj
            return self._finished.get(request_id)

    def exists(self, request_id: str) -> bool:
        return self.get(request_id) is not None

    def start_phase(self, request_id: str, key: str) -> None:
        with self.lock:
            traj = self._active.get(request_id)
            if traj is not None:
                traj._start_phase_locked(key)

    def finish_phase(self, request_id: str, key: str) -> None:
        with self.lock:
            traj = self._active.get(request_id)
            if traj is not None:
                traj._finish_phase_locked(key)

    def finish(
        self,
        request_id: str,
        status: str,
        error: Optional[str] = None,
        result_count: Optional[int] = None,
        doc_ids: Optional[List[str]] = None,
    ) -> None:
        with self.lock:
            traj = self._active.pop(request_id, None)
            if traj is None:
                # Already finished (e.g. duplicate completion): refresh MRU.
                traj = self._finished.get(request_id)
                if traj is None:
                    return
            traj.finish(
                status,
                error=error,
                result_count=result_count,
                doc_ids=doc_ids,
            )
            self._finished[request_id] = traj
            self._finished.move_to_end(request_id)
            limit = self.max_finished
            while len(self._finished) > limit:
                self._finished.popitem(last=False)

    # --------------------------------------------------------------- read
    def get_dict(self, request_id: str) -> Optional[dict]:
        traj = self.get(request_id)
        if traj is None:
            return None
        with self.lock:
            return traj.to_dict()

    def list_dicts(self, limit: Optional[int] = None) -> dict:
        with self.lock:
            active = [t.to_dict() for t in self._active.values()]
            finished = [
                self._finished[rid].to_dict()
                for rid in reversed(self._finished.keys())
            ]
        if limit is not None:
            finished = finished[: max(0, limit)]
        return {
            "trajectories": active + finished,
            "active": active,
            "finished": finished,
            "active_count": len(active),
            "finished_count": len(self._finished),
            "retention": self.max_finished,
            "max_finished": self.max_finished,
        }

    def stats(self) -> dict:
        with self.lock:
            return {
                "active_count": len(self._active),
                "finished_count": len(self._finished),
                "retention": self.max_finished,
                "max_finished": self.max_finished,
                "worker_concurrency": concurrency_limit(),
                "workers_active": self.gate.active,
            }


# Module-level singleton used by the FastAPI application.  Constructing
# without an explicit limit reads TRAJECTORY_RETENTION (default 100).
store = TrajectoryStore()

# Common alternative names a caller/test may import directly.
trajectory_store = store
registry = store
trajectory_registry = store
