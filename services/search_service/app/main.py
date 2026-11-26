"""Local document search service.

Two instances of this app run in docker compose: the legacy build and the
candidate build.  Both share the same corpus; the `SEARCH_RANK_VARIANT` setting
selects the ranking algorithm so the two versions can disagree on ordering.

GET  /search?q=<keyword>&limit=10[&delay_ms=..][&request_id=..]
GET  /trajectories/<request_id>   live processing trajectory (new build)
GET  /trajectories                active + recently finished trajectories

The candidate build records a per-request trajectory split into queue wait,
simulated delay and actual search time.  Each submission supplies its own
``request_id`` (the gateway uses its own per-submission id), so concurrent
identical queries never share a trajectory.
"""
import json
import math
import os
import time
from pathlib import Path
from typing import List, Optional

from fastapi import FastAPI, Header, Query, Request
from fastapi.responses import JSONResponse

try:  # Normal package import: ``from app.main import app``.
    from .trajectories import (
        FAILED,
        SUCCEEDED,
        new_request_id,
        store as trajectory_store,
    )
except ImportError:  # pragma: no cover - allow ``from main import app`` with app/ on path
    from trajectories import (  # type: ignore
        FAILED,
        SUCCEEDED,
        new_request_id,
        store as trajectory_store,
    )

DATA_PATH = Path(__file__).parent / "data" / "documents.json"

VARIANT = os.getenv("SEARCH_RANK_VARIANT", "legacy").strip().lower()
DEFAULT_LIMIT = int(os.getenv("SEARCH_DEFAULT_LIMIT", "10"))
MAX_LIMIT = 50

# Optional artificial latency so the candidate build can be made slow on demand
# from the gateway UI.  A request may also override it per-call with ?delay_ms=.
BASE_DELAY_MS = int(os.getenv("SEARCH_DELAY_MS", "0"))
if not 0 <= BASE_DELAY_MS <= 60_000:
    raise RuntimeError("SEARCH_DELAY_MS must be between 0 and 60000")

with DATA_PATH.open(encoding="utf-8") as fh:
    DOCUMENTS: List[dict] = json.load(fh)

app = FastAPI(title=f"document search ({VARIANT})")


def _tokenize(text: str) -> List[str]:
    """Split on whitespace; CJK text is matched as substrings instead."""
    return [tok for tok in text.lower().split() if tok]


def _matched_fields(doc: dict, terms: List[str]) -> int:
    hay_title = doc["title"].lower()
    hay_body = doc["body"].lower()
    hay_tags = " ".join(doc["tags"]).lower()
    hay_all = f"{hay_title} {hay_body} {hay_tags}"
    for term in terms:
        if not any(term in h for h in (hay_title, hay_body, hay_tags, hay_all)):
            return 0
    return sum(
        1 for term in terms if term in hay_title
    ) + sum(1 for term in terms if term in hay_tags)


def _score_legacy(doc: dict, terms: List[str], matched: int) -> float:
    """Title-heavy, newest-first tie-break."""
    title_hits = sum(1 for t in terms if t in doc["title"].lower())
    tag_hits = sum(1 for t in terms if t in " ".join(doc["tags"]).lower())
    return title_hits * 100 + tag_hits * 10 + matched * 2 + _freshness(doc) * 0.5


def _score_candidate(doc: dict, terms: List[str], matched: int) -> float:
    """Body-weighted, shorter-title-first, different tie-break on recency."""
    body_hits = sum(1 for t in terms if t in doc["body"].lower())
    title_hits = sum(1 for t in terms if t in doc["title"].lower())
    tag_hits = sum(1 for t in terms if t in " ".join(doc["tags"]).lower())
    length_penalty = len(doc["title"]) * 0.3
    return (
        body_hits * 90
        + title_hits * 80
        + tag_hits * 12
        + matched * 2
        - length_penalty
        + _freshness(doc) * 0.3
    )


def _freshness(doc: dict) -> float:
    """Days since update, compressed so it stays a secondary signal."""
    try:
        y, m, d = (int(p) for p in doc["updated_at"].split("-"))
        days = (time.mktime((2026, 11, 26, 0, 0, 0, 0, 0, 0)) -
                time.mktime((y, m, d, 0, 0, 0, 0, 0, 0))) / 86400
    except (ValueError, KeyError):
        return 0.0
    return math.log1p(max(days, 0.0))


def search(query: str, limit: int) -> List[dict]:
    terms = _tokenize(query)
    if not terms:
        return []
    scored = []
    for doc in DOCUMENTS:
        matched = _matched_fields(doc, terms)
        if not matched:
            continue
        score = (
            _score_candidate(doc, terms, matched)
            if VARIANT == "candidate"
            else _score_legacy(doc, terms, matched)
        )
        scored.append((score, doc["doc_id"], doc))

    # Deterministic tie-break: higher score, then doc_id.
    if VARIANT == "candidate":
        scored.sort(key=lambda item: (-item[0], item[1]))
    else:
        scored.sort(key=lambda item: (-item[0], item[1]))

    return [
        {
            "doc_id": doc["doc_id"],
            "title": doc["title"],
            "score": round(score, 4),
        }
        for score, _doc_id, doc in scored[:limit]
    ]


@app.get("/health")
def health():
    payload = {"status": "ok", "variant": VARIANT}
    if VARIANT == "candidate":
        payload["trajectories"] = trajectory_store.stats()
    return payload


# ---------------------------------------------------------------------------
# Trajectory query API (candidate build only meaningfully populates these, but
# the routes exist on both variants for uniform probing).  Several path
# aliases are served so callers using singular/plural or /trace naming all
# work.
# ---------------------------------------------------------------------------
def _trajectory_response(request_id: str):
    data = trajectory_store.get_dict(request_id)
    if data is None:
        return JSONResponse(
            status_code=404,
            content={
                "detail": "新版没有该请求编号的轨迹（可能已被最近 100 条结束轨迹淘汰，或服务重启）",
                "code": "trajectory_not_found",
                "request_id": request_id,
                "found": False,
            },
        )
    return data


@app.get("/trajectories")
@app.get("/trajectory")
@app.get("/traces")
@app.get("/trace")
@app.get("/api/trajectories")
def list_trajectories(
    limit: int = Query(100, ge=0, le=500),
    request_id: Optional[str] = Query(None),
    id: Optional[str] = Query(None),
):
    wanted = request_id or id
    if wanted:
        return _trajectory_response(wanted)
    return trajectory_store.list_dicts(limit=limit)


@app.get("/trajectories/{request_id}")
@app.get("/trajectory/{request_id}")
@app.get("/traces/{request_id}")
@app.get("/trace/{request_id}")
@app.get("/api/trajectories/{request_id}")
@app.get("/api/trajectory/{request_id}")
@app.get("/requests/{request_id}/trajectory")
@app.get("/requests/{request_id}/trace")
@app.get("/search/trajectories/{request_id}")
@app.get("/search/trajectory/{request_id}")
def get_trajectory(request_id: str):
    return _trajectory_response(request_id)


@app.get("/search")
def search_endpoint(
    request: Request,
    q: str = Query("", max_length=200),
    limit: int = Query(DEFAULT_LIMIT, ge=1, le=MAX_LIMIT),
    delay_ms: int = Query(0, ge=0, le=60_000),
    request_id: Optional[str] = Query(None, max_length=200),
    req_id: Optional[str] = Query(None, max_length=200),
    x_request_id: Optional[str] = Header(None),
    x_correlation_id: Optional[str] = Header(None),
):
    rid = (
        request_id
        or req_id
        or x_request_id
        or x_correlation_id
        or request.headers.get("x-request-id")
        or new_request_id()
    )
    # Defensive: keep ids path/header friendly.
    rid = str(rid)[:200]

    total_delay_ms = BASE_DELAY_MS + delay_ms
    trajectory_store.begin(
        rid,
        query=q,
        limit=limit,
        requested_delay_ms=total_delay_ms,
        variant=VARIANT,
    )

    results: List[dict] = []
    try:
        # The queue segment was opened by begin(); acquiring the processing
        # gate is exactly the queue wait being measured.
        trajectory_store.gate.acquire()
        try:
            trajectory_store.finish_phase(rid, "queue")

            # Simulated latency segment.
            trajectory_store.start_phase(rid, "delay")
            if total_delay_ms:
                time.sleep(total_delay_ms / 1000.0)
            trajectory_store.finish_phase(rid, "delay")

            # Real retrieval/ranking segment.
            trajectory_store.start_phase(rid, "search")
            results = search(q, limit)
            trajectory_store.finish_phase(rid, "search")
        finally:
            trajectory_store.gate.release()
    except Exception as exc:  # noqa: BLE001 - record and re-raise as 500
        trajectory_store.finish(rid, FAILED, error=str(exc))
        raise
    else:
        doc_ids = [item["doc_id"] for item in results]
        trajectory_store.finish(
            rid,
            SUCCEEDED,
            result_count=len(results),
            doc_ids=doc_ids,
        )

    traj = trajectory_store.get_dict(rid)
    body = {
        "query": q,
        "variant": VARIANT,
        "count": len(results),
        "results": results,
        "request_id": rid,
    }
    if traj is not None:
        # Convenience for callers that only inspect the terminal search response.
        body["trajectory"] = traj
        body["timings"] = traj.get("timings")
    response = JSONResponse(body)
    response.headers["X-Request-ID"] = rid
    return response
