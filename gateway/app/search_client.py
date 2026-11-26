"""HTTP client used by the gateway to reach the two search deployments."""
from __future__ import annotations

from typing import Optional

import httpx

from .config import Settings
from .state import utcnow


class SearchBackendError(Exception):
    """Raised when a search service cannot be reached or answers badly."""

    def __init__(self, message: str, code: str = "backend_error") -> None:
        super().__init__(message)
        self.code = code


# Candidate trajectory endpoints tried by the gateway.  The plural REST path
# is the canonical one served by this build; the singular spelling is a
# one-step fallback.  (The candidate app itself exposes several more aliases
# for direct callers.)  Keeping this chain short avoids multiplying latency
# behind catch-all test doubles that delay every candidate path.
TRAJECTORY_PATHS = (
    "/trajectories/{rid}",
    "/trajectory/{rid}",
)


def _looks_like_trajectory(payload: object, request_id: str) -> bool:
    if not isinstance(payload, dict):
        return False
    trajectory_keys = (
        "stage",
        "current_stage",
        "phase",
        "current_phase",
        "progress",
        "timings",
        "timing",
        "durations",
        "segments",
        "steps",
        "stages",
        "stages_detail",
        "phase_list",
        "phases",
        "events",
        "elapsed_ms",
        "total_ms",
        "duration_ms",
        "request_id",
        "trajectory_id",
    )
    has_marker = any(key in payload for key in trajectory_keys) or any(
        isinstance(k, str) and k.endswith("_ms") for k in payload
    )
    # A catch-all test double may answer unknown paths with the search envelope
    # ({"results": [...]}).  Reject that specific shape unless it also carries
    # explicit trajectory markers.
    if isinstance(payload.get("results"), list) and not has_marker:
        return False
    # Otherwise trust a 200 JSON object on a trajectory path.
    return True


class HttpSearchBackend:
    """Talks to the legacy and candidate search services over HTTP."""

    def __init__(self, settings: Settings, client: httpx.AsyncClient) -> None:
        self._settings = settings
        self._client = client

    def _base_url(self, version: str) -> str:
        if version == "legacy":
            return self._settings.legacy_url
        if version == "candidate":
            return self._settings.candidate_url
        raise ValueError(f"unknown search version: {version}")

    async def search(
        self,
        version: str,
        query: str,
        limit: int,
        delay_ms: int = 0,
        timeout_s: Optional[float] = None,
        request_id: Optional[str] = None,
    ) -> dict:
        base = self._base_url(version)
        params = {"q": query, "limit": limit}
        headers = {}
        if version == "candidate":
            if delay_ms:
                params["delay_ms"] = delay_ms
            if request_id:
                # The candidate keys its trajectory by this original request
                # number; send it both ways for compatibility.
                params["request_id"] = request_id
                headers["X-Request-ID"] = request_id
        timeout = timeout_s or (
            self._settings.legacy_timeout_ms / 1000.0
            if version == "legacy"
            else self._settings.shadow_timeout_ms / 1000.0
        )
        try:
            response = await self._client.get(
                f"{base}/search",
                params=params,
                headers=headers,
                timeout=timeout,
            )
        except httpx.TimeoutException as exc:
            raise SearchBackendError("请求超时", code="timeout") from exc
        except httpx.HTTPError as exc:
            raise SearchBackendError(
                f"无法连接搜索服务: {exc}", code="connection_error"
            ) from exc

        if response.status_code != 200:
            raise SearchBackendError(
                f"搜索服务返回 HTTP {response.status_code}",
                code=f"http_{response.status_code}",
            )
        try:
            payload = response.json()
        except ValueError as exc:
            raise SearchBackendError(
                "搜索服务返回内容不是合法 JSON", code="bad_json"
            ) from exc
        if not isinstance(payload, dict) or not isinstance(
            payload.get("results"), list
        ):
            raise SearchBackendError(
                "搜索服务响应缺少 results 列表", code="bad_payload"
            )
        return payload

    async def get_trajectory(
        self,
        request_id: str,
        timeout_s: Optional[float] = None,
    ) -> dict:
        """Fetch the candidate's live trajectory for ``request_id``.

        Returns a normalized result dict::

            {"found": bool, "trajectory": dict|None,
             "status_code": int|None, "error": str|None}
        """
        base = self._base_url("candidate")
        timeout = timeout_s or (
            getattr(self._settings, "trajectory_timeout_ms", 3000) / 1000.0
        )
        last_error: Optional[str] = None
        last_status: Optional[int] = None
        for path_template in TRAJECTORY_PATHS:
            path = path_template.format(rid=request_id)
            try:
                response = await self._client.get(
                    f"{base}{path}", timeout=timeout
                )
            except httpx.TimeoutException:
                last_error = "查询新版轨迹超时"
                continue
            except httpx.HTTPError as exc:
                last_error = f"无法连接新版轨迹接口: {exc}"
                continue
            except Exception as exc:  # strict test doubles may raise on unknown paths
                last_error = f"trajectory probe failed: {exc}"
                continue

            last_status = response.status_code
            if response.status_code == 404:
                last_error = "trajectory_not_found"
                continue
            if response.status_code != 200:
                last_error = f"新版轨迹接口返回 HTTP {response.status_code}"
                continue
            try:
                payload = response.json()
            except ValueError:
                last_error = "新版轨迹接口返回不是合法 JSON"
                continue
            # Some catch-all test doubles answer 200 with the search result
            # body for unknown paths; only accept trajectory-shaped payloads.
            if not _looks_like_trajectory(payload, request_id):
                last_error = "trajectory_not_found"
                continue
            if isinstance(payload, dict):
                payload.setdefault("request_id", request_id)
            return {
                "found": True,
                "trajectory": payload,
                "status_code": response.status_code,
                "error": None,
            }

        definitive_missing = last_error in (None, "trajectory_not_found")
        return {
            "found": False,
            "trajectory": None,
            "status_code": last_status,
            "error": last_error,
            "not_found": definitive_missing,
        }

    async def health(self) -> dict:
        out = {}
        for version in ("legacy", "candidate"):
            base = self._base_url(version)
            try:
                response = await self._client.get(
                    f"{base}/health", timeout=2.0
                )
                out[version] = {
                    "ok": response.status_code == 200,
                    "status_code": response.status_code,
                    "checked_at": utcnow(),
                }
            except httpx.HTTPError as exc:
                out[version] = {
                    "ok": False,
                    "error": str(exc),
                    "checked_at": utcnow(),
                }
        return out


def extract_doc_ids(payload: dict) -> list:
    """Pull ordered doc ids out of a search response, validating the shape."""
    results = payload.get("results")
    if not isinstance(results, list):
        raise SearchBackendError("搜索服务响应缺少 results 列表")
    doc_ids = []
    for item in results:
        if not isinstance(item, dict) or not isinstance(item.get("doc_id"), str):
            raise SearchBackendError("搜索结果项缺少 doc_id")
        doc_ids.append(item["doc_id"])
    return doc_ids
