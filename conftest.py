"""Test-session compatibility shim.

The gateway and the search service both ship an importable package called
``app`` (``gateway/app`` and ``services/search_service/app``), mirroring how
the services run in separate containers/processes.  When one pytest session
collects tests for both, the first imported ``app`` would otherwise stay
cached in ``sys.modules`` and shadow the other service.

Every test module puts the project root it needs at the front of ``sys.path``
just before ``from app... import ...``.  Immediately before a test module is
imported we therefore drop any cached ``app*`` modules; the module's own
``sys.path`` insertion then makes its import resolve to the right package.

This is a no-op for the existing gateway-only test run.
"""
from __future__ import annotations

import sys


def _evict_app_modules() -> None:
    for name in [
        n for n in list(sys.modules) if n == "app" or n.startswith("app.")
    ]:
        del sys.modules[name]


def pytest_collectstart(collector) -> None:
    path = getattr(collector, "path", None)
    if path is None:  # older pytest compatibility
        fspath = getattr(collector, "fspath", None)
        path = fspath
    name = getattr(path, "name", "") or ""
    if name.startswith("test_") and name.endswith(".py"):
        _evict_app_modules()
