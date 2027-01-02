"""A stand-in for the network below the real client of the Hub: a helper module, not a test.

`hub_wire` replaces the send function of the HTTP transport, not the session factory of the pinned client. So a test
runs the factory that `lakehouse/storage/hub.py` installed, and it sees the time limits that a real request has.
No request leaves the process.
"""

from __future__ import annotations

import json
from typing import Any, Final

import httpx2
import pytest

__all__ = ["BUCKET", "LABELS", "LIMITS", "Wire", "hub_wire"]

BUCKET: Final = "acct/stage"
LABELS: Final = {"lake": "lake-1", "run": "run-1", "step": "frames"}
#: The time limits of each request that has none of its own (Hub client limits spec D3), in seconds.
LIMITS: Final = {"connect": 10.0, "read": 60.0, "write": 60.0, "pool": 10.0}
_SHA: Final = "a" * 40


def _file(path: str) -> dict[str, Any]:
    return {"type": "file", "path": path, "size": 4, "xetHash": "0" * 64, "uploadedAt": "2026-12-01T00:00:00.000Z"}


class Wire:
    """A mock transport for the real client: it keeps each request, and it answers by the route."""

    def __init__(self) -> None:
        self.seen: list[tuple[str, str, dict[str, Any]]] = []  # the method, the path and the timeouts
        self.urls: list[tuple[str, str, str | None]] = []  # the method, the URL with its query, the authorization
        self.bodies: list[Any] = []
        self.statuses: list[int] = []  # the status of the next answers; then each answer is that of its route
        self.errors: list[type[httpx2.TransportError] | None] = []  # the next requests get no answer but this error
        self.paged = False  # the first answer of a listing names a next page

    def answer(self, request: httpx2.Request) -> httpx2.Response:
        request.read()
        path = request.url.path
        self.seen.append((request.method, path, dict(request.extensions["timeout"])))
        self.urls.append((request.method, str(request.url), request.headers.get("authorization")))
        if request.content and request.headers.get("content-type", "").startswith("application/json"):
            self.bodies.append(json.loads(request.content))
        error = self.errors.pop(0) if self.errors else None
        if error is not None:
            raise error("the failure of a test", request=request)
        if self.statuses:
            return httpx2.Response(self.statuses.pop(0), json={"error": "the answer of a test"}, request=request)
        job = {
            "id": "j1",
            "createdAt": "2026-12-30T08:00:00.000Z",
            "owner": {"id": "o1", "name": "acct", "type": "user"},
            "status": {"stage": "RUNNING", "message": None},
            "labels": dict(LABELS),
        }
        listing = self._listing(path, job) if request.method == "GET" else None
        if listing is not None:
            more = self.paged and "cursor" not in request.url.params
            link = {"Link": f'<https://huggingface.co{path}?cursor=2>; rel="next"'} if more else {}
            return httpx2.Response(200, json=listing, headers=link, request=request)
        if path in ("/api/jobs/acct", "/api/jobs/acct/j1", "/api/jobs/me/j1", "/api/scheduled-jobs/me/s1/run"):
            return httpx2.Response(200, json=job, request=request)
        if path in ("/api/jobs/acct/j1/cancel", "/api/buckets/acct/stage/batch"):
            return httpx2.Response(200, json={}, request=request)
        if path == "/api/buckets/acct/stage":
            info = {"id": BUCKET, "private": True, "createdAt": "2026-12-01T00:00:00.000Z", "size": 9, "totalFiles": 1}
            return httpx2.Response(200, json=info, request=request)
        if path == "/api/buckets/acct/stage/paths-info":
            return httpx2.Response(200, json=[_file(name) for name in self.bodies[-1]["paths"]], request=request)
        if path == "/buckets/acct/stage/resolve/out/results/a/rows.parquet":
            return httpx2.Response(200, content=b"rows", request=request)
        control = self._control(path)
        if control is not None:
            return httpx2.Response(200, json=control, request=request)
        return httpx2.Response(404, json={"error": f"no route of the test for {path}"}, request=request)

    @staticmethod
    def _listing(path: str, job: dict[str, Any]) -> list[Any] | None:
        if path == "/api/jobs/acct":
            return [job]
        if path.startswith("/api/buckets/acct/stage/tree"):
            # The Hub lists the folders of a recursive tree listing too. A folder has no size, and it is no object.
            return [
                {"type": "directory", "path": "out/results/a", "uploadedAt": "2026-12-01T00:00:00.000Z"},
                _file("out/results/a/rows.parquet"),
            ]
        if path in ("/api/buckets/acct", "/api/datasets", "/api/models"):
            return []
        return None

    @staticmethod
    def _control(path: str) -> dict[str, Any] | None:
        """The answers for the lease ledger (a dataset repository), for the scheduled job `s1` and for a Space."""
        if path in ("/api/scheduled-jobs/me/s1", "/api/scheduled-jobs/me/s1/schedule"):
            owner = {"id": "o1", "name": "acct", "type": "user"}
            status = {"lastJob": {"id": "j1", "at": "2026-12-30T08:00:00.000Z"}, "nextJobRunAt": None}
            return {"id": "s1", "schedule": "@daily", "suspend": False, "status": status, "owner": owner}
        if path in ("/api/scheduled-jobs/me/s1/suspend", "/api/scheduled-jobs/me/s1/resume"):
            return {}
        if path == "/api/datasets/acct/control":
            return {"id": "acct/control", "sha": _SHA, "lastModified": "2026-12-30T08:00:00.000Z"}
        if path.startswith("/api/datasets/acct/control/preupload/"):
            return {"files": [{"path": "lease.json", "uploadMode": "regular", "shouldIgnore": False}]}
        if path.startswith("/api/datasets/acct/control/commit/"):
            url = f"https://huggingface.co/datasets/acct/control/commit/{_SHA}"
            return {"commitUrl": url, "commitOid": _SHA, "success": True}
        if path == "/api/spaces/acct/ops/runtime":
            return {"stage": "RUNNING", "hardware": {"current": "cpu-basic", "requested": "cpu-basic"}}
        if path == "/api/spaces/acct/ops/variables":
            return {}
        return None

    def routes(self) -> list[tuple[str, str]]:
        return [(method, path) for method, path, _timeouts in self.seen]

    def limits(self) -> list[dict[str, Any]]:
        """The time limits of each request that was sent."""
        return [timeouts for _method, _path, timeouts in self.seen]


def hub_wire(monkeypatch: pytest.MonkeyPatch) -> Wire:
    """Each request of the process goes to a new `Wire`, until the end of the test.

    The client puts its telemetry into the `User-Agent`. For that, the first request of a process asks the Hub for a
    list that `HF_HOME` keeps for one day. So a test would see one more request on a fresh machine, or once a day. The
    telemetry is therefore off."""
    from huggingface_hub import constants

    wire = Wire()

    def handle_request(_transport: httpx2.HTTPTransport, request: httpx2.Request) -> httpx2.Response:
        return wire.answer(request)

    monkeypatch.setattr(constants, "HF_HUB_DISABLE_TELEMETRY", True)
    monkeypatch.setattr(httpx2.HTTPTransport, "handle_request", handle_request)
    return wire
