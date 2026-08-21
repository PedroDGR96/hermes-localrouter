"""
Unit tests for router.py.

These don't spin up a real server or hit the network: forwarding logic is
exercised directly via forward_request()/refresh_models() with a fake
httpx.AsyncClient (duck-typed: only .get/.post/.stream are ever called)
and a minimal fake Request (only .headers / .app.state.client are ever
read). Run with: pytest tests/test_router.py
"""
from __future__ import annotations

import asyncio
import time

import httpx
import pytest

import router


# ----------------------------------------------------------------------
# Test doubles
# ----------------------------------------------------------------------

class FakeResponse:
    def __init__(self, status_code=200, json_data=None, chunks=None):
        self.status_code = status_code
        self._json_data = json_data
        self._chunks = chunks or []

    def raise_for_status(self):
        if self.status_code >= 400:
            raise httpx.HTTPStatusError("error", request=None, response=self)

    def json(self):
        if self._json_data is None:
            raise ValueError("no json body")
        return self._json_data

    async def aiter_bytes(self):
        for c in self._chunks:
            yield c


class _StreamCtx:
    def __init__(self, response):
        self.response = response

    async def __aenter__(self):
        return self.response

    async def __aexit__(self, *exc):
        return False


class FakeAsyncClient:
    """handler(method, url, json) -> FakeResponse, set per-test."""

    def __init__(self, handler=None):
        self.handler = handler

    async def get(self, url, timeout=None):
        return self.handler("GET", url, None)

    async def post(self, url, json=None):
        return self.handler("POST", url, json)

    def stream(self, method, url, json=None):
        return _StreamCtx(self.handler(method, url, json))


class FakeRequest:
    def __init__(self, headers=None, client=None):
        self.headers = headers or {}
        if client is not None:
            self.app = type("App", (), {"state": type("State", (), {"client": client})()})()


def reset_servers(names_online: dict[str, bool]):
    """Wipe and rebuild all the per-server state dicts for a clean slate."""
    router.SERVERS.clear()
    router.SERVER_ONLINE.clear()
    router.SERVER_SOURCE.clear()
    router._active_requests.clear()
    router.METRICS.clear()
    router._last_online_at.clear()
    router._semaphores.clear()
    for name, online in names_online.items():
        router.SERVERS[name] = f"http://{name}:1234"
        router.SERVER_SOURCE[name] = "static"
        router.SERVER_ONLINE[name] = online
        router._active_requests[name] = 0
        router.METRICS[name] = router.ServerMetrics()
        router._last_online_at[name] = time.monotonic()
        router._semaphores[name] = asyncio.Semaphore(4)


# ----------------------------------------------------------------------
# get_candidates
# ----------------------------------------------------------------------

def test_get_candidates_prefers_online_and_least_loaded():
    reset_servers({"mi50": True, "rx6600": False, "rtx5050": True})
    router.MODEL_TO_SERVERS = {"m": ["mi50", "rx6600", "rtx5050"]}
    router._active_requests["mi50"] = 2
    router._active_requests["rtx5050"] = 0

    candidates = router.get_candidates("m")

    assert candidates[-1] == "rx6600"  # offline goes last
    assert candidates[0] == "rtx5050"  # online + least loaded goes first


# ----------------------------------------------------------------------
# _register_server
# ----------------------------------------------------------------------

def test_register_server_suffixes_name_collisions():
    reset_servers({"a": True})
    name = router._register_server("a", "http://10.0.0.2:1234", source="discovered")
    assert name == "a-2"


def test_register_server_skips_duplicate_url():
    reset_servers({"a": True})
    result = router._register_server("whatever", router.SERVERS["a"], source="discovered")
    assert result is None


# ----------------------------------------------------------------------
# _prune_stale_discovered
# ----------------------------------------------------------------------

def test_prune_only_removes_offline_discovered_servers(monkeypatch):
    reset_servers({"static1": False, "stale-disc": False})
    router.SERVER_SOURCE["static1"] = "static"
    router.SERVER_SOURCE["stale-disc"] = "discovered"
    router._last_online_at["static1"] = time.monotonic() - 9999
    router._last_online_at["stale-disc"] = time.monotonic() - 9999

    monkeypatch.setattr(router, "DISCOVERY_PRUNE_AFTER_SECONDS", 10.0)
    monkeypatch.setattr(router, "_save_cache", lambda: None)

    router._prune_stale_discovered()

    assert "stale-disc" not in router.SERVERS
    assert "static1" in router.SERVERS  # never pruned, regardless of source


def test_prune_disabled_by_default(monkeypatch):
    reset_servers({"stale-disc": False})
    router.SERVER_SOURCE["stale-disc"] = "discovered"
    router._last_online_at["stale-disc"] = time.monotonic() - 9999
    monkeypatch.setattr(router, "DISCOVERY_PRUNE_AFTER_SECONDS", 0.0)

    router._prune_stale_discovered()

    assert "stale-disc" in router.SERVERS


# ----------------------------------------------------------------------
# require_api_key
# ----------------------------------------------------------------------

def test_require_api_key_accepts_correct_token(monkeypatch):
    monkeypatch.setattr(router, "API_KEY", "supersecret")
    asyncio.run(router.require_api_key(FakeRequest(headers={"authorization": "Bearer supersecret"})))


def test_require_api_key_rejects_wrong_token(monkeypatch):
    monkeypatch.setattr(router, "API_KEY", "supersecret")
    with pytest.raises(router.HTTPException) as exc_info:
        asyncio.run(router.require_api_key(FakeRequest(headers={"authorization": "Bearer nope"})))
    assert exc_info.value.status_code == 401


def test_require_api_key_disabled_when_unset(monkeypatch):
    monkeypatch.setattr(router, "API_KEY", None)
    asyncio.run(router.require_api_key(FakeRequest()))  # must not raise


# ----------------------------------------------------------------------
# refresh_models
# ----------------------------------------------------------------------

def test_refresh_models_polls_concurrently_and_swaps_atomically():
    reset_servers({"s1": False, "s2": False})
    router._last_refresh = 0.0

    def handler(method, url, body):
        if "s1" in url:
            return FakeResponse(json_data={"data": [{"id": "model-a"}]})
        return FakeResponse(json_data={"data": [{"id": "model-b"}]})

    client = FakeAsyncClient(handler)
    asyncio.run(router.refresh_models(client, force=True))

    assert set(router.MODEL_TO_SERVERS) == {"model-a", "model-b"}
    assert router.SERVER_ONLINE["s1"] and router.SERVER_ONLINE["s2"]


def test_refresh_models_collapses_concurrent_forced_refreshes():
    reset_servers({"s1": False})
    router._last_refresh = 0.0
    calls = {"n": 0}

    def handler(method, url, body):
        calls["n"] += 1
        return FakeResponse(json_data={"data": []})

    client = FakeAsyncClient(handler)
    asyncio.run(router.refresh_models(client, force=True))
    first_call_count = calls["n"]

    asyncio.run(router.refresh_models(client, force=True))  # immediately again
    assert calls["n"] == first_call_count  # second call was a no-op (stampede guard)


# ----------------------------------------------------------------------
# forward_request: failover behavior
# ----------------------------------------------------------------------

def test_forward_request_fails_over_on_5xx():
    reset_servers({"bad": True, "good": True})
    router.MODEL_TO_SERVERS = {"m": ["bad", "good"]}
    router._last_refresh = time.monotonic()

    def handler(method, url, body):
        if "bad" in url:
            return FakeResponse(status_code=500, json_data={"error": "oom"})
        return FakeResponse(status_code=200, json_data={"choices": []})

    client = FakeAsyncClient(handler)
    req = FakeRequest(client=client)

    resp = asyncio.run(
        router.forward_request(req, "m", "/v1/chat/completions", {"model": "m"}, stream=False)
    )

    assert resp.headers["X-Hermes-Server"] == "good"
    assert router.METRICS["bad"].requests_failed == 1  # exactly once, not double-counted
    assert router.METRICS["good"].requests_handled == 1


def test_forward_request_streaming_fails_over_before_any_bytes_sent():
    reset_servers({"bad": True, "good": True})
    router.MODEL_TO_SERVERS = {"m": ["bad", "good"]}
    router._last_refresh = time.monotonic()

    def handler(method, url, body):
        if "bad" in url:
            return FakeResponse(status_code=503)
        return FakeResponse(status_code=200, chunks=[b"data: hi\n\n"])

    client = FakeAsyncClient(handler)
    req = FakeRequest(client=client)

    resp = asyncio.run(
        router.forward_request(req, "m", "/v1/chat/completions", {"model": "m", "stream": True}, stream=True)
    )

    async def drain():
        out = b""
        async for chunk in resp.body_iterator:
            out += chunk
        return out

    body = asyncio.run(drain())
    assert resp.headers["X-Hermes-Server"] == "good"
    assert body == b"data: hi\n\n"
    assert router.METRICS["bad"].requests_failed == 1


def test_non_json_upstream_response_counts_as_failure_not_success():
    reset_servers({"only": True})
    router.MODEL_TO_SERVERS = {"m": ["only"]}
    router._last_refresh = time.monotonic()

    client = FakeAsyncClient(lambda method, url, body: FakeResponse(status_code=200, json_data=None))
    req = FakeRequest(client=client)

    with pytest.raises(router.HTTPException):
        asyncio.run(router.forward_request(req, "m", "/v1/chat/completions", {"model": "m"}, stream=False))

    assert router.METRICS["only"].requests_failed == 1
    assert router.METRICS["only"].requests_handled == 0
