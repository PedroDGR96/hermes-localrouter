from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import json
import logging
import os
import socket
import tempfile
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass

import httpx
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse

# ----------------------------------------------------------------------
# CONFIG
# ----------------------------------------------------------------------

logging.basicConfig(
    level=os.getenv("HERMES_LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("hermes-router")

# Trusted, known-good servers. Auto-discovery (below) only ever *adds* to
# this — it never overrides or removes an entry defined here.
SERVERS: dict[str, str] = {
    "mi50": "http://127.0.0.1:1234",
    "rx6600": "http://192.168.0.245:1234",
    "rtx5050": "http://192.168.0.85:1234",
}

SERVER_MAX_CONCURRENCY = {
    "mi50": int(os.getenv("HERMES_MI50_MAX_CONCURRENCY", "2")),
    "rx6600": int(os.getenv("HERMES_RX6600_MAX_CONCURRENCY", "2")),
    "rtx5050": int(os.getenv("HERMES_RTX5050_MAX_CONCURRENCY", "4")),
}
DEFAULT_MAX_CONCURRENCY = int(os.getenv("HERMES_DEFAULT_MAX_CONCURRENCY", "4"))
CONCURRENCY_WAIT_SECONDS = float(os.getenv("HERMES_CONCURRENCY_WAIT_SECONDS", "2.0"))

API_KEY = os.getenv("HERMES_API_KEY")
MODEL_REFRESH_TTL = float(os.getenv("HERMES_MODEL_REFRESH_TTL_SECONDS", "30"))

UPSTREAM_TIMEOUT = httpx.Timeout(connect=5.0, read=None, write=30.0, pool=5.0)
DISCOVERY_TIMEOUT = 5.0  # for /v1/models calls, both during refresh and probing

# --- LAN auto-discovery ---
DISCOVERY_ENABLED = os.getenv("HERMES_DISCOVERY_ENABLED", "true").lower() not in (
    "0", "false", "no",
)
DISCOVERY_PORT = int(os.getenv("HERMES_DISCOVERY_PORT", "1234"))
DISCOVERY_CIDR = os.getenv("HERMES_DISCOVERY_CIDR")  # auto-detected if unset
DISCOVERY_INTERVAL_SECONDS = float(os.getenv("HERMES_DISCOVERY_INTERVAL_SECONDS", "300"))
DISCOVERY_CONNECT_TIMEOUT = float(os.getenv("HERMES_DISCOVERY_CONNECT_TIMEOUT", "0.3"))
DISCOVERY_CONCURRENCY = int(os.getenv("HERMES_DISCOVERY_CONCURRENCY", "64"))

CACHE_DIR = os.getenv("HERMES_CACHE_DIR") or os.path.join(tempfile.gettempdir(), "hermes-router")
CACHE_FILE = os.path.join(CACHE_DIR, "discovered_servers.json")

# ----------------------------------------------------------------------
# STATE
# ----------------------------------------------------------------------

MODEL_TO_SERVERS: dict[str, list[str]] = {}
MODEL_INFO: dict[str, dict] = {}
MODEL_NATIVE: dict[str, dict] = {}

SERVER_ONLINE: dict[str, bool] = {name: False for name in SERVERS}
SERVER_SOURCE: dict[str, str] = {name: "static" for name in SERVERS}

_refresh_lock = asyncio.Lock()
_last_refresh = 0.0

_semaphores: dict[str, asyncio.Semaphore] = {
    name: asyncio.Semaphore(SERVER_MAX_CONCURRENCY.get(name, DEFAULT_MAX_CONCURRENCY))
    for name in SERVERS
}
_active_requests: dict[str, int] = {name: 0 for name in SERVERS}


@dataclass
class ServerMetrics:
    requests_handled: int = 0
    requests_failed: int = 0
    timeouts: int = 0
    stream_failures: int = 0
    total_latency: float = 0.0
    total_tokens: int = 0

    @property
    def avg_latency_seconds(self) -> float | None:
        if not self.requests_handled:
            return None
        return round(self.total_latency / self.requests_handled, 3)

    @property
    def tokens_per_second(self) -> float | None:
        # Best-effort, non-streaming responses only (see note further down).
        if not self.total_latency or not self.total_tokens:
            return None
        return round(self.total_tokens / self.total_latency, 1)

    def to_dict(self, server: str) -> dict:
        return {
            "online": SERVER_ONLINE[server],
            "active_requests": _active_requests[server],
            "max_concurrency": SERVER_MAX_CONCURRENCY.get(server, DEFAULT_MAX_CONCURRENCY),
            "requests_handled": self.requests_handled,
            "requests_failed": self.requests_failed,
            "timeouts": self.timeouts,
            "stream_failures": self.stream_failures,
            "avg_latency_seconds": self.avg_latency_seconds,
            "tokens_per_second": self.tokens_per_second,
        }


METRICS: dict[str, ServerMetrics] = {name: ServerMetrics() for name in SERVERS}


class UpstreamUnavailable(Exception):
    def __init__(self, server: str, reason: str, timed_out: bool):
        self.server = server
        self.reason = reason
        self.timed_out = timed_out


def _mark_success(server: str, elapsed: float, tokens: int | None = None) -> None:
    SERVER_ONLINE[server] = True
    m = METRICS[server]
    m.requests_handled += 1
    m.total_latency += elapsed
    if tokens:
        m.total_tokens += tokens


def _mark_failure(server: str, timed_out: bool) -> None:
    SERVER_ONLINE[server] = False
    m = METRICS[server]
    m.requests_failed += 1
    if timed_out:
        m.timeouts += 1


# ----------------------------------------------------------------------
# LAN AUTO-DISCOVERY
# ----------------------------------------------------------------------

def _local_ip() -> str | None:
    """Find our own LAN IP without sending any real traffic — connecting
    a UDP socket just asks the OS to pick the outbound interface/route."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect(("8.8.8.8", 80))
            return s.getsockname()[0]
    except OSError:
        return None


def _default_cidr() -> str | None:
    ip = _local_ip()
    if not ip:
        return None
    return str(ipaddress.ip_network(f"{ip}/24", strict=False))


async def _hostname_for(ip: str) -> str:
    loop = asyncio.get_event_loop()
    try:
        host, _, _ = await loop.run_in_executor(None, socket.gethostbyaddr, ip)
        short = host.split(".")[0]
        safe = "".join(c if c.isalnum() else "-" for c in short).strip("-").lower()
        return safe or f"host-{ip.split('.')[-1]}"
    except (socket.herror, socket.gaierror, OSError):
        return f"host-{ip.split('.')[-1]}"


def _register_server(name: str, url: str, source: str) -> str | None:
    """
    Add a server if it's genuinely new. Returns the name it ended up
    registered under, or None if it was skipped (URL already known under
    some other name). Name collisions get a numeric suffix rather than
    overwriting whatever was already there.
    """
    if url in SERVERS.values():
        return None

    final_name = name
    suffix = 2
    while final_name in SERVERS:
        final_name = f"{name}-{suffix}"
        suffix += 1

    SERVERS[final_name] = url
    SERVER_SOURCE[final_name] = source
    SERVER_ONLINE[final_name] = False
    _semaphores[final_name] = asyncio.Semaphore(
        SERVER_MAX_CONCURRENCY.get(final_name, DEFAULT_MAX_CONCURRENCY)
    )
    _active_requests[final_name] = 0
    METRICS[final_name] = ServerMetrics()
    return final_name


async def _probe(client: httpx.AsyncClient, ip: str, port: int) -> bool:
    try:
        _, writer = await asyncio.wait_for(
            asyncio.open_connection(ip, port), timeout=DISCOVERY_CONNECT_TIMEOUT
        )
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()
    except (OSError, asyncio.TimeoutError):
        return False

    # A live TCP port proves nothing on its own — confirm it actually
    # speaks the OpenAI-compatible API before trusting it as a model server.
    try:
        r = await client.get(f"http://{ip}:{port}/v1/models", timeout=DISCOVERY_TIMEOUT)
        r.raise_for_status()
        return "data" in r.json()
    except Exception:
        return False


async def discover_servers(client: httpx.AsyncClient) -> list[str]:
    """Scan the LAN for confirmed OpenAI-compatible servers on
    DISCOVERY_PORT and register any new ones. Returns the names of
    servers newly registered by this call."""
    if not DISCOVERY_ENABLED:
        return []

    cidr = DISCOVERY_CIDR or _default_cidr()
    if not cidr:
        logger.warning(
            "Discovery: couldn't determine a local subnet to scan; "
            "set HERMES_DISCOVERY_CIDR explicitly (e.g. 192.168.0.0/24)"
        )
        return []

    try:
        network = ipaddress.ip_network(cidr, strict=False)
    except ValueError as e:
        logger.warning("Discovery: invalid HERMES_DISCOVERY_CIDR '%s': %s", cidr, e)
        return []

    sem = asyncio.Semaphore(DISCOVERY_CONCURRENCY)
    found: list[tuple[str, str]] = []

    async def check(ip: str) -> None:
        async with sem:
            if await _probe(client, ip, DISCOVERY_PORT):
                found.append((ip, f"http://{ip}:{DISCOVERY_PORT}"))

    logger.info("Discovery: scanning %s on port %d...", network, DISCOVERY_PORT)
    start = time.monotonic()
    await asyncio.gather(*(check(str(ip)) for ip in network.hosts()))
    logger.info("Discovery: scan finished in %.1fs, %d hit(s)", time.monotonic() - start, len(found))

    newly_registered: list[str] = []
    for ip, url in found:
        name = await _hostname_for(ip)
        registered = _register_server(name, url, source="discovered")
        if registered:
            newly_registered.append(registered)
            logger.info("Discovery: new server '%s' at %s", registered, url)

    if newly_registered:
        _save_cache()

    return newly_registered


def _save_cache() -> None:
    try:
        os.makedirs(CACHE_DIR, exist_ok=True)
        data = {
            name: {"url": url}
            for name, url in SERVERS.items()
            if SERVER_SOURCE.get(name) == "discovered"
        }
        with open(CACHE_FILE, "w") as f:
            json.dump(data, f, indent=2)
    except OSError as e:
        logger.warning("Discovery: couldn't write cache file %s: %s", CACHE_FILE, e)


def _load_cache() -> None:
    if not os.path.exists(CACHE_FILE):
        return
    try:
        with open(CACHE_FILE) as f:
            data = json.load(f)
    except (OSError, ValueError) as e:
        logger.warning("Discovery: couldn't read cache file %s: %s", CACHE_FILE, e)
        return

    loaded = 0
    for name, entry in data.items():
        url = entry.get("url") if isinstance(entry, dict) else None
        if not url:
            continue
        if name in SERVERS:
            logger.warning(
                "Discovery: cached server '%s' clashes with an existing "
                "entry; skipping the cached copy", name,
            )
            continue
        if _register_server(name, url, source="discovered"):
            loaded += 1

    if loaded:
        logger.info("Discovery: loaded %d cached server(s) from %s", loaded, CACHE_FILE)


async def _discovery_loop(client: httpx.AsyncClient) -> None:
    while True:
        await asyncio.sleep(DISCOVERY_INTERVAL_SECONDS)
        try:
            newly_found = await discover_servers(client)
            if newly_found:
                await refresh_models(client, force=True)
        except Exception as e:
            logger.warning("Discovery: periodic scan failed: %s", e)


# ----------------------------------------------------------------------
# MODEL DISCOVERY (per-server /v1/models polling — unrelated to LAN scan)
# ----------------------------------------------------------------------

async def refresh_models(client: httpx.AsyncClient, force: bool = False) -> None:
    global _last_refresh

    async with _refresh_lock:
        now = time.monotonic()
        if not force and (now - _last_refresh) < MODEL_REFRESH_TTL:
            return

        new_model_to_servers: dict[str, list[str]] = {}
        new_model_info: dict[str, dict] = {}
        new_model_native: dict[str, dict] = {}

        for server, url in SERVERS.items():
            try:
                r = await client.get(f"{url}/v1/models", timeout=DISCOVERY_TIMEOUT)
                r.raise_for_status()

                for model in r.json().get("data", []):
                    model_id = model["id"]
                    new_model_to_servers.setdefault(model_id, []).append(server)
                    new_model_info.setdefault(model_id, model)

                SERVER_ONLINE[server] = True

                try:
                    native = await client.get(
                        f"{url}/api/v1/models", timeout=DISCOVERY_TIMEOUT
                    )
                    native.raise_for_status()
                    for model in native.json().get("models", []):
                        new_model_native.setdefault(model["key"], model)
                except Exception as e:
                    logger.debug("[%s] Native API unavailable: %s", server, e)

            except Exception as e:
                SERVER_ONLINE[server] = False
                logger.warning("[%s] Offline: %s", server, e)

        MODEL_TO_SERVERS.clear()
        MODEL_TO_SERVERS.update(new_model_to_servers)
        MODEL_INFO.clear()
        MODEL_INFO.update(new_model_info)
        MODEL_NATIVE.clear()
        MODEL_NATIVE.update(new_model_native)

        _last_refresh = time.monotonic()

        online = [s for s, up in SERVER_ONLINE.items() if up]
        logger.info(
            "Refreshed: %d model(s) across %d/%d server(s) online",
            len(MODEL_TO_SERVERS), len(online), len(SERVERS),
        )
        for model_id, hosts in MODEL_TO_SERVERS.items():
            logger.info("  %-30s -> %s", model_id, ", ".join(hosts))


def get_candidates(model: str) -> list[str]:
    servers = MODEL_TO_SERVERS.get(model, [])
    return sorted(servers, key=lambda s: (not SERVER_ONLINE.get(s, False), _active_requests[s]))


# ----------------------------------------------------------------------
# AUTH
# ----------------------------------------------------------------------

async def require_api_key(request: Request) -> None:
    if not API_KEY:
        return
    header = request.headers.get("authorization", "")
    token = header[7:] if header.lower().startswith("bearer ") else header
    if token != API_KEY:
        raise HTTPException(401, "Invalid or missing API key")


# ----------------------------------------------------------------------
# APP / LIFESPAN
# ----------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.client = httpx.AsyncClient(
        timeout=UPSTREAM_TIMEOUT,
        limits=httpx.Limits(max_connections=100, max_keepalive_connections=20),
    )

    _load_cache()
    await refresh_models(app.state.client, force=True)

    discovery_task = None
    if DISCOVERY_ENABLED:
        try:
            found = await discover_servers(app.state.client)
            if found:
                await refresh_models(app.state.client, force=True)
        except Exception as e:
            logger.warning("Discovery: initial scan failed: %s", e)
        discovery_task = asyncio.create_task(_discovery_loop(app.state.client))

    try:
        yield
    finally:
        if discovery_task:
            discovery_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await discovery_task
        await app.state.client.aclose()


app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=os.getenv("HERMES_CORS_ORIGINS", "*").split(","),
    allow_methods=["*"],
    allow_headers=["*"],
)


# ----------------------------------------------------------------------
# HEALTH / METRICS / SERVERS
# ----------------------------------------------------------------------

@app.get("/health")
async def health():
    return {
        "status": "ok" if any(SERVER_ONLINE.values()) else "degraded",
        "servers": {
            name: {
                "online": SERVER_ONLINE[name],
                "active_requests": _active_requests[name],
                "max_concurrency": SERVER_MAX_CONCURRENCY.get(name, DEFAULT_MAX_CONCURRENCY),
            }
            for name in SERVERS
        },
        "models_loaded": len(MODEL_TO_SERVERS),
    }


@app.get("/metrics", dependencies=[Depends(require_api_key)])
async def metrics():
    return {name: METRICS[name].to_dict(name) for name in SERVERS}


@app.get("/servers", dependencies=[Depends(require_api_key)])
async def servers():
    return {
        name: {
            "url": url,
            "source": SERVER_SOURCE.get(name, "static"),
            "online": SERVER_ONLINE[name],
            "active_requests": _active_requests[name],
            "max_concurrency": SERVER_MAX_CONCURRENCY.get(name, DEFAULT_MAX_CONCURRENCY),
        }
        for name, url in SERVERS.items()
    }


@app.post("/discover", dependencies=[Depends(require_api_key)])
async def trigger_discovery(request: Request):
    if not DISCOVERY_ENABLED:
        raise HTTPException(400, "Discovery is disabled (HERMES_DISCOVERY_ENABLED=false)")

    newly_found = await discover_servers(request.app.state.client)
    if newly_found:
        await refresh_models(request.app.state.client, force=True)

    return {"newly_found": newly_found, "total_servers": len(SERVERS)}


# ----------------------------------------------------------------------
# MODELS
# ----------------------------------------------------------------------

@app.get("/v1/models", dependencies=[Depends(require_api_key)])
async def models(request: Request):
    await refresh_models(request.app.state.client)
    return {"object": "list", "data": list(MODEL_INFO.values())}


@app.get("/api/v1/models", dependencies=[Depends(require_api_key)])
async def api_models(request: Request):
    await refresh_models(request.app.state.client)
    return {"models": list(MODEL_NATIVE.values())}


@app.get("/v1/models/{model_id:path}", dependencies=[Depends(require_api_key)])
async def model_info(model_id: str):
    if model_id not in MODEL_INFO:
        raise HTTPException(404, "Unknown model")
    return MODEL_INFO[model_id]


@app.get("/api/v1/models/{model_id:path}", dependencies=[Depends(require_api_key)])
async def api_model_info(model_id: str):
    if model_id not in MODEL_NATIVE:
        raise HTTPException(404, "Unknown model")
    return MODEL_NATIVE[model_id]


# ----------------------------------------------------------------------
# FORWARDING (load balancing + failover + concurrency limits)
# ----------------------------------------------------------------------

async def _forward_non_stream(
    client: httpx.AsyncClient, target: str, path: str, body: dict, server: str
) -> JSONResponse:
    start = time.monotonic()
    try:
        response = await client.post(f"{target}{path}", json=body)
    except httpx.TimeoutException:
        raise UpstreamUnavailable(server, "timed out", timed_out=True)
    except httpx.ConnectError:
        raise UpstreamUnavailable(server, "unreachable", timed_out=False)

    elapsed = time.monotonic() - start

    try:
        payload = response.json()
    except ValueError:
        _mark_success(server, elapsed)
        raise HTTPException(502, f"Upstream '{server}' returned a non-JSON response")

    _mark_success(server, elapsed, tokens=(payload.get("usage") or {}).get("total_tokens"))
    return JSONResponse(payload, status_code=response.status_code)


async def _forward_stream(
    client: httpx.AsyncClient,
    target: str,
    path: str,
    body: dict,
    server: str,
    release_cb,
) -> StreamingResponse:
    start = time.monotonic()
    stream_ctx = client.stream("POST", f"{target}{path}", json=body)

    try:
        upstream = await stream_ctx.__aenter__()
    except httpx.TimeoutException:
        raise UpstreamUnavailable(server, "timed out", timed_out=True)
    except httpx.ConnectError:
        raise UpstreamUnavailable(server, "unreachable", timed_out=False)

    _mark_success(server, time.monotonic() - start)

    async def generate():
        try:
            async for chunk in upstream.aiter_bytes():
                yield chunk
        except httpx.TimeoutException:
            METRICS[server].stream_failures += 1
            logger.warning("Upstream '%s' timed out mid-stream", server)
        except httpx.RemoteProtocolError:
            METRICS[server].stream_failures += 1
            logger.warning("Upstream '%s' dropped the connection mid-stream", server)
        finally:
            await stream_ctx.__aexit__(None, None, None)
            release_cb()

    return StreamingResponse(
        generate(), media_type="text/event-stream", status_code=upstream.status_code
    )


async def forward_request(
    request: Request, model: str, path: str, body: dict, stream: bool
):
    client: httpx.AsyncClient = request.app.state.client

    if model not in MODEL_TO_SERVERS:
        await refresh_models(client, force=True)

    candidates = get_candidates(model)
    if not candidates:
        raise HTTPException(404, f"Unknown model '{model}'")

    errors: list[str] = []

    for server in candidates:
        target = SERVERS[server]
        sem = _semaphores[server]

        try:
            await asyncio.wait_for(sem.acquire(), timeout=CONCURRENCY_WAIT_SECONDS)
        except asyncio.TimeoutError:
            cap = SERVER_MAX_CONCURRENCY.get(server, DEFAULT_MAX_CONCURRENCY)
            errors.append(f"{server}: at concurrency limit ({cap})")
            continue

        _active_requests[server] += 1
        stream_started = False

        def release() -> None:
            _active_requests[server] -= 1
            sem.release()

        try:
            if stream:
                response = await _forward_stream(client, target, path, body, server, release)
                stream_started = True
                return response

            return await _forward_non_stream(client, target, path, body, server)

        except UpstreamUnavailable as e:
            _mark_failure(server, timed_out=e.timed_out)
            errors.append(f"{server}: {e.reason}")
            logger.warning(
                "'%s' %s on '%s'; trying next candidate", model, e.reason, server
            )
            continue

        finally:
            if not stream_started:
                release()

    raise HTTPException(
        502, f"All candidate server(s) for '{model}' failed: " + "; ".join(errors)
    )


# ----------------------------------------------------------------------
# CHAT
# ----------------------------------------------------------------------

@app.post("/v1/chat/completions", dependencies=[Depends(require_api_key)])
async def chat(request: Request):
    try:
        body = await request.json()
    except ValueError:
        raise HTTPException(400, "Request body is not valid JSON")

    model = body.get("model")
    if not model:
        raise HTTPException(400, "No model supplied")

    logger.debug("Incoming chat request for '%s': %s", model, body)

    return await forward_request(
        request, model, "/v1/chat/completions", body, stream=body.get("stream", False)
    )


@app.post("/api/v1/chat/completions", dependencies=[Depends(require_api_key)])
async def api_chat(request: Request):
    return await chat(request)


# ----------------------------------------------------------------------
# EMBEDDINGS
# ----------------------------------------------------------------------

@app.post("/v1/embeddings", dependencies=[Depends(require_api_key)])
async def embeddings(request: Request):
    try:
        body = await request.json()
    except ValueError:
        raise HTTPException(400, "Request body is not valid JSON")

    model = body.get("model")
    if not model:
        raise HTTPException(400, "No model supplied")

    return await forward_request(request, model, "/v1/embeddings", body, stream=False)


@app.post("/api/v1/embeddings", dependencies=[Depends(require_api_key)])
async def api_embeddings(request: Request):
    return await embeddings(request)
