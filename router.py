from __future__ import annotations

import asyncio
import contextlib
import ipaddress
import json
import logging
import os
import secrets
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
# When a request comes in for a model we don't recognize, we force a full
# re-poll of every server. Without a floor on that, a burst of concurrent
# requests for the same unknown model would each queue up their own
# redundant re-poll back-to-back. This collapses them into one.
MODEL_FORCE_REFRESH_MIN_INTERVAL = float(
    os.getenv("HERMES_MODEL_FORCE_REFRESH_MIN_INTERVAL_SECONDS", "1.0")
)
# If an upstream is reachable but returns a 5xx (e.g. it OOM'd generating
# the response), try the next candidate server for the same model instead
# of just handing the error back to the client.
FAILOVER_ON_5XX = os.getenv("HERMES_FAILOVER_ON_5XX", "true").lower() not in (
    "0", "false", "no",
)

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
# Discovered (never statically configured) servers get forgotten if they've
# been offline this long. 0 disables pruning entirely (the old behavior).
DISCOVERY_PRUNE_AFTER_SECONDS = float(
    os.getenv("HERMES_DISCOVERY_PRUNE_AFTER_SECONDS", "0")
)
# Hosts never to (re)register via discovery, by IP or hostname. Used to keep
# the static servers from being duplicated by their LAN-facing alias (e.g. the
# box behind both 127.0.0.1 and 192.168.0.172).
DISCOVERY_EXCLUDE_IPS: set[str] = {
    s.strip() for s in os.getenv("HERMES_DISCOVERY_EXCLUDE_IPS", "").split(",") if s.strip()
}
DISCOVERY_EXCLUDE_HOSTNAMES: set[str] = {
    s.strip().lower() for s in os.getenv("HERMES_DISCOVERY_EXCLUDE_HOSTNAMES", "").split(",") if s.strip()
}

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
_last_online_at: dict[str, float] = {name: time.monotonic() for name in SERVERS}

# Auto RAID 0: round-robin counters per model across all servers that host it.
# When a model lives on N servers, consecutive requests rotate through them
# so load is striped evenly (like RAID 0 across disks).
# RAID0_EXCLUDE_MODELS: comma-separated model IDs that should NOT be RAID 0
# striped (always routed to the first candidate only).
RAID0_EXCLUDE_MODELS: set[str] = {
    m.strip() for m in os.getenv("HERMES_RAID0_EXCLUDE_MODELS", "").split(",") if m.strip()
}
_raid_rr_counters: dict[str, int] = {}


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
    _last_online_at[server] = time.monotonic()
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
    loop = asyncio.get_running_loop()
    try:
        host, _, _ = await loop.run_in_executor(None, socket.gethostbyaddr, ip)
        short = host.split(".")[0]
        safe = "".join(c if c.isalnum() else "-" for c in short).strip("-").lower()
        return safe or f"host-{ip.split('.')[-1]}"
    except (socket.herror, socket.gaierror, OSError):
        return f"host-{ip.split('.')[-1]}"


def _host_identity(url: str) -> tuple[str | None, str | None]:
    """Return (short_hostname, ip) for a base URL's host."""
    try:
        host = url.split("://", 1)[1].split("/", 1)[0].split(":", 1)[0].strip("[]")
    except (IndexError, AttributeError):
        return None, None
    if host == "localhost":
        ip = "127.0.0.1"
    else:
        try:
            ip = socket.gethostbyname(host)
        except OSError:
            ip = None
    return host.lower(), ip


def _ip_already_registered(ip: str | None) -> bool:
    """True if any currently registered server resolves to the same IP."""
    if not ip:
        return False
    for other in list(SERVERS.values()):
        _other_host, other_ip = _host_identity(other)
        if other_ip == ip:
            return True
    return False


def _register_server(name: str, url: str, source: str) -> str | None:
    """
    Add a server if it's genuinely new. Returns the name it ended up
    registered under, or None if it was skipped (URL already known under
    some other name). Name collisions get a numeric suffix rather than
    overwriting whatever was already there.
    """
    if url in SERVERS.values():
        return None

    # Never (re)register an excluded host, even if it arrived via the cache
    # (a cached entry from a past run with discovery on).
    host_name, host_ip = _host_identity(url)
    if host_name in DISCOVERY_EXCLUDE_HOSTNAMES or host_ip in DISCOVERY_EXCLUDE_IPS:
        logger.info("Discovery: skipping excluded host '%s' (%s)", name, url)
        return None

    # Hard-dedupe by resolved IP: two URLs that point at the same box (e.g. a
    # loopback alias and a LAN-facing alias) must not register as two servers.
    if _ip_already_registered(host_ip):
        logger.info("Discovery: skipping '%s' (%s) — IP %s already registered", name, url, host_ip)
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
    _last_online_at[final_name] = time.monotonic()
    return final_name


def _prune_stale_discovered() -> None:
    """Forget discovered (never statically configured) servers that have
    been offline for longer than DISCOVERY_PRUNE_AFTER_SECONDS. Static
    entries from SERVERS' initial definition are never touched."""
    if not DISCOVERY_PRUNE_AFTER_SECONDS:
        return

    now = time.monotonic()
    for name in list(SERVERS):
        if SERVER_SOURCE.get(name) != "discovered" or SERVER_ONLINE.get(name):
            continue
        if now - _last_online_at.get(name, now) < DISCOVERY_PRUNE_AFTER_SECONDS:
            continue

        logger.info(
            "Discovery: pruning '%s' (%s) — offline for over %.0fs",
            name, SERVERS[name], DISCOVERY_PRUNE_AFTER_SECONDS,
        )
        del SERVERS[name]
        for d in (SERVER_SOURCE, SERVER_ONLINE, _semaphores, _active_requests, METRICS, _last_online_at):
            d.pop(name, None)

    _save_cache()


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
            _prune_stale_discovered()
        except Exception as e:
            logger.warning("Discovery: periodic scan failed: %s", e)


# ----------------------------------------------------------------------
# MODEL DISCOVERY (per-server /v1/models polling — unrelated to LAN scan)
# ----------------------------------------------------------------------

async def _poll_server(
    client: httpx.AsyncClient, server: str, url: str
) -> tuple[str, bool, list[dict], list[dict]]:
    """Poll one server's /v1/models (and best-effort native /api/v1/models).
    Never raises — a dead/slow server reports itself offline instead of
    propagating, so it can't block the other servers being polled."""
    try:
        r = await client.get(f"{url}/v1/models", timeout=DISCOVERY_TIMEOUT)
        r.raise_for_status()
        openai_models = r.json().get("data", [])
    except Exception as e:
        logger.warning("[%s] Offline: %s", server, e)
        return server, False, [], []

    native_models: list[dict] = []
    try:
        native = await client.get(f"{url}/api/v1/models", timeout=DISCOVERY_TIMEOUT)
        native.raise_for_status()
        native_models = native.json().get("models", [])
    except Exception as e:
        logger.debug("[%s] Native API unavailable: %s", server, e)

    return server, True, openai_models, native_models


async def refresh_models(client: httpx.AsyncClient, force: bool = False) -> None:
    global _last_refresh, MODEL_TO_SERVERS, MODEL_INFO, MODEL_NATIVE

    async with _refresh_lock:
        now = time.monotonic()
        # A forced refresh still respects a small minimum interval: if
        # several requests for the same unknown model arrive at once, only
        # the first should trigger a real re-poll — the rest just wait for
        # the lock and then find a refresh already happened moments ago.
        min_interval = MODEL_REFRESH_TTL if not force else MODEL_FORCE_REFRESH_MIN_INTERVAL
        if (now - _last_refresh) < min_interval:
            return

        # Poll every server concurrently. Previously this awaited each
        # server one at a time, so a single offline/slow server added up
        # to DISCOVERY_TIMEOUT seconds of dead time in front of every
        # other server's turn.
        results = await asyncio.gather(
            *(_poll_server(client, server, url) for server, url in SERVERS.items())
        )

        new_model_to_servers: dict[str, list[str]] = {}
        new_model_info: dict[str, dict] = {}
        new_model_native: dict[str, dict] = {}

        for server, online, openai_models, native_models in results:
            SERVER_ONLINE[server] = online
            if online:
                _last_online_at[server] = time.monotonic()
            for model in openai_models:
                model_id = model["id"]
                new_model_to_servers.setdefault(model_id, []).append(server)
                new_model_info.setdefault(model_id, model)
            for model in native_models:
                new_model_native.setdefault(model["key"], model)

        # Reassign rather than clear()+update() in place. A concurrent
        # request reading these dicts while a refresh is in flight could
        # otherwise observe them mid-clear — briefly empty even though
        # models are actually available. A straight reassignment means any
        # reader sees either the fully-old or fully-new table, never a
        # partial one.
        MODEL_TO_SERVERS = new_model_to_servers
        MODEL_INFO = new_model_info
        MODEL_NATIVE = new_model_native

        _last_refresh = time.monotonic()

        online = [s for s, up in SERVER_ONLINE.items() if up]
        raid0_models = [
            mid for mid, hosts in MODEL_TO_SERVERS.items()
            if len([h for h in hosts if SERVER_ONLINE.get(h, False)]) > 1
        ]
        logger.info(
            "Refreshed: %d model(s) across %d/%d server(s) online",
            len(MODEL_TO_SERVERS), len(online), len(SERVERS),
        )
        if raid0_models:
            logger.info("  RAID 0 active for: %s", ", ".join(raid0_models))
        for model_id, hosts in MODEL_TO_SERVERS.items():
            tag = " [RAID0]" if model_id in raid0_models else ""
            logger.info("  %-30s -> %s%s", model_id, ", ".join(hosts), tag)


def get_candidates(model: str) -> list[str]:
    """Return servers hosting *model*, speed-weighted RAID 0.

    Servers are sorted by throughput (fastest first). Round-robin rotates
    through them, but fast servers naturally get priority because they
    finish first and free up their concurrency slot. Slow servers only
    get overflow when fast ones are at capacity.
    """
    servers = MODEL_TO_SERVERS.get(model, [])
    if not servers:
        return []

    online = [s for s in servers if SERVER_ONLINE.get(s, False)]
    if not online:
        return []

    if model in RAID0_EXCLUDE_MODELS:
        return online

    # Sort by speed: fastest throughput first, then lowest latency,
    # then fewest active requests. This means the round-robin start
    # point always picks the fastest available server.
    def _speed_key(s: str) -> tuple:
        m = METRICS[s]
        tps = m.tokens_per_second or 0
        lat = m.avg_latency_seconds or 999
        # Negate tps so fastest sorts first; positive lat so lowest sorts first
        return (-tps, lat, _active_requests[s])

    online.sort(key=_speed_key)

    idx = _raid_rr_counters.get(model, 0) % len(online)
    rotated = online[idx:] + online[:idx]
    _raid_rr_counters[model] = (idx + 1) % len(online)
    return rotated


# ----------------------------------------------------------------------
# AUTH
# ----------------------------------------------------------------------

async def require_api_key(request: Request) -> None:
    if not API_KEY:
        return
    header = request.headers.get("authorization", "")
    token = header[7:] if header.lower().startswith("bearer ") else header
    if not secrets.compare_digest(token, API_KEY):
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

    # --- Loop state ---
    app.state.loop_task = None
    app.state.loop_state = {"status": "idle", "iteration": 0, "detail": ""}

    # Auto-start the loop if env var is set
    if os.environ.get("HERMES_AUTO_START_LOOP", "").lower() == "true":
        from loop import run_loop  # noqa: E402
        app.state.loop_state = {"status": "starting", "iteration": 0, "detail": "auto-start"}
        app.state.loop_task = asyncio.create_task(
            run_loop(app.state.client, app.state, {})
        )

    try:
        yield
    finally:
        # Stop the loop if running
        if getattr(app.state, "loop_task", None) and not app.state.loop_task.done():
            app.state.loop_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await app.state.loop_task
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


@app.get("/raid0", dependencies=[Depends(require_api_key)])
async def raid0_status():
    """Show which models are automatically RAID 0 striped across servers."""
    striped = {}
    for model_id, hosts in MODEL_TO_SERVERS.items():
        online_hosts = [h for h in hosts if SERVER_ONLINE.get(h, False)]
        if len(online_hosts) > 1:
            striped[model_id] = {
                "servers": online_hosts,
                "rr_counter": _raid_rr_counters.get(model_id, 0),
            }
    return {
        "raid0_models": striped,
        "total_models": len(MODEL_TO_SERVERS),
        "total_servers": len(SERVERS),
        "online_servers": len([s for s in SERVER_ONLINE.values() if s]),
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
# LOOP (autonomous audit loop)
# ----------------------------------------------------------------------

@app.post("/loop/start", dependencies=[Depends(require_api_key)])
async def loop_start(request: Request):
    """Start the autonomous audit loop as a background task."""
    # Parse the body FIRST. The old order (check running -> await
    # request.json() -> create task) had an await point sitting between the
    # "is it already running" check and actually setting state.loop_task.
    # Two genuinely concurrent /loop/start calls could both pass the check
    # before either set loop_task, resulting in two loops running at once
    # against the same repo/state.json. With no await between the check and
    # the assignment below, that window is gone.
    try:
        body = await request.json()
    except ValueError:
        body = {}

    state = request.app.state
    if state.loop_task and not state.loop_task.done():
        raise HTTPException(409, "Loop already running")

    # Clear any stale stop file from a previous run so the loop doesn't exit immediately
    from loop import STOP_F  # noqa: E402
    if STOP_F.exists():
        STOP_F.unlink()

    from loop import run_loop  # noqa: E402 — deferred to avoid circular import

    state.loop_state = {"status": "starting", "iteration": 0, "detail": "launching"}
    state.loop_task = asyncio.create_task(
        run_loop(request.app.state.client, state, body)
    )
    return {"status": "started", "detail": body}


@app.get("/loop/status", dependencies=[Depends(require_api_key)])
async def loop_status(request: Request):
    """Current loop state: iteration, subsystem progress, last outcome."""
    state = request.app.state
    task = state.loop_task
    running = bool(task and not task.done())
    result = dict(state.loop_state)
    result["running"] = running
    if running:
        result["status"] = "running"
    elif result.get("status") in ("starting", "running"):
        result["status"] = "stopped"
    return result


@app.post("/loop/stop", dependencies=[Depends(require_api_key)])
async def loop_stop(request: Request):
    """Gracefully stop the loop (creates stop file, exits on next iteration)."""
    state = request.app.state
    task = state.loop_task
    if not task or task.done():
        state.loop_state["status"] = "idle"
        return {"status": "already_stopped"}

    # Write the stop file so the loop exits cleanly on its next check
    from loop import STOP_F  # noqa: E402
    STOP_F.write_text("stopped via /loop/stop")
    state.loop_state["status"] = "stopping"
    return {"status": "stopping"}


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
        # The server responded, but not with something we can even parse —
        # treat that as a failure rather than a success, both for metrics
        # and so a healthier candidate gets a chance instead.
        _mark_failure(server, timed_out=False)
        raise HTTPException(502, f"Upstream '{server}' returned a non-JSON response")

    if FAILOVER_ON_5XX and response.status_code >= 500:
        # The server is reachable but errored on this specific request
        # (OOM, model crash, etc). Give the next candidate a shot instead
        # of handing the error straight back to the client. (forward_request's
        # except UpstreamUnavailable block is what records the failure --
        # same as the timeout/connect-error cases above -- so we don't
        # double-count it here.)
        raise UpstreamUnavailable(server, f"HTTP {response.status_code}", timed_out=False)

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

    if FAILOVER_ON_5XX and upstream.status_code >= 500:
        # Nothing has been sent to our client yet, so it's still safe to
        # abandon this attempt and try the next candidate rather than
        # streaming an error response.
        with contextlib.suppress(Exception):
            await stream_ctx.__aexit__(None, None, None)
        raise UpstreamUnavailable(server, f"HTTP {upstream.status_code}", timed_out=False)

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

    # Log RAID 0 routing when multiple servers host this model
    online_candidates = [s for s in candidates if SERVER_ONLINE.get(s, False)]
    if len(online_candidates) > 1:
        logger.debug("RAID 0: '%s' candidates=%s (starting %s)", model, candidates, candidates[0])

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
                response.headers["X-Hermes-Server"] = server
                return response

            response = await _forward_non_stream(client, target, path, body, server)
            response.headers["X-Hermes-Server"] = server
            return response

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
# LEGACY COMPLETIONS
# ----------------------------------------------------------------------

@app.post("/v1/completions", dependencies=[Depends(require_api_key)])
async def completions(request: Request):
    try:
        body = await request.json()
    except ValueError:
        raise HTTPException(400, "Request body is not valid JSON")

    model = body.get("model")
    if not model:
        raise HTTPException(400, "No model supplied")

    return await forward_request(
        request, model, "/v1/completions", body, stream=body.get("stream", False)
    )


@app.post("/api/v1/completions", dependencies=[Depends(require_api_key)])
async def api_completions(request: Request):
    return await completions(request)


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
