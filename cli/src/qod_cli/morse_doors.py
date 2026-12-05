"""Probe which doors a QoD station speaks (the data behind the hidden QOD? signal).

QOD is the maritime Q code "Can you communicate with me in ...?", followed by a digit
for the language. Here the digits are the doors: 0 MCP, 1 Flight SQL, 2 Quack,
3 REST data, 4 Console. The numbering is frozen.

Read-only: GET requests and TCP connects, nothing else, with a short timeout each.
"""

from __future__ import annotations

import socket
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from urllib.parse import urlparse

import httpx

PROBE_TIMEOUT_S = 1.5

# `commands/status.py` has `_get_json` and `_tcp_open` doing nearly the same work, but their
# 5 s and 2 s timeouts suit an operator's diagnostic, and this signal must never make anyone
# wait. So the two small helpers below are re-implemented with PROBE_TIMEOUT_S; this is the
# only deliberate duplication.

_DEFAULT_FLIGHT_PORT = 31338
_DEFAULT_QUACK_PORT = 9494
# Made-up tenant and database: the REST data edge authenticates before any lookup, so a
# request with no credentials answers 401 when the edge is on and 404 when it is off.
_REST_DATA_PROBE_PATH = "/data/v1/tenant/qod/database/qod/schemas"


@dataclass(frozen=True)
class Door:
    number: int
    name: str
    open: bool
    address: str
    host: str = ""
    port: int = 0
    tls: bool = False


@dataclass(frozen=True)
class Station:
    manager_url: str
    doors: tuple[Door, ...]  # always five, ordered 0-4


def _http_status(url: str) -> int:
    """Status code of a GET, 0 on any HTTP-level failure. Never raises."""
    try:
        return httpx.get(url, timeout=PROBE_TIMEOUT_S, follow_redirects=False).status_code
    except httpx.HTTPError:
        return 0


def _tcp_open(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=PROBE_TIMEOUT_S):
            return True
    except OSError:
        return False


def _client_config(base: str) -> dict | None:
    """The public `/api/config/client` object, or None when nothing QoD-like answers."""
    try:
        resp = httpx.get(
            f"{base}/api/config/client", timeout=PROBE_TIMEOUT_S, follow_redirects=False
        )
    except httpx.HTTPError:
        return None
    if resp.status_code != 200:
        return None
    try:
        body = resp.json()
    except ValueError:
        return None
    return body if isinstance(body, dict) else None


def _advertised_host(cfg: dict, key: str, manager_host: str) -> str:
    # Same replacement as `qod status`: a server bound to 0.0.0.0 is reached at the manager's host.
    host = cfg.get(key) or manager_host
    return manager_host if host == "0.0.0.0" else str(host)


def _as_int(value: object, default: int) -> int:
    if value is None:
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def listen(manager_url: str) -> Station | None:
    """Ask the station at `manager_url` which doors it speaks; None when nobody answers."""
    base = manager_url.rstrip("/")
    cfg = _client_config(base)
    if cfg is None:
        return None

    manager_host = urlparse(base).hostname or "localhost"
    flight_host = _advertised_host(cfg, "flightSqlHost", manager_host)
    flight_port = _as_int(cfg.get("flightSqlPort") or None, _DEFAULT_FLIGHT_PORT)
    flight_tls = bool(cfg.get("flightSqlTls", True))
    quack_host = _advertised_host(cfg, "quackHost", manager_host)
    quack_port = _as_int(cfg.get("quackPort"), _DEFAULT_QUACK_PORT)
    quack_on = cfg.get("quackEnabled") is True and quack_port != 0

    # One worker per door probe: after the config, the worst case is one more PROBE_TIMEOUT_S
    # (about 2 x in all), not five more, even when a remote manager's ports are filtered.
    with ThreadPoolExecutor(max_workers=5) as pool:
        mcp = pool.submit(_http_status, f"{base}/mcp")
        flight = pool.submit(_tcp_open, flight_host, flight_port)
        quack = pool.submit(_tcp_open, quack_host, quack_port) if quack_on else None
        rest = pool.submit(_http_status, f"{base}{_REST_DATA_PROBE_PATH}")
        console = pool.submit(_http_status, f"{base}/ui/")
        mcp_open = mcp.result() == 405
        flight_open = flight.result()
        quack_open = quack.result() if quack is not None else False
        rest_open = rest.result() == 401
        console_open = console.result() == 200

    scheme = "grpc+tls" if flight_tls else "grpc"
    doors = (
        Door(0, "MCP", mcp_open, f"{base}/mcp"),
        Door(
            1,
            "Flight SQL",
            flight_open,
            f"{scheme}://{flight_host}:{flight_port}",
            flight_host,
            flight_port,
            flight_tls,
        ),
        Door(
            2,
            "Quack",
            quack_open,
            f"quack:{quack_host}:{quack_port}",
            quack_host,
            quack_port,
        ),
        Door(3, "REST data", rest_open, f"{base}/data/v1"),
        Door(4, "Console", console_open, f"{base}/ui"),
    )
    return Station(base, doors)
