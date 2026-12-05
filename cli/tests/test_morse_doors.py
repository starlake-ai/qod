import time

import httpx
import pytest

from qod_cli import morse_doors
from qod_cli.morse_doors import PROBE_TIMEOUT_S, listen

BASE = "http://localhost:20900"
SCHEMAS = f"{BASE}/data/v1/tenant/qod/database/qod/schemas"


def _mock_station(respx_mock, config, mcp=405, schemas=401, ui=200):
    """The public config plus the three HTTP door probes."""
    respx_mock.get(f"{BASE}/api/config/client").mock(return_value=httpx.Response(200, json=config))
    respx_mock.get(f"{BASE}/mcp").mock(return_value=httpx.Response(mcp))
    respx_mock.get(SCHEMAS).mock(return_value=httpx.Response(schemas))
    respx_mock.get(f"{BASE}/ui/").mock(return_value=httpx.Response(ui))


def test_probe_timeout_is_short():
    assert PROBE_TIMEOUT_S == 1.5


def test_all_doors_open(respx_mock, monkeypatch):
    _mock_station(
        respx_mock,
        {
            "flightSqlHost": "0.0.0.0",
            "flightSqlPort": 31338,
            "flightSqlTls": True,
            "quackEnabled": True,
            "quackHost": "0.0.0.0",
            "quackPort": 9494,
        },
    )
    monkeypatch.setattr(morse_doors, "_tcp_open", lambda host, port: True)

    station = listen(BASE)

    assert [d.number for d in station.doors] == [0, 1, 2, 3, 4]
    assert [d.name for d in station.doors] == ["MCP", "Flight SQL", "Quack", "REST data", "Console"]
    assert all(d.open for d in station.doors)
    assert station.doors[0].address == "http://localhost:20900/mcp"
    assert station.doors[1].address == "grpc+tls://localhost:31338"  # 0.0.0.0 replaced
    assert station.doors[2].address == "quack:localhost:9494"
    assert station.doors[3].address == "http://localhost:20900/data/v1"
    assert station.doors[4].address == "http://localhost:20900/ui"
    assert (station.doors[1].host, station.doors[1].port, station.doors[1].tls) == (
        "localhost",
        31338,
        True,
    )
    assert (station.doors[2].host, station.doors[2].port) == ("localhost", 9494)


def test_closed_doors(respx_mock, monkeypatch):
    _mock_station(
        respx_mock,
        {"flightSqlTls": False, "quackEnabled": False, "quackPort": 0},
        mcp=404,
        schemas=404,
        ui=404,
    )
    monkeypatch.setattr(morse_doors, "_tcp_open", lambda host, port: False)

    station = listen(BASE)

    assert [d.open for d in station.doors] == [False] * 5
    assert station.doors[1].address == "grpc://localhost:31338"


def test_quack_needs_enabled_port_and_tcp(respx_mock, monkeypatch):
    _mock_station(respx_mock, {"quackEnabled": True, "quackPort": 0})
    monkeypatch.setattr(morse_doors, "_tcp_open", lambda host, port: True)
    assert listen(BASE).doors[2].open is False


def test_quack_disabled_is_closed_even_if_port_listens(respx_mock, monkeypatch):
    _mock_station(respx_mock, {"quackEnabled": False, "quackPort": 9494})
    monkeypatch.setattr(morse_doors, "_tcp_open", lambda host, port: True)
    assert listen(BASE).doors[2].open is False


def test_advertised_host_is_kept_when_it_is_real(respx_mock, monkeypatch):
    _mock_station(respx_mock, {"flightSqlHost": "edge.example", "flightSqlPort": 4000})
    seen = []
    monkeypatch.setattr(morse_doors, "_tcp_open", lambda host, port: seen.append((host, port)) or True)
    station = listen(BASE)
    assert station.doors[1].address == "grpc+tls://edge.example:4000"
    assert ("edge.example", 4000) in seen


def test_trailing_slash_in_manager_url(respx_mock, monkeypatch):
    _mock_station(respx_mock, {})
    monkeypatch.setattr(morse_doors, "_tcp_open", lambda host, port: False)
    assert listen(BASE + "/").manager_url == BASE


def test_connection_refused_is_silence(respx_mock):
    respx_mock.get(f"{BASE}/api/config/client").mock(side_effect=httpx.ConnectError("refused"))
    assert listen(BASE) is None


def test_door_probes_run_concurrently(respx_mock, monkeypatch):
    # All five door probes: three HTTP, Flight SQL and Quack over TCP.
    _mock_station(respx_mock, {"quackEnabled": True})

    def slow_status(url):
        time.sleep(0.5)
        return 200

    def slow_tcp(host, port):
        time.sleep(0.5)
        return True

    monkeypatch.setattr(morse_doors, "_http_status", slow_status)
    monkeypatch.setattr(morse_doors, "_tcp_open", slow_tcp)

    start = time.monotonic()
    listen(BASE)
    assert time.monotonic() - start < 1.0  # sequential would be about 2.5 s


def test_timeout_is_silence(respx_mock):  # Review Focus 3
    route = respx_mock.get(f"{BASE}/api/config/client").mock(
        side_effect=httpx.ConnectTimeout("slow")
    )
    assert listen(BASE) is None
    assert route.call_count == 1


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(404),
        httpx.Response(200, text="<html>not qod</html>"),
        httpx.Response(200, json=[1, 2]),
    ],
)
def test_non_qod_answer_is_silence(respx_mock, response):  # Review Focus 2
    respx_mock.get(f"{BASE}/api/config/client").mock(return_value=response)
    assert listen(BASE) is None


def test_http_status_is_zero_on_error(respx_mock):
    respx_mock.get(f"{BASE}/mcp").mock(side_effect=httpx.ConnectError("refused"))
    assert morse_doors._http_status(f"{BASE}/mcp") == 0


def test_http_status_does_not_follow_redirects(respx_mock):
    respx_mock.get(f"{BASE}/ui/").mock(
        return_value=httpx.Response(302, headers={"location": f"{BASE}/login"})
    )
    assert morse_doors._http_status(f"{BASE}/ui/") == 302


def test_probes_use_the_short_timeout(monkeypatch):
    seen = []

    def fake_get(url, **kwargs):
        seen.append(kwargs)
        return httpx.Response(200, json={})

    def fake_connect(address, timeout=None):
        seen.append({"tcp_timeout": timeout})
        raise OSError("closed")

    monkeypatch.setattr(morse_doors.httpx, "get", fake_get)
    monkeypatch.setattr(morse_doors.socket, "create_connection", fake_connect)

    morse_doors._http_status(BASE + "/mcp")
    listen(BASE)
    assert morse_doors._tcp_open("localhost", 1) is False

    http_calls = [k for k in seen if "timeout" in k]
    assert http_calls and all(k["timeout"] == PROBE_TIMEOUT_S for k in http_calls)
    assert all(k["follow_redirects"] is False for k in http_calls)
    assert {"tcp_timeout": PROBE_TIMEOUT_S} in seen
