import io
import sys

import pytest

from qod_cli import main as main_mod
from qod_cli import morse
from qod_cli.config import save_profile
from qod_cli.morse import Signal, parse_signal, run
from qod_cli.morse_doors import Door, Station

BASE = "http://localhost:20900"
STATIC = "QOD? QOD? QOD?\nQRK 1. QRT.\n"


class Tty(io.StringIO):
    def __init__(self, encoding: str = "utf-8"):
        super().__init__()
        self._encoding = encoding

    @property
    def encoding(self):  # type: ignore[override]
        return self._encoding

    def isatty(self) -> bool:
        return True


class Cp1252(io.StringIO):
    @property
    def encoding(self):  # type: ignore[override]
        return "cp1252"


def _station(rest_open: bool = False, base: str = BASE) -> Station:
    return Station(
        base,
        (
            Door(0, "MCP", True, f"{base}/mcp"),
            Door(1, "Flight SQL", True, "grpc+tls://localhost:31338", "localhost", 31338, True),
            Door(2, "Quack", True, "quack:localhost:9494", "localhost", 9494),
            Door(3, "REST data", rest_open, f"{base}/data/v1"),
            Door(4, "Console", True, f"{base}/ui"),
        ),
    )


@pytest.fixture
def station(monkeypatch):
    st = _station()
    monkeypatch.setattr(morse, "listen", lambda url: st)
    return st


@pytest.fixture
def silence(monkeypatch):
    monkeypatch.setattr(morse, "listen", lambda url: None)


def _no_listen(monkeypatch):
    def boom(url):
        raise AssertionError("no network expected")

    monkeypatch.setattr(morse, "listen", boom)


def test_parse_signal_plain():
    assert parse_signal(["--.-", "---", "-.."]) == Signal(None, None)


def test_parse_signal_with_door_and_profile():
    assert parse_signal(["--profile", "prod", "--.-", "---", "-..", "1"]) == Signal("prod", "1")
    assert parse_signal(["--profile=prod", "--.-", "---", "-.."]) == Signal("prod", None)


@pytest.mark.parametrize(
    "argv",
    [
        [],
        ["--version"],
        ["--json", "--.-", "---", "-.."],
        ["sql", "--.-", "---", "-.."],
        ["--", "--.-", "---", "-.."],
        ["--.-", "---"],
        ["--.-", "---", "-..", "1", "2"],
        ["--profile", "--.-", "---", "-.."],
    ],
)
def test_parse_signal_rejects_other_shapes(argv):
    assert parse_signal(argv) is None


def test_static_when_nobody_answers_off_tty(silence):
    out, slept = io.StringIO(), []
    assert run(Signal(None, None), out, slept.append) == 1
    assert out.getvalue() == STATIC
    assert slept == []


def test_static_animation_is_short_on_tty(silence):
    out, slept = Tty(), []
    assert run(Signal(None, None), out, slept.append) == 1
    assert slept and sum(slept) <= 2.0
    assert out.getvalue().endswith("QRK 1. QRT.\n")
    assert "\r" in out.getvalue()


def test_static_animation_interrupted(silence):
    def interrupt(_):
        raise KeyboardInterrupt

    assert run(Signal(None, None), Tty(), interrupt) == 130


def test_station_listing_off_tty(station):
    out = io.StringIO()
    assert run(Signal(None, None), out, lambda s: None) == 0
    text = out.getvalue()
    lines = text.splitlines()
    assert lines[0] == f"QOD? signal received from {BASE}. Ready to quack."
    assert len(lines) == 6
    assert any("QOD1" in line and "grpc+tls://localhost:31338" in line for line in lines)
    assert lines[4].endswith("off (QOD_DATA_EDGE_ENABLED)")
    assert lines[4].startswith("QOD3  REST data  ")
    assert "✓" in lines[1]


def test_closed_door_other_than_rest_says_off(monkeypatch):
    st = _station(rest_open=True)
    doors = (Door(0, "MCP", False, "x"),) + st.doors[1:]
    monkeypatch.setattr(morse, "listen", lambda url: Station(BASE, doors))
    out = io.StringIO()
    run(Signal(None, None), out)
    assert out.getvalue().splitlines()[1].endswith("off")


def test_duck_only_on_tty(station):
    plain, tty = io.StringIO(), Tty()
    run(Signal(None, None), plain, lambda s: None)
    run(Signal(None, None), tty, lambda s: None)
    duck = tty.getvalue().removesuffix(plain.getvalue())
    assert tty.getvalue().endswith(plain.getvalue())
    assert 1 <= len(duck.splitlines()) <= 6


def test_marks_fall_back_to_ascii_on_cp1252(station):
    out = Cp1252()
    run(Signal(None, None), out)
    text = out.getvalue()
    assert "✓" not in text and "✗" not in text
    assert "+" in text and "x" in text
    text.encode("cp1252")


def test_door_detail_open(station):
    out = io.StringIO()
    assert run(Signal(None, "2"), out) == 0
    text = out.getvalue()
    assert text.splitlines()[0] == "QOD2  Quack  quack:localhost:9494"
    assert "ATTACH 'quack:" in text
    assert "\n    ATTACH 'quack:" in text


def test_door_detail_closed(station):
    out = io.StringIO()
    assert run(Signal(None, "3"), out) == 0
    assert out.getvalue() == (
        "QOD3 REST data: off on this station. It opens with QOD_DATA_EDGE_ENABLED=true.\n"
    )


def test_door_detail_closed_other(monkeypatch):
    doors = (Door(0, "MCP", False, "x"),) + _station().doors[1:]
    monkeypatch.setattr(morse, "listen", lambda url: Station(BASE, doors))
    out = io.StringIO()
    assert run(Signal(None, "0"), out) == 0
    assert out.getvalue() == "QOD0 MCP: off on this station.\n"


def test_unassigned_door_answers_without_network(monkeypatch):
    _no_listen(monkeypatch)
    out = io.StringIO()
    assert run(Signal(None, "6"), out) == 0
    assert out.getvalue() == "QOD6? Japanese? This station speaks QOD0 to QOD4 only.\n"


@pytest.mark.parametrize("door", ["x", "12", "-1", ""])
def test_garbage_door(monkeypatch, door):
    _no_listen(monkeypatch)
    out = io.StringIO()
    assert run(Signal(None, door), out) == 2
    assert out.getvalue() == "QOD? Only 0 to 9 on this frequency.\n"


def test_profile_is_honoured(monkeypatch):
    save_profile("prod", {"manager_url": "http://prod.example:1234"})
    seen = []
    monkeypatch.setattr(morse, "listen", lambda url: seen.append(url))
    run(Signal("prod", None), io.StringIO())
    monkeypatch.setenv("QOD_PROFILE", "prod")
    run(Signal(None, None), io.StringIO())
    assert seen == ["http://prod.example:1234"] * 2


def test_sticky_default_profile_is_used(monkeypatch):
    from qod_cli.config import set_default_profile

    save_profile("other", {"manager_url": "http://other.example:1"})
    set_default_profile("other")
    seen = []
    monkeypatch.setattr(morse, "listen", lambda url: seen.append(url))
    run(Signal(None, None), io.StringIO())
    assert seen == ["http://other.example:1"]


def test_no_secret_in_any_output(monkeypatch, station):
    monkeypatch.setenv("QOD_TOKEN", "qod_pat_SECRET")
    monkeypatch.setenv("QOD_PASSWORD", "hunter2")
    for door in [None, *"0123456789"]:
        out = Tty()
        run(Signal(None, door), out, lambda s: None)
        assert "qod_pat_SECRET" not in out.getvalue()
        assert "hunter2" not in out.getvalue()


def test_main_routes_the_signal(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["qod", "--.-", "---", "-.."])
    monkeypatch.setattr(morse, "run", lambda signal: 7)
    monkeypatch.setattr(main_mod, "app", lambda: pytest.fail("app must not run"))
    with pytest.raises(SystemExit) as exc:
        main_mod.main()
    assert exc.value.code == 7


def test_main_leaves_other_commands_to_typer(monkeypatch):
    called = []
    monkeypatch.setattr(sys, "argv", ["qod", "--version"])
    monkeypatch.setattr(morse, "run", lambda signal: pytest.fail("run must not be called"))
    monkeypatch.setattr(main_mod, "app", lambda: called.append(True))
    main_mod.main()
    assert called == [True]
