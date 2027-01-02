"""`qod export ...` and `qod tenant export-destination ...`: what each sends, how `--wait` ends, what
a person reads, and that a destination's secret is taken from stdin or a prompt and shown nowhere."""

import json
import re
from pathlib import Path

import httpx
import pytest
import respx

from qod_cli.main import app

BASE = "http://localhost:20900"
ID = "exp-" + "a" * 32
LOCATION = "s3://exports/finance/alice/2026-12-27-" + ID + ".csv"
SECRET = "s3cr3t-export-key"
SIGN_IN_PAGE = "<html><title>Sign in</title></html>"
NOT_SAID = (
    "the manager did not say whether the export started: see `qod export list` before you start it again"
)
START = ["export", "start", "acme_sales", "SELECT 1", "--destination", "finance"]
ADD = [
    "tenant", "export-destination", "add", "acme", "finance", "s3://exports/finance/",
    "--access-key-id", "AKIAEXAMPLE",
]
UPDATE = ["tenant", "export-destination", "update", "acme", "finance"]
REMOVE = ["tenant", "export-destination", "remove", "acme", "finance"]


def _job(status: str = "running", **extra) -> dict:
    job = {
        "id": ID,
        "tenant": "acme",
        "user": "alice",
        "destination": "finance",
        "database": "acme_sales",
        "pool": "bi",
        "sql": "SELECT 1",
        "sqlTruncated": False,
        "format": "csv",
        "spreadsheet": False,
        "status": status,
        "tries": 1,
        "location": LOCATION,
        "rows": None,
        "bytes": None,
        "errorCode": None,
        "error": None,
        "createdAt": "2026-12-27T10:11:12.345Z",
        "finishedAt": None,
    }
    return {"job": {**job, **extra}}


def _destination(**extra) -> dict:
    return {
        "tenant": "acme",
        "name": "finance",
        "location": "s3://exports/finance/",
        "endpoint": None,
        "region": "eu-west-1",
        "urlStyle": None,
        "maxBytes": None,
        "linkSeconds": 900,
        "signedInLinks": False,
        "accessKeyId": "AKIAEXAMPLE",
        "secretSet": True,
        "createdAt": "2026-12-27T10:11:12.345Z",
        "updatedAt": "2026-12-27T10:11:12.345Z",
        "createdBy": "root",
        **extra,
    }


def _ok(answer: dict) -> httpx.Response:
    return httpx.Response(200, json=answer)


def _refused(status: int, code: str, message: str = "refused") -> httpx.Response:
    return httpx.Response(status, json={"error": code, "message": message})


def _route(path: str, *answers):
    route = respx.post(f"{BASE}{path}")
    if len(answers) == 1 and isinstance(answers[0], httpx.Response):
        return route.mock(return_value=answers[0])
    return route.mock(side_effect=list(answers) if len(answers) > 1 else answers[0])


def _sent(route) -> dict:
    return json.loads(route.calls.last.request.content)


def _said(result) -> list[str]:
    """What the command wrote on stderr: the CLI names the profile it read there first."""
    return [line for line in result.stderr.splitlines() if not line.startswith("qod: profile ")]


class Clock:
    """The command's `time`: a sleep takes no time and moves the clock."""

    def __init__(self):
        self.now = 1000.0
        self.slept = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


@pytest.fixture
def clock(monkeypatch):
    clock = Clock()
    monkeypatch.setattr("qod_cli.commands.export.time", clock)
    return clock


# ---- start ----


@respx.mock
def test_start_sends_the_statement_and_its_destination(runner):
    route = _route("/api/export/start", _ok(_job()))
    result = runner.invoke(app, [*START, "--format", "parquet"])
    assert result.exit_code == 0, result.output
    assert _sent(route) == {
        "database": "acme_sales",
        "sql": "SELECT 1",
        "destination": "finance",
        "format": "parquet",
        "spreadsheet": False,
    }
    assert ID in result.stdout


@respx.mock
def test_start_sends_the_pool_and_the_spreadsheet_flag_when_given(runner):
    route = _route("/api/export/start", _ok(_job()))
    result = runner.invoke(app, [*START, "--pool", "bi", "--spreadsheet"])
    assert result.exit_code == 0, result.output
    assert _sent(route) == {
        "database": "acme_sales",
        "sql": "SELECT 1",
        "destination": "finance",
        "format": "csv",
        "spreadsheet": True,
        "pool": "bi",
    }


@respx.mock
def test_start_reads_the_statement_from_a_file(runner, tmp_path):
    sql = tmp_path / "q.sql"
    # The byte order mark some editors write is no part of the statement.
    sql.write_bytes("\ufeffSELECT 'é'\n".encode())
    route = _route("/api/export/start", _ok(_job()))
    result = runner.invoke(app, ["export", "start", "acme_sales", "--file", str(sql), "--destination", "d"])
    assert result.exit_code == 0, result.output
    assert _sent(route)["sql"] == "SELECT 'é'"


@respx.mock
def test_start_refuses_a_bad_statement_before_any_request(runner, tmp_path):
    route = _route("/api/export/start", _ok(_job()))
    good, blank, latin = tmp_path / "good.sql", tmp_path / "blank.sql", tmp_path / "latin.sql"
    good.write_text("SELECT 2")
    blank.write_text(" \n\t\n")
    latin.write_bytes("SELECT 'é'".encode("latin-1"))
    to = ["--destination", "d"]
    for argv, said in [
        (["SELECT 1", "--file", str(good)], "once"),
        ([], "once"),
        (["  \n "], "blank"),
        (["--file", str(blank)], "blank"),
        (["--file", str(latin)], "UTF-8"),
        (["--file", str(tmp_path / "none.sql")], "does not exist"),
        (["--file", str(tmp_path)], "is a directory"),
    ]:
        result = runner.invoke(app, ["export", "start", "acme_sales", *argv, *to])
        assert result.exit_code == 2, (argv, result.output)
        # The usage error's box wraps its text.
        assert said in " ".join(result.stderr.replace("│", " ").split()), (argv, result.output)
    assert not route.called


@respx.mock
def test_start_refused_by_the_manager_says_why_and_nothing_else(runner):
    refusals = [
        (400, "select_required"),
        (409, "export_running"),
        (429, "too_many_exports"),
        (503, "manager_stopping"),
    ]
    for status, code in refusals:
        route = _route("/api/export/start", _refused(status, code, "the reason"))
        result = runner.invoke(app, START)
        assert result.exit_code == 1, result.output
        assert result.stdout == ""
        assert _said(result) == [f"error: {status} {code}: the reason"]
        assert route.call_count == 1
        route.reset()


@pytest.mark.parametrize(
    "lost",
    [
        httpx.ReadTimeout("timed out"),
        httpx.RemoteProtocolError("server disconnected"),
        httpx.Response(502, text="bad gateway"),
        httpx.Response(503, text="no healthy upstream"),
        httpx.Response(500, json={"error": "internal", "message": "x"}),
        # The manager's own: the write's commit may have landed all the same.
        httpx.Response(503, json={"error": "store_unavailable", "message": "x"}),
        httpx.Response(200, text=SIGN_IN_PAGE),
        httpx.Response(200, json=["not an answer of the manager's"]),
        httpx.Response(200),
    ],
    ids=[
        "read timeout",
        "disconnected",
        "proxy 502",
        "proxy 503",
        "500",
        "store unavailable",
        "sign-in page",
        "a list",
        "empty",
    ],
)
@respx.mock
def test_start_whose_answer_is_lost_is_not_sent_again(runner, lost):
    route = _route("/api/export/start", lost)
    result = runner.invoke(app, [*START, "--wait"])
    assert result.exit_code == 1, result.output
    assert route.call_count == 1
    assert result.stdout == ""
    assert _said(result)[-1] == NOT_SAID


@respx.mock
def test_start_that_reached_no_manager_does_not_say_that_it_may_have_started(runner):
    route = _route("/api/export/start", httpx.ConnectError("connection refused"))
    result = runner.invoke(app, START)
    assert result.exit_code == 1, result.output
    assert route.call_count == 1
    assert "connection_error" in result.stderr and NOT_SAID not in result.stderr


@respx.mock
def test_start_interrupted_before_its_answer_says_that_it_may_have_started(runner):
    sent = []

    def interrupted(request):
        sent.append(request)
        raise KeyboardInterrupt

    _route("/api/export/start", interrupted)
    result = runner.invoke(app, START)
    assert result.exit_code == 130, result.output
    assert len(sent) == 1
    assert _said(result)[-1] == NOT_SAID


# ---- start --wait ----


@respx.mock
def test_wait_ends_with_0_for_a_succeeded_export_alone(runner, clock):
    for status, code in [("succeeded", 0), ("failed", 1), ("cancelled", 1), ("killed", 1)]:
        _route("/api/export/start", _ok(_job()))
        get = _route("/api/export/get", _ok(_job()), _ok(_job(status)))
        result = runner.invoke(app, [*START, "--wait"])
        assert result.exit_code == code, (status, result.output)
        assert get.call_count == 2
        assert _sent(get) == {"id": ID}
        assert status in result.stdout
        get.reset()


@respx.mock
def test_wait_shows_why_an_export_failed(runner, clock):
    _route("/api/export/start", _ok(_job()))
    _route("/api/export/get", _ok(_job("failed", errorCode="too_large", error="the file would pass 5 bytes")))
    result = runner.invoke(app, [*START, "--wait"])
    assert result.exit_code == 1, result.output
    assert "too_large" in result.stdout and "the file would pass 5 bytes" in result.stdout
    assert "may be at" not in result.stderr


@respx.mock
def test_wait_says_the_id_before_the_first_poll(runner, clock, monkeypatch):
    said = []
    monkeypatch.setattr("typer.echo", lambda text="", err=False, **_: said.append(text) if err else None)

    def get(_request):
        assert any(ID in line for line in said)
        return _ok(_job("succeeded"))

    _route("/api/export/start", _ok(_job()))
    route = _route("/api/export/get", get)
    result = runner.invoke(app, [*START, "--wait"])
    assert result.exit_code == 0, result.exception
    assert route.called


@respx.mock
def test_wait_prints_one_document_under_json(runner, clock):
    _route("/api/export/start", _ok(_job()))
    ended = _job("succeeded", rows=1, bytes=9)
    _route("/api/export/get", _ok(_job()), httpx.ConnectError("refused"), _ok(ended))
    result = runner.invoke(app, ["--json", *START, "--wait"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == ended
    assert ID in result.stderr


@respx.mock
def test_wait_reads_again_after_a_lost_connection_and_a_503(runner, clock):
    _route("/api/export/start", _ok(_job()))
    get = _route(
        "/api/export/get",
        httpx.ConnectError("refused"),
        httpx.ReadTimeout("timed out"),
        _refused(503, "store_unavailable"),
        httpx.Response(502, text="bad gateway"),
        httpx.Response(200, text=SIGN_IN_PAGE),
        _ok(_job()),
        _refused(503, "auth_unavailable"),
        _ok(_job("succeeded")),
    )
    result = runner.invoke(app, [*START, "--wait"])
    assert result.exit_code == 0, result.output
    assert get.call_count == 8
    # Said once per run of failures, never at each poll.
    assert result.stderr.count("trying again") == 2


@respx.mock
def test_waits_warning_moves_nothing_on_the_terminal(runner, clock):
    _route("/api/export/start", _ok(_job()))
    hostile = "\x1b]0;title\x07\r\x9b2J"
    _route("/api/export/get", _refused(503, "busy", f"no {hostile}"), _ok(_job("succeeded")))
    result = runner.invoke(app, [*START, "--wait"])
    assert result.exit_code == 0, result.output
    assert not any(c in result.stderr for c in "\x1b\x07\r\x9b")
    assert r"(503 busy: no \x1b]0;title\x07\x0d\x9b2J); trying again" in result.stderr


@pytest.mark.parametrize("status,code", [(401, "unauthorized"), (403, "tenant_forbidden")])
@respx.mock
def test_wait_ends_when_the_export_can_no_longer_be_read(runner, clock, status, code):
    start = _route("/api/export/start", _ok(_job()))
    get = _route("/api/export/get", _refused(status, code))
    result = runner.invoke(app, ["--json", *START, "--wait"])
    assert result.exit_code == 1, result.output
    assert start.call_count == 1 and get.call_count == 1
    assert f"{status} {code}" in result.stderr
    assert "may still be running" in result.stderr and f"qod export get {ID}" in result.stderr
    assert json.loads(result.stdout) == _job()


@respx.mock
def test_wait_on_an_export_no_longer_there_points_to_the_list(runner, clock):
    _route("/api/export/start", _ok(_job()))
    get = _route("/api/export/get", _refused(404, "export_not_found"))
    result = runner.invoke(app, ["--json", *START, "--wait"])
    assert result.exit_code == 1, result.output
    assert get.call_count == 1
    # `qod export get` would answer the same 404.
    assert "`qod export list`" in _said(result)[-1] and "qod export get" not in result.stderr
    assert json.loads(result.stdout) == _job()


@respx.mock
def test_wait_past_its_time_says_the_export_still_runs(runner, clock):
    _route("/api/export/start", _ok(_job()))
    get = _route("/api/export/get", _ok(_job()))
    result = runner.invoke(app, ["--json", *START, "--wait", "--wait-timeout", "5"])
    assert result.exit_code == 1, result.output
    assert "still running after 5 s" in result.stderr
    assert f"qod export get {ID}" in result.stderr and f"qod export cancel {ID}" in result.stderr
    assert json.loads(result.stdout) == _job()
    # Read one last time as the time ends, and no later.
    assert get.call_count == 3 and sum(clock.slept) == 5


@respx.mock
def test_wait_past_its_time_with_no_manager_does_not_claim_that_the_export_runs(runner, clock):
    _route("/api/export/start", _ok(_job()))
    _route("/api/export/get", httpx.ConnectError("refused"))
    result = runner.invoke(app, [*START, "--wait", "--wait-timeout", "5"])
    assert result.exit_code == 1, result.output
    assert "running when last read" in result.stderr and "still running" not in result.stderr
    assert f"qod export get {ID}" in result.stderr


@respx.mock
def test_wait_never_lets_one_read_outlast_its_time(runner, clock):
    _route("/api/export/start", _ok(_job()))
    get = _route("/api/export/get", _ok(_job()))
    runner.invoke(app, [*START, "--wait", "--wait-timeout", "5"])
    bounds = [call.request.extensions["timeout"]["read"] for call in get.calls]
    assert bounds == [3, 1, 1]


@respx.mock
def test_wait_interrupted_says_the_export_goes_on(runner, clock, monkeypatch):
    def interrupted(_seconds):
        raise KeyboardInterrupt

    monkeypatch.setattr(clock, "sleep", interrupted)
    _route("/api/export/start", _ok(_job()))
    cancel = _route("/api/export/cancel", _ok(_job()))
    result = runner.invoke(app, ["--json", *START, "--wait"])
    assert result.exit_code == 130, result.output
    assert "goes on" in result.stderr
    assert f"qod export get {ID}" in result.stderr and f"qod export cancel {ID}" in result.stderr
    assert json.loads(result.stdout) == _job()
    assert not cancel.called


@respx.mock
def test_start_leaves_out_the_statement_the_user_just_gave(runner, clock):
    long = _job(sql="SELECT 1 -- the statement")
    _route("/api/export/start", _ok(long))
    _route("/api/export/get", _ok(_job("succeeded", sql="SELECT 1 -- the statement")))
    for argv in (START, [*START, "--wait"]):
        result = runner.invoke(app, argv)
        assert result.exit_code == 0, result.output
        assert result.stdout.splitlines()[0].split() == ["id", ID]
        assert "the statement" not in result.stdout and "sql" not in result.stdout
    assert json.loads(runner.invoke(app, ["--json", *START]).stdout) == long
    assert "the statement" in runner.invoke(app, ["export", "get", ID]).stdout


# ---- get, cancel ----


@respx.mock
def test_an_export_whose_file_may_be_there_says_where(runner, clock):
    _route("/api/export/start", _ok(_job()))
    for code in ("publish_unknown", "replica_lost"):
        ended = _job("failed", errorCode=code, error="the outcome is unknown")
        _route("/api/export/get", _ok(ended))
        for argv in (["export", "get", ID], [*START, "--wait"], ["--json", "export", "get", ID]):
            result = runner.invoke(app, argv)
            assert f"the file may be at {LOCATION}" in result.stderr, (argv, result.output)
            assert "before exporting again" in result.stderr
        assert json.loads(result.stdout) == ended


@respx.mock
def test_get_prints_every_value_whole(runner):
    location = "s3://exports/" + "f" * 200 + "/x.csv"
    error = "the statement failed: " + "e" * 300
    _route(
        "/api/export/get",
        _ok(_job("failed", location=location, errorCode="refused", error=error, sql="SELECT a\nFROM t [/x]")),
    )
    result = runner.invoke(app, ["export", "get", ID])
    assert result.exit_code == 0, result.output
    lines = result.stdout.splitlines()
    assert f"id            {ID}" in lines
    assert f"location      {location}" in lines
    assert f"error         {error}" in lines
    # A statement of several lines stays under its name.
    at = lines.index("sql           SELECT a")
    assert lines[at + 1] == "              FROM t [/x]"
    # What a running or failed export does not have yet takes no line.
    assert not any(line.startswith(("rows", "bytes", "finishedAt")) for line in lines)


@respx.mock
def test_another_users_text_moves_nothing_on_an_admins_terminal(runner):
    hostile = "\x1b]0;title\x07\r\x9b2J"
    theirs = _job("failed", user="al" + hostile, sql="SELECT" + hostile, errorCode="refused", error="no" + hostile)
    _route("/api/export/get", _ok(theirs))
    _route("/api/export/list", _ok({"enabled": True, "exports": [theirs["job"]]}))
    for argv, shown in ((["export", "get", ID], 3), (["export", "list", "--tenant", "acme"], 1)):
        result = runner.invoke(app, argv)
        assert result.exit_code == 0, result.output
        assert not any(c in result.stdout for c in "\x1b\x07\r\x9b")
        assert result.stdout.count(r"\x1b]0;title\x07\x0d\x9b2J") == shown
    assert json.loads(runner.invoke(app, ["--json", "export", "get", ID]).stdout) == theirs


@respx.mock
def test_a_refusal_that_quotes_another_users_text_moves_nothing_on_the_terminal(runner):
    hostile = "\x1b]0;title\x07\r\x9b2J\u202e"
    fix = {"where": "manager", "command": "do" + hostile}
    refused = httpx.Response(
        409, json={"error": "refused", "message": f"no {hostile}\nand why", "actions": [fix]}
    )
    _route("/api/export/get", refused)
    result = runner.invoke(app, ["export", "get", ID])
    assert result.exit_code == 1
    shown = r"\x1b]0;title\x07\x0d\x9b2J\u202e"
    # A message of several lines keeps them.
    assert _said(result) == [
        f"error: 409 refused: no {shown}",
        "and why",
        "to fix:",
        f"  on the manager:  do{shown}",
    ]


@respx.mock
def test_cancel_shows_the_export_as_it_stands(runner):
    route = _route("/api/export/cancel", _ok(_job()))
    result = runner.invoke(app, ["export", "cancel", ID])
    assert result.exit_code == 0, result.output
    assert _sent(route) == {"id": ID}
    assert f"id            {ID}" in result.stdout.splitlines()


# ---- list ----


def _listed(**extra) -> dict:
    return {**_job("failed", errorCode="refused", sql="SELECT " + "x" * 493, sqlTruncated=True)["job"], **extra}


@respx.mock
def test_list_is_a_table_a_person_can_scan(runner):
    ended = _job("succeeded", rows=123456789, bytes=536870912)["job"]
    _route("/api/export/list", _ok({"enabled": True, "exports": [_listed(), ended]}))
    result = runner.invoke(app, ["export", "list"])
    assert result.exit_code == 0, result.output
    lines = [line.split() for line in result.stdout.splitlines()]
    assert lines == [
        ["id", "status", "destination", "format", "rows", "bytes", "createdAt", "errorCode"],
        [ID, "failed", "finance", "csv", "2026-12-27T10:11:12.345Z", "refused"],
        [ID, "succeeded", "finance", "csv", "123456789", "536870912", "2026-12-27T10:11:12.345Z"],
    ]
    assert _said(result) == []


@respx.mock
def test_list_of_a_tenant_names_who_exported(runner):
    _route("/api/export/list", _ok({"enabled": True, "exports": [_listed()]}))
    result = runner.invoke(app, ["export", "list", "--tenant", "acme"])
    assert result.exit_code == 0, result.output
    head, row = (line.split() for line in result.stdout.splitlines())
    assert "user" in head and "alice" in row


@respx.mock
def test_list_says_that_exports_are_off(runner):
    _route("/api/export/list", _ok({"enabled": False, "exports": []}))
    result = runner.invoke(app, ["export", "list"])
    assert result.exit_code == 0, result.output
    assert result.stdout == ""
    (line,) = _said(result)
    assert "exports are off" in line


@respx.mock
def test_json_is_the_managers_answer_untouched(runner):
    link = {"url": "https://exports.example/x?sig=" + "z" * 600, "expiresAt": "2026-12-27T10:26:12Z"}
    for argv, path, answer in [
        (["export", "get", ID], "/api/export/get", _job("succeeded")),
        (["export", "list"], "/api/export/list", {"enabled": False, "exports": [_listed()]}),
        (["export", "link", ID], "/api/export/link", link),
        (["export", "destinations"], "/api/export/destinations", {"destinations": [_destination()]}),
        ([*UPDATE, "--link-seconds", "0"], "/api/tenant/export-destination/update", _destination()),
    ]:
        _route(path, _ok(answer))
        result = runner.invoke(app, ["--json", *argv])
        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout) == answer
        assert _said(result) == []


# ---- link ----


@respx.mock
def test_link_prints_the_url_whole_on_a_line_of_its_own(runner):
    url = "https://exports.s3.amazonaws.com/x.csv?X-Amz-Signature=" + "0123456789" * 60
    _route("/api/export/link", _ok({"url": url, "expiresAt": "2026-12-27T10:26:12Z", "signIn": False}))
    result = runner.invoke(app, ["export", "link", ID])
    assert result.exit_code == 0, result.output
    assert result.stdout == url + "\n"
    assert "2026-12-27T10:26:12Z" in result.stderr and url not in result.stderr
    assert "anyone holding this link" in result.stderr


@respx.mock
def test_link_says_who_can_open_one_that_needs_a_sign_in(runner):
    url = f"https://qod.example.com/ui/exports/{ID}?tenant=acme"
    _route("/api/export/link", _ok({"url": url, "expiresAt": "2027-01-26T10:11:12Z", "signIn": True}))
    result = runner.invoke(app, ["export", "link", ID])
    assert result.exit_code == 0, result.output
    assert result.stdout == url + "\n"
    assert "for you alone, signed in, until 2027-01-26T10:11:12Z" in result.stderr
    assert f"qod export download {ID}" in result.stderr
    assert "anyone" not in result.stderr


# ---- download ----

STORE = "https://exports.s3.amazonaws.com/finance/x.csv"
SIGNED = STORE + "?X-Amz-Signature=0a1b2c"
CONTENT = b"x\r\n1\r\n"
NAME = LOCATION.rsplit("/", 1)[-1]


@pytest.fixture
def folder(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("QOD_TOKEN", "qod_pat_alice")
    return tmp_path


def _succeeded(size: int = len(CONTENT)):
    """The export's row, and the route that opens its file."""
    _route("/api/export/get", _ok(_job("succeeded", bytes=size, rows=1)))
    return _route("/api/export/open", _ok({"url": SIGNED, "expiresAt": "2026-12-27T10:12:12Z"}))


def _names(folder) -> list[str]:
    return sorted(path.name for path in folder.iterdir())


@respx.mock
def test_download_saves_the_file_under_its_own_name(runner, folder):
    opened = _succeeded()
    store = respx.get(STORE).mock(return_value=httpx.Response(200, content=CONTENT))
    result = runner.invoke(app, ["export", "download", ID])
    assert result.exit_code == 0, result.output
    assert result.stdout == NAME + "\n"
    assert (folder / NAME).read_bytes() == CONTENT
    assert _names(folder) == [NAME]
    assert _sent(opened) == {"id": ID}
    assert opened.calls.last.request.headers["X-API-Key"] == "qod_pat_alice"
    request = store.calls.last.request
    assert str(request.url) == SIGNED
    # The store learns nothing of the user's credential.
    assert "x-api-key" not in request.headers and "qod_pat_alice" not in str(request.headers)
    assert "X-Amz-Signature" not in result.output


@respx.mock
def test_download_leaves_an_existing_file_alone_unless_out_names_it(runner, folder):
    opened = _succeeded()
    respx.get(STORE).mock(return_value=httpx.Response(200, content=CONTENT))
    (folder / NAME).write_bytes(b"mine")
    result = runner.invoke(app, ["export", "download", ID])
    assert result.exit_code == 1, result.output
    assert f"{NAME} exists already" in result.stderr and "--out" in result.stderr
    assert (folder / NAME).read_bytes() == b"mine"
    assert not opened.called

    result = runner.invoke(app, ["--json", "export", "download", ID, "--out", NAME])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"id": ID, "file": NAME, "bytes": len(CONTENT)}
    assert (folder / NAME).read_bytes() == CONTENT
    assert _names(folder) == [NAME]


class _Cut(httpx.SyncByteStream):
    """The first bytes of the file, then `error`."""

    def __init__(self, error: BaseException):
        self.error = error

    def __iter__(self):
        yield CONTENT[:2]
        raise self.error


@respx.mock
def test_download_that_stops_half_way_leaves_the_folder_as_it_was(runner, folder):
    (folder / "out.csv").write_bytes(b"mine")
    for answer, said, code in [
        (httpx.Response(403, text=f"<Error>{SIGNED}</Error>"), "HTTP 403", 1),
        (httpx.Response(200, content=CONTENT[:2]), f"sent 2 bytes of {len(CONTENT)}", 1),
        (httpx.Response(200, stream=_Cut(httpx.ReadError(f"lost {SIGNED}"))), "ReadError", 1),
        (httpx.Response(200, stream=_Cut(KeyboardInterrupt())), "nothing was saved", 130),
        (httpx.ConnectError(f"no route to {SIGNED}"), "ConnectError", 1),
    ]:
        _succeeded()
        store = respx.get(STORE)
        if isinstance(answer, httpx.Response):
            store.mock(return_value=answer)
        else:
            store.mock(side_effect=answer)
        for mode in ([], ["--json"]):
            result = runner.invoke(app, [*mode, "export", "download", ID, "--out", "out.csv"])
            assert result.exit_code == code, (said, result.output)
            assert said in result.stderr, result.output
            assert result.stdout == "" and "X-Amz-Signature" not in result.output
            assert (folder / "out.csv").read_bytes() == b"mine"
            assert _names(folder) == ["out.csv"]


@respx.mock
def test_download_of_an_export_without_a_file_says_why(runner, folder):
    opened = _succeeded()
    for job, said in [
        (_job("running"), "is running: only an export that succeeded has a file"),
        (_job("failed", errorCode="too_large", error="past 1 MiB"), "is failed (too_large: past 1 MiB)"),
    ]:
        _route("/api/export/get", _ok(job))
        result = runner.invoke(app, ["export", "download", ID])
        assert result.exit_code == 1, result.output
        assert said in result.stderr
    assert not opened.called
    # The manager's own refusals, as they come.
    _succeeded()
    for status, code in [(403, "owner_only"), (409, "links_off"), (409, "file_gone")]:
        _route("/api/export/open", _refused(status, code, "why it is refused"))
        result = runner.invoke(app, ["export", "download", ID])
        assert result.exit_code == 1, result.output
        assert code in result.stderr and "why it is refused" in result.stderr
    assert _names(folder) == []


@respx.mock
def test_download_to_a_folder_that_is_not_there_asks_for_no_link(runner, folder):
    opened = _succeeded()
    (folder / "mine").write_bytes(b"mine")
    for out in ("gone/x.csv", "mine/x.csv"):
        result = runner.invoke(app, ["export", "download", ID, "--out", out])
        assert result.exit_code == 1, result.output
        # The reason alone, with no traceback after it.
        assert isinstance(result.exception, SystemExit), result.exception
        assert f"cannot write {out}" in result.stderr.replace("\\", "/")
    assert not opened.called
    assert _names(folder) == ["mine"]


class _Meanwhile(httpx.SyncByteStream):
    """The file, with `run` between its first bytes and the rest."""

    def __init__(self, run):
        self.run = run

    def __iter__(self):
        yield CONTENT[:2]
        self.run()
        yield CONTENT[2:]


@respx.mock
def test_two_downloads_to_one_file_at_once_leave_one_of_them_whole(runner, folder):
    other = b"y\r\n" + b"2\r\n" * 9
    ended = []

    def second():
        _succeeded(len(other))
        respx.get(STORE).mock(return_value=httpx.Response(200, content=other))
        ended.append(runner.invoke(app, ["export", "download", ID, "--out", "latest.csv"]))
        assert (folder / "latest.csv").read_bytes() == other

    _succeeded()
    respx.get(STORE).mock(return_value=httpx.Response(200, stream=_Meanwhile(second)))
    ended.append(runner.invoke(app, ["export", "download", ID, "--out", "latest.csv"]))
    assert [result.exit_code for result in ended] == [0, 0], [result.output for result in ended]
    # The last to end is the one that stays.
    assert (folder / "latest.csv").read_bytes() == CONTENT
    assert _names(folder) == ["latest.csv"]


@respx.mock
def test_download_touches_no_file_but_its_own(runner, folder, monkeypatch):
    opened = _succeeded()
    respx.get(STORE).mock(return_value=httpx.Response(200, content=CONTENT))
    monkeypatch.setattr("qod_cli.commands.export.token_hex", lambda _: "0a1b2c3d")
    (folder / "x.csv.partial").write_bytes(b"mine")
    # The name this run picks, held by another.
    taken = folder / "x.csv.0a1b2c3d.partial"
    taken.write_bytes(b"theirs")
    result = runner.invoke(app, ["export", "download", ID, "--out", "x.csv"])
    assert result.exit_code == 1, result.output
    assert "cannot write x.csv: File exists" in result.stderr
    assert taken.read_bytes() == b"theirs" and not opened.called

    taken.unlink()
    result = runner.invoke(app, ["export", "download", ID, "--out", "x.csv"])
    assert result.exit_code == 0, result.output
    assert (folder / "x.csv").read_bytes() == CONTENT
    assert (folder / "x.csv.partial").read_bytes() == b"mine"
    assert _names(folder) == ["x.csv", "x.csv.partial"]


@respx.mock
def test_download_names_the_partial_file_it_cannot_remove(runner, folder, monkeypatch):
    def held(path, missing_ok=False):
        raise PermissionError(13, "held by another program", str(path))

    monkeypatch.setattr(Path, "unlink", held)
    left_before = set()
    for answer, said, code in [
        (httpx.Response(403, text=f"<Error>{SIGNED}</Error>"), "HTTP 403: nothing was saved", 1),
        (httpx.Response(200, stream=_Cut(KeyboardInterrupt())), "stopped: nothing was saved", 130),
    ]:
        _succeeded()
        respx.get(STORE).mock(return_value=answer)
        result = runner.invoke(app, ["export", "download", ID, "--out", "x.csv"])
        assert result.exit_code == code, result.output
        first, second = result.stderr.splitlines()[-2:]
        assert said in first
        [left] = set(_names(folder)) - left_before
        left_before.add(left)
        assert re.fullmatch(r"x\.csv\.[0-9a-f]{8}\.partial", left)
        assert second == f"{left} is still there, remove it: held by another program"
        assert result.stdout == "" and "X-Amz-Signature" not in result.output


@respx.mock
def test_download_refuses_an_out_that_names_no_file_before_any_request(runner, folder):
    _succeeded()
    # What a script sends for a variable that is not set, then two folders.
    for out in ("", ".", ".."):
        result = runner.invoke(app, ["export", "download", ID, "--out", out])
        assert result.exit_code == 2, (out, result.output)
        assert "--out" in result.stderr
    assert not respx.calls
    assert _names(folder) == []


# ---- destinations ----


@respx.mock
def test_destinations_shows_the_names_to_export_to_whole(runner):
    location = "s3://exports-of-the-finance-department/" + "f" * 60 + "/"
    mine = _destination(location=location, accessKeyId=None, createdBy=None, maxBytes=1000)
    _route("/api/export/destinations", _ok({"destinations": [mine]}))
    result = runner.invoke(app, ["export", "destinations"])
    assert result.exit_code == 0, result.output
    assert [line.split() for line in result.stdout.splitlines()] == [
        ["name", "location", "maxBytes", "linkSeconds", "signedInLinks"],
        ["finance", location, "1000", "900", "False"],
    ]


@respx.mock
def test_destination_list_shows_an_admin_each_name_whole(runner):
    _route("/api/tenant/export-destination/list", _ok({"destinations": [_destination()]}))
    result = runner.invoke(app, ["tenant", "export-destination", "list", "acme"])
    assert result.exit_code == 0, result.output
    head, row = (line.split() for line in result.stdout.splitlines())
    assert head[:3] == ["name", "location", "accessKeyId"]
    assert row[:3] == ["finance", "s3://exports/finance/", "AKIAEXAMPLE"]


def _outlasts_the_store(route) -> bool:
    """The manager makes three calls on the store, each ended after 5 minutes: its answer is waited
    for past that, and not for ever."""
    read = route.calls.last.request.extensions["timeout"]["read"]
    return read is not None and 3 * 5 * 60 < read < 3600


@respx.mock
def test_destination_add_reads_the_secret_from_stdin(runner):
    route = _route("/api/tenant/export-destination/add", _ok(_destination()))
    result = runner.invoke(app, [*ADD, "--secret-stdin"], input=SECRET + "\n")
    assert result.exit_code == 0, result.output
    assert _sent(route) == {
        "tenant": "acme",
        "name": "finance",
        "location": "s3://exports/finance/",
        "accessKeyId": "AKIAEXAMPLE",
        "secretAccessKey": SECRET,
    }
    assert SECRET not in result.output
    assert _outlasts_the_store(route)


@respx.mock
def test_destination_add_sends_every_option_and_prompts_for_the_secret(runner):
    route = _route("/api/tenant/export-destination/add", _ok(_destination()))
    options = [
        "--region", "eu-west-1", "--endpoint", "http://127.0.0.1:9000", "--url-style", "path",
        "--max-bytes", "1000", "--link-seconds", "0", "--signed-in-links", "--secret-prompt",
    ]
    result = runner.invoke(app, [*ADD, *options], input=f"{SECRET}\n{SECRET}\n")
    assert result.exit_code == 0, result.output
    sent = _sent(route)
    assert sent["secretAccessKey"] == SECRET
    assert (sent["region"], sent["endpoint"], sent["urlStyle"]) == ("eu-west-1", "http://127.0.0.1:9000", "path")
    assert (sent["maxBytes"], sent["linkSeconds"], sent["signedInLinks"]) == (1000, 0, True)
    assert SECRET not in result.output


@respx.mock
def test_destination_add_gives_no_life_of_its_own_to_links_that_need_a_sign_in(runner):
    route = _route("/api/tenant/export-destination/add", _ok(_destination()))
    for flags, sent in [
        (["--signed-in-links"], (True, 0)),
        (["--no-signed-in-links"], (False, None)),
        # The manager's to refuse, and to say why.
        (["--signed-in-links", "--link-seconds", "60"], (True, 60)),
    ]:
        result = runner.invoke(app, [*ADD, *flags, "--secret-stdin"], input=SECRET + "\n")
        assert result.exit_code == 0, result.output
        body = _sent(route)
        assert (body["signedInLinks"], body.get("linkSeconds")) == sent


@respx.mock
def test_destination_add_needs_one_secret_source_and_no_blank(runner):
    route = _route("/api/tenant/export-destination/add", _ok(_destination()))
    for flags, typed, said in [
        ([], "", "exactly one of"),
        (["--secret-stdin", "--secret-prompt"], "x\nx\n", "exactly one of"),
        (["--secret-stdin"], " \n", "blank"),
    ]:
        result = runner.invoke(app, [*ADD, *flags], input=typed)
        assert result.exit_code == 2, (flags, result.output)
        assert said in result.stderr, (flags, result.output)
    assert not route.called


@respx.mock
def test_a_destinations_secret_is_in_no_output_of_a_refusal(runner):
    for path, argv in [("add", ADD), ("update", UPDATE)]:
        for answer in (
            _refused(400, "destination_unreachable", "the keys could not write under the folder: HTTP 403"),
            httpx.Response(502, text="bad gateway"),
            httpx.Response(200, text=SIGN_IN_PAGE),
            httpx.ReadTimeout("timed out"),
        ):
            for mode in ([], ["--json"]):
                route = _route(f"/api/tenant/export-destination/{path}", answer)
                result = runner.invoke(app, [*mode, *argv, "--secret-stdin"], input=SECRET + "\n")
                assert result.exit_code == 1, result.output
                assert _sent(route)["secretAccessKey"] == SECRET
                assert "error: " in result.stderr
                assert SECRET not in result.output
    # A secret given as a value is refused, and argv is what `ps` and the shell's history show.
    result = runner.invoke(app, [*ADD, "--secret-access-key", SECRET])
    assert result.exit_code == 2 and SECRET not in result.output


@respx.mock
def test_destination_update_sends_only_what_changes(runner):
    route = _route("/api/tenant/export-destination/update", _ok(_destination()))
    result = runner.invoke(app, [*UPDATE, "--link-seconds", "0"])
    assert result.exit_code == 0, result.output
    assert _sent(route) == {"tenant": "acme", "name": "finance", "linkSeconds": 0}
    assert "name           finance" in result.stdout.splitlines()


@respx.mock
def test_destination_update_turns_links_that_need_a_sign_in_on_and_off(runner):
    route = _route("/api/tenant/export-destination/update", _ok(_destination()))
    # Turned on, the life of the links goes to 0 with it: a manager that does not know the sign-in yet
    # then gives no links, in place of ones that anyone may use.
    for flags, sent in [
        (["--signed-in-links"], {"signedInLinks": True, "linkSeconds": 0}),
        (["--no-signed-in-links"], {"signedInLinks": False}),
        (["--signed-in-links", "--link-seconds", "60"], {"signedInLinks": True, "linkSeconds": 60}),
    ]:
        result = runner.invoke(app, [*UPDATE, *flags])
        assert result.exit_code == 0, result.output
        assert _sent(route) == {"tenant": "acme", "name": "finance", **sent}


@respx.mock
def test_destination_update_moves_the_keys_and_clears_what_is_empty(runner):
    route = _route("/api/tenant/export-destination/update", _ok(_destination()))
    options = [
        "--location", "s3://exports/new/", "--access-key-id", "AKIANEW", "--secret-stdin",
        "--region", "", "--endpoint", "", "--url-style", "", "--max-bytes", "0",
    ]
    result = runner.invoke(app, [*UPDATE, *options], input=SECRET + "\n")
    assert result.exit_code == 0, result.output
    assert _sent(route) == {
        "tenant": "acme",
        "name": "finance",
        "location": "s3://exports/new/",
        "accessKeyId": "AKIANEW",
        "secretAccessKey": SECRET,
        "region": "",
        "endpoint": "",
        "urlStyle": "",
        "maxBytes": 0,
    }
    assert _outlasts_the_store(route)


@respx.mock
def test_destination_update_with_nothing_to_change_is_a_usage_error(runner):
    route = _route("/api/tenant/export-destination/update", _ok(_destination()))
    result = runner.invoke(app, UPDATE)
    assert result.exit_code == 2, result.output
    assert "nothing to change" in result.stderr
    assert not route.called


@respx.mock
def test_destination_update_of_the_secret_alone_is_a_change(runner):
    route = _route("/api/tenant/export-destination/update", _ok(_destination()))
    result = runner.invoke(app, [*UPDATE, "--secret-stdin"], input=SECRET + "\n")
    assert result.exit_code == 0, result.output
    assert _sent(route) == {"tenant": "acme", "name": "finance", "secretAccessKey": SECRET}


@respx.mock
def test_destination_remove_waits_no_longer_than_any_command(runner):
    route = _route("/api/tenant/export-destination/remove", _ok(_destination()))
    result = runner.invoke(app, REMOVE)
    assert result.exit_code == 0, result.output
    assert route.calls.last.request.extensions["timeout"]["read"] == 30
    assert "name           finance" in result.stdout.splitlines()


WRITES = [("add", [*ADD, "--secret-stdin"]), ("update", [*UPDATE, "--secret-stdin"]), ("remove", REMOVE)]
MAY_BE_MADE = "the change may have been made: look with `qod tenant export-destination list acme`"


@pytest.mark.parametrize("path,argv", WRITES, ids=[path for path, _ in WRITES])
@respx.mock
def test_a_destination_write_without_an_answer_says_where_to_look(runner, path, argv):
    def interrupted(_request):
        raise KeyboardInterrupt

    for answer, code in [
        (httpx.ReadTimeout("timed out"), 1),
        (httpx.Response(502, text="bad gateway"), 1),
        (httpx.Response(200, text=SIGN_IN_PAGE), 1),
        (httpx.Response(200, json="not an answer of the manager's"), 1),
        (httpx.Response(500, json={"error": "internal", "message": "x"}), 1),
        (_refused(503, "store_unavailable"), 1),
        (interrupted, 130),
    ]:
        _route(f"/api/tenant/export-destination/{path}", answer)
        result = runner.invoke(app, argv, input=SECRET + "\n")
        assert result.exit_code == code, (answer, result.output)
        assert _said(result)[-1] == MAY_BE_MADE, (answer, result.output)
        assert result.stdout == ""
    for refusal in [
        _refused(400, "invalid_name"),
        _refused(404, "tenant_not_found"),
        _refused(503, "auth_unavailable"),
        httpx.ConnectError("refused"),
    ]:
        _route(f"/api/tenant/export-destination/{path}", refusal)
        result = runner.invoke(app, argv, input=SECRET + "\n")
        assert result.exit_code == 1, result.output
        assert MAY_BE_MADE not in result.stderr


# ---- help ----


def _help(runner, *argv) -> str:
    return " ".join(runner.invoke(app, [*argv, "--help"]).stdout.replace("│", " ").split())


def test_the_help_says_what_the_manager_does(runner):
    start = _help(runner, "export", "start")
    assert "<tenant>_<name>" in start
    assert "1 when it did not, or when the wait stopped before its end" in start
    cancel = _help(runner, "export", "cancel")
    assert "publishes nothing" in cancel and "ends succeeded, with its file" in cancel
    assert "qod export get" in _help(runner, "export", "list")
    assert "manager's own limits apply" in _help(runner, "tenant", "export-destination", "list")
    assert "one byte" in _help(runner, "tenant", "export-destination", "add")
    update = _help(runner, "tenant", "export-destination", "update")
    assert "After any change, exports running there publish nothing, unless already completing" in update
    remove = _help(runner, "tenant", "export-destination", "remove")
    assert "unless already completing" in remove and "without links" in remove
    # Whoever turns the setting on reads what it breaks.
    for verb in ("add", "update"):
        assert "move it to `qod export download` first" in _help(runner, "tenant", "export-destination", verb)
    assert "one that exists there is left alone" in _help(runner, "export", "download")
