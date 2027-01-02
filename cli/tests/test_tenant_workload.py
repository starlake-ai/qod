"""`qod tenant workload check`: the proof comes from stdin or is signed here, and is never printed."""

import json

import httpx
import pytest
import respx

from qod_cli.main import app

BASE = "http://localhost:20900"
ROUTE = f"{BASE}/api/tenant/workload/check"


@respx.mock
def test_check_reads_a_proof_from_stdin(runner):
    route = respx.post(ROUTE).mock(return_value=httpx.Response(200, json={"ok": True}))
    result = runner.invoke(app, ["--json", "tenant", "workload", "check", "acme"], input="qod_wi_v1_aws_abc\n")
    assert result.exit_code == 0, result.output
    assert json.loads(route.calls.last.request.content) == {"tenant": "acme", "proof": "qod_wi_v1_aws_abc"}
    assert "qod_wi_v1_aws_abc" not in result.output


@respx.mock
def test_check_signs_with_local_credentials(runner, monkeypatch):
    from qod_cli import workload

    seen = {}

    def sign(kind, *, audience, aws_region, token_file):
        assert token_file == ""
        seen.update(kind=kind, audience=audience, aws_region=aws_region)
        return "Bearer qod_wi_v1_aws_signed"

    monkeypatch.setattr(workload, "authorization", sign)
    route = respx.post(ROUTE).mock(return_value=httpx.Response(200, json={"ok": True}))
    result = runner.invoke(
        app,
        ["--json", "tenant", "workload", "check", "acme", "--workload", "aws", "--audience", "wh.example.com", "--region", "eu-west-3"],
    )
    assert result.exit_code == 0, result.output
    assert seen == {"kind": "aws", "audience": "wh.example.com", "aws_region": "eu-west-3"}
    assert json.loads(route.calls.last.request.content) == {"tenant": "acme", "proof": "Bearer qod_wi_v1_aws_signed"}
    assert "qod_wi_v1_aws_signed" not in result.output


@respx.mock
def test_check_signs_for_the_configured_audience_and_region(runner, monkeypatch):
    from qod_cli import workload

    seen = {}

    def sign(kind, *, audience, aws_region, token_file):
        assert token_file == ""
        seen.update(kind=kind, audience=audience, aws_region=aws_region)
        return "Bearer qod_wi_v1_aws_signed"

    monkeypatch.setattr(workload, "authorization", sign)
    monkeypatch.setenv("QOD_WORKLOAD_AUDIENCE", "configured.example.com")
    monkeypatch.setenv("QOD_WORKLOAD_AWS_REGION", "ap-south-1")
    respx.post(ROUTE).mock(return_value=httpx.Response(200, json={"ok": True}))
    result = runner.invoke(app, ["--json", "tenant", "workload", "check", "acme", "--workload", "aws"])
    assert result.exit_code == 0, result.output
    assert seen == {"kind": "aws", "audience": "configured.example.com", "aws_region": "ap-south-1"}


@respx.mock
def test_a_refused_proof_is_answered_without_it(runner):
    # The server's answer is printed as it is; the proof is never part of it nor of the CLI's text.
    answer = {"ok": False, "reason": "no_mapping", "explanation": "no mapping for this identity"}
    respx.post(ROUTE).mock(return_value=httpx.Response(200, json=answer))
    result = runner.invoke(app, ["--json", "tenant", "workload", "check", "acme"], input="qod_wi_v1_aws_abc\n")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == answer
    assert "qod_wi_v1_aws_abc" not in result.output


@respx.mock
def test_a_failing_signer_is_an_error_line_and_sends_nothing(runner, monkeypatch):
    from qod_cli import workload

    class ExpiredSso(Exception):
        """Stands for a botocore error (an expired SSO session), which is neither ValueError nor
        RuntimeError."""

    def sign(kind, *, audience, aws_region, token_file):
        assert token_file == ""
        raise ExpiredSso("the SSO session has expired")

    monkeypatch.setattr(workload, "authorization", sign)
    route = respx.post(ROUTE).mock(return_value=httpx.Response(200, json={"ok": True}))
    result = runner.invoke(
        app, ["tenant", "workload", "check", "acme", "--workload", "aws", "--audience", "a.example.com"]
    )
    assert result.exit_code == 1
    assert "error: the SSO session has expired" in result.output
    assert result.exception is None or isinstance(result.exception, SystemExit)
    assert not route.called


def test_check_without_a_proof_is_a_usage_error(runner):
    result = runner.invoke(app, ["tenant", "workload", "check", "acme"], input="")
    assert result.exit_code == 2
    assert "--workload" in result.output


@respx.mock
def test_check_does_not_wait_on_a_terminal(runner, monkeypatch):
    # With nothing piped and no --workload, reading the terminal would hang, and a proof typed
    # there is echoed on the screen: the command refuses instead. (Typer's runner takes only text
    # for stdin, so the terminal is the module's own test seam.)
    from qod_cli.commands import tenant_workload

    monkeypatch.setattr(tenant_workload, "_stdin_is_terminal", lambda: True)
    route = respx.post(ROUTE).mock(return_value=httpx.Response(200, json={"ok": True}))
    result = runner.invoke(app, ["tenant", "workload", "check", "acme"], input="qod_wi_v1_aws_abc\n")
    assert result.exit_code == 2
    assert "--workload" in result.output
    assert not route.called


@respx.mock
def test_update_refuses_an_audience_and_its_clearing_together(runner):
    route = respx.post(f"{BASE}/api/tenant/workload/issuer/update").mock(
        return_value=httpx.Response(200, json={"ok": True})
    )
    result = runner.invoke(
        app, ["tenant", "workload", "issuer", "update", "acme", "corp-aws", "--audience", "a", "--clear-audience"]
    )
    assert result.exit_code == 2
    assert "not both" in result.output
    assert not route.called


@respx.mock
def test_check_refuses_a_plain_http_manager_off_this_host(runner, monkeypatch):
    # A proof signs in as its user until it expires: nothing is signed, read or sent when the
    # manager URL would carry it over a network in the clear.
    from qod_cli import workload

    def sign(kind, *, audience, aws_region, token_file):
        assert token_file == ""
        raise AssertionError("signed a proof for a plain http manager")

    monkeypatch.setattr(workload, "authorization", sign)
    monkeypatch.setenv("QOD_MANAGER_URL", "http://manager.example.com:20900")
    route = respx.post("http://manager.example.com:20900/api/tenant/workload/check").mock(
        return_value=httpx.Response(200, json={"ok": True})
    )
    signed = runner.invoke(
        app, ["tenant", "workload", "check", "acme", "--workload", "aws", "--audience", "a.example.com"]
    )
    piped = runner.invoke(app, ["tenant", "workload", "check", "acme"], input="qod_wi_v1_aws_abc\n")
    for result in (signed, piped):
        assert result.exit_code == 1
        assert "only over HTTPS" in result.output
        assert "qod_wi_v1_aws_abc" not in result.output
    assert not route.called


@respx.mock
def test_check_sends_a_proof_to_an_https_manager(runner, monkeypatch):
    monkeypatch.setenv("QOD_MANAGER_URL", "https://manager.example.com")
    route = respx.post("https://manager.example.com/api/tenant/workload/check").mock(
        return_value=httpx.Response(200, json={"ok": True})
    )
    result = runner.invoke(app, ["--json", "tenant", "workload", "check", "acme"], input="qod_wi_v1_aws_abc\n")
    assert result.exit_code == 0, result.output
    assert route.called


@respx.mock
def test_issuer_add_azure_sends_its_tenant_id(runner):
    route = respx.post(BASE + "/api/tenant/workload/issuer/create").mock(
        return_value=httpx.Response(200, json={"ok": True})
    )
    result = runner.invoke(
        app,
        ["tenant", "workload", "issuer", "add", "acme", "corp-azure", "--kind", "azure",
         "--entra-tenant-id", "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d", "--audience", "api://wh"],
    )
    assert result.exit_code == 0, result.output
    assert json.loads(route.calls.last.request.content) == {
        "tenant": "acme", "name": "corp-azure", "kind": "azure",
        "config": {"entraTenantId": "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"}, "audience": "api://wh",
    }


def test_issuer_add_refuses_the_other_kinds_option(runner):
    result = runner.invoke(
        app,
        ["tenant", "workload", "issuer", "add", "acme", "x", "--kind", "aws",
         "--entra-tenant-id", "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"],
    )
    assert result.exit_code == 2
    assert "--entra-tenant-id" in result.output


def test_check_with_azure_needs_an_audience(runner, monkeypatch):
    from qod_cli import workload

    monkeypatch.delenv("QOD_WORKLOAD_AUDIENCE", raising=False)
    monkeypatch.setattr(workload, "authorization", lambda *a, **k: pytest.fail("signed"))
    result = runner.invoke(app, ["tenant", "workload", "check", "acme", "--workload", "azure"])
    assert result.exit_code == 1
    assert "QOD_WORKLOAD_AUDIENCE" in result.output


def test_issuer_add_azure_refuses_a_region(runner):
    result = runner.invoke(
        app,
        ["tenant", "workload", "issuer", "add", "acme", "x", "--kind", "azure", "--region", "us-east-1",
         "--entra-tenant-id", "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"],
    )
    assert result.exit_code == 2
    assert "--region" in result.output


@respx.mock
def test_issuer_update_sends_an_entra_tenant_id_and_refuses_it_with_regions(runner):
    route = respx.post(BASE + "/api/tenant/workload/issuer/update").mock(
        return_value=httpx.Response(200, json={"ok": True})
    )
    tid = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
    result = runner.invoke(
        app, ["tenant", "workload", "issuer", "update", "acme", "corp-azure", "--entra-tenant-id", tid]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(route.calls.last.request.content) == {
        "tenant": "acme", "name": "corp-azure", "config": {"entraTenantId": tid},
    }
    both = runner.invoke(
        app,
        ["tenant", "workload", "issuer", "update", "acme", "corp-azure", "--entra-tenant-id", tid,
         "--region", "us-east-1"],
    )
    assert both.exit_code == 2
    assert "one kind" in both.output
    assert route.call_count == 1


@respx.mock
def test_issuer_add_gcp_sends_an_empty_config(runner):
    route = respx.post(BASE + "/api/tenant/workload/issuer/create").mock(
        return_value=httpx.Response(200, json={"ok": True})
    )
    result = runner.invoke(app, ["tenant", "workload", "issuer", "add", "acme", "corp-gcp", "--kind", "gcp"])
    assert result.exit_code == 0, result.output
    assert json.loads(route.calls.last.request.content) == {
        "tenant": "acme", "name": "corp-gcp", "kind": "gcp", "config": {},
    }


@pytest.mark.parametrize(
    "extra, option",
    [(["--region", "us-east-1"], "--region"),
     (["--entra-tenant-id", "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"], "--entra-tenant-id")],
)
def test_issuer_add_gcp_refuses_another_kinds_option(runner, extra, option):
    result = runner.invoke(app, ["tenant", "workload", "issuer", "add", "acme", "x", "--kind", "gcp", *extra])
    assert result.exit_code == 2
    assert option in result.output
