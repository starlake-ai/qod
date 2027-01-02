"""The oidc signer: a projected service account token read from its file, its audience checked
before it is sent, and never printed."""

import base64
import json

import httpx
import pytest
import respx

from qod_cli import workload
from qod_cli.config import Settings, load_settings
from qod_cli.main import app

SIGNATURE = "c2lnbmF0dXJlLW5vdC1jaGVja2Vk"


def _jwt(payload: dict) -> str:
    def seg(d: dict) -> str:
        return base64.urlsafe_b64encode(json.dumps(d).encode()).rstrip(b"=").decode()

    return f"{seg({'alg': 'RS256', 'kid': 'k1'})}.{seg(payload)}.{SIGNATURE}"


@pytest.fixture
def token_file(tmp_path):
    """Writes a token holding `payload` where kubelet would, and answers its path."""
    path = tmp_path / "token"

    def write(payload: dict) -> str:
        path.write_text(_jwt(payload) + "\n", encoding="ascii")
        return str(path)

    return write


def test_oidc_proof_reads_the_token_afresh_on_every_call(token_file):
    first = {"aud": ["wh.example.com"], "sub": "system:serviceaccount:etl:loader"}
    path = token_file(first)
    assert workload.authorization("oidc", audience="wh.example.com", token_file=path) == (
        "Bearer qod_wi_v1_jwt_" + _jwt(first)
    )
    # kubelet rotated it; an aud that is one string reads as a list of one.
    second = {"aud": "wh.example.com", "sub": "system:serviceaccount:etl:loader", "n": 2}
    token_file(second)
    assert workload.authorization("oidc", audience="wh.example.com", token_file=path) == (
        "Bearer qod_wi_v1_jwt_" + _jwt(second)
    )


def test_oidc_proof_refuses_a_token_for_another_audience_without_printing_it(token_file):
    path = token_file({"aud": ["https://kubernetes.default.svc.cluster.local"], "sub": "x"})
    with pytest.raises(ValueError) as refused:
        workload.authorization("oidc", audience="wh.example.com", token_file=path)
    text = str(refused.value)
    assert text.startswith(
        f"the token in {path} is for https://kubernetes.default.svc.cluster.local, not wh.example.com:"
    )
    assert "serviceAccountToken" in text
    assert SIGNATURE not in text


def test_oidc_proof_refuses_a_token_that_names_another_audience_too(token_file):
    path = token_file({"aud": ["wh.example.com", "other.example.com"], "sub": "x"})
    with pytest.raises(ValueError) as refused:
        workload.authorization("oidc", audience="wh.example.com", token_file=path)
    text = str(refused.value)
    assert "other.example.com as well as wh.example.com" in text
    assert SIGNATURE not in text


def test_oidc_proof_needs_a_token_file():
    with pytest.raises(ValueError, match="QOD_WORKLOAD_TOKEN_FILE"):
        workload.authorization("oidc", audience="wh.example.com")


def test_oidc_proof_refuses_an_unreadable_file_or_one_without_a_jwt(tmp_path):
    missing = "cannot read the token file .*: No such file or directory"
    with pytest.raises(RuntimeError, match=missing):
        workload.authorization("oidc", audience="a", token_file=str(tmp_path / "missing"))
    # Windows says "Permission denied" of a directory.
    a_directory = "cannot read the token file .*: (Is a directory|Permission denied)"
    with pytest.raises(RuntimeError, match=a_directory):
        workload.authorization("oidc", audience="a", token_file=str(tmp_path))
    garbage = tmp_path / "garbage"
    garbage.write_text("not a token", encoding="ascii")
    with pytest.raises(ValueError, match="no JWT"):
        workload.authorization("oidc", audience="a", token_file=str(garbage))


def test_oidc_proof_refuses_a_file_longer_than_a_proof_without_quoting_it(token_file):
    # Read at most one character past the limit: a file that long cannot hold a proof's token.
    path = token_file({"aud": ["wh.example.com"], "pad": "x" * workload.MAX_JWT_PROOF_CHARS})
    with pytest.raises(ValueError) as refused:
        workload.authorization("oidc", audience="wh.example.com", token_file=path)
    text = str(refused.value)
    assert path in text
    assert str(workload.MAX_JWT_PROOF_CHARS) in text
    assert SIGNATURE not in text
    assert "xxxx" not in text


def test_oidc_audience_defaults_to_the_edge_host():
    assert workload.audience_for("oidc", "", "wh.example.com") == "wh.example.com"
    assert "oidc" in workload.KINDS


def test_settings_read_the_token_file(monkeypatch):
    monkeypatch.setenv("QOD_WORKLOAD_TOKEN_FILE", "/var/run/secrets/qod/token")
    assert load_settings().workload_token_file == "/var/run/secrets/qod/token"


def test_sql_signs_in_with_the_token_file(monkeypatch, token_file):
    import adbc_driver_flightsql.dbapi as flight_sql
    from adbc_driver_flightsql import DatabaseOptions

    from qod_cli import sql

    path = token_file({"aud": ["warehouse.example.com"], "sub": "system:serviceaccount:etl:loader"})
    seen = {}

    def connect(*, uri, db_kwargs, autocommit):
        seen.update(db_kwargs)
        return object()

    monkeypatch.setattr(flight_sql, "connect", connect)
    sql.SqlClient.connect(
        Settings(
            workload="oidc",
            workload_token_file=path,
            edge_host="warehouse.example.com",
            tenant="acme",
            pool="bi",
        )
    )
    assert seen[DatabaseOptions.AUTHORIZATION_HEADER.value].startswith("Bearer qod_wi_v1_jwt_")


@respx.mock
def test_check_signs_with_the_token_file(runner, token_file):
    path = token_file({"aud": ["wh.example.com"], "sub": "system:serviceaccount:etl:loader"})
    route = respx.post("http://localhost:20900/api/tenant/workload/check").mock(
        return_value=httpx.Response(200, json={"ok": True})
    )
    result = runner.invoke(
        app,
        ["--json", "tenant", "workload", "check", "acme", "--workload", "oidc",
         "--audience", "wh.example.com", "--token-file", path],
    )
    assert result.exit_code == 0, result.output
    assert json.loads(route.calls.last.request.content)["proof"].startswith("Bearer qod_wi_v1_jwt_")
    assert SIGNATURE not in result.output


@respx.mock
def test_check_refuses_a_token_for_the_api_server_and_sends_nothing(runner, token_file):
    # The default service account token is for the Kubernetes API server: the CLI refuses it
    # before anything reaches the manager, and prints neither the token nor its signature.
    path = token_file(
        {
            "aud": ["https://kubernetes.default.svc.cluster.local"],
            "sub": "system:serviceaccount:etl:loader",
        }
    )
    with open(path, encoding="ascii") as f:
        token = f.read().strip()
    route = respx.post("http://localhost:20900/api/tenant/workload/check").mock(
        return_value=httpx.Response(200, json={"ok": True})
    )
    result = runner.invoke(
        app,
        ["tenant", "workload", "check", "acme", "--workload", "oidc",
         "--audience", "wh.example.com", "--token-file", path],
    )
    assert result.exit_code == 1
    assert not route.called
    assert token not in result.output
    assert SIGNATURE not in result.output


@pytest.mark.parametrize("kind", ["aws", "azure", "gcp"])
@respx.mock
def test_check_refuses_a_token_file_with_another_kind(runner, monkeypatch, token_file, kind):
    # An explicit --token-file the kind would not read is a usage error, not a silent drop.
    from qod_cli import workload

    monkeypatch.setattr(workload, "authorization", lambda *a, **k: pytest.fail("signed"))
    path = token_file({"aud": ["wh.example.com"], "sub": "system:serviceaccount:etl:loader"})
    route = respx.post("http://localhost:20900/api/tenant/workload/check").mock(
        return_value=httpx.Response(200, json={"ok": True})
    )
    result = runner.invoke(
        app,
        ["tenant", "workload", "check", "acme", "--workload", kind,
         "--audience", "wh.example.com", "--token-file", path],
    )
    assert result.exit_code == 2
    assert "--token-file is for --workload oidc" in result.output
    assert not route.called
    assert SIGNATURE not in result.output


@respx.mock
def test_check_refuses_a_token_file_with_a_piped_proof(runner, token_file):
    path = token_file({"aud": ["wh.example.com"], "sub": "system:serviceaccount:etl:loader"})
    route = respx.post("http://localhost:20900/api/tenant/workload/check").mock(
        return_value=httpx.Response(200, json={"ok": True})
    )
    result = runner.invoke(
        app,
        ["tenant", "workload", "check", "acme", "--token-file", path],
        input="qod_wi_v1_aws_abc\n",
    )
    assert result.exit_code == 2
    assert "--token-file is for --workload oidc" in result.output
    assert not route.called
    assert "qod_wi_v1_aws_abc" not in result.output
    assert SIGNATURE not in result.output


@respx.mock
def test_check_ignores_a_configured_token_file_for_another_kind(runner, monkeypatch, token_file):
    # QOD_WORKLOAD_TOKEN_FILE (or the profile's workload_token_file) is a default, not a flag: an
    # aws check or a piped proof still runs with it set.
    from qod_cli import workload

    monkeypatch.setenv(
        "QOD_WORKLOAD_TOKEN_FILE",
        token_file({"aud": ["wh.example.com"], "sub": "system:serviceaccount:etl:loader"}),
    )
    monkeypatch.setattr(
        workload, "authorization", lambda kind, **k: f"Bearer qod_wi_v1_{kind}_signed"
    )
    route = respx.post("http://localhost:20900/api/tenant/workload/check").mock(
        return_value=httpx.Response(200, json={"ok": True})
    )
    signed = runner.invoke(
        app,
        ["--json", "tenant", "workload", "check", "acme", "--workload", "aws",
         "--audience", "wh.example.com"],
    )
    assert signed.exit_code == 0, signed.output
    assert json.loads(route.calls.last.request.content)["proof"] == "Bearer qod_wi_v1_aws_signed"
    piped = runner.invoke(
        app, ["--json", "tenant", "workload", "check", "acme"], input="qod_wi_v1_aws_abc\n"
    )
    assert piped.exit_code == 0, piped.output
    assert json.loads(route.calls.last.request.content)["proof"] == "qod_wi_v1_aws_abc"


@respx.mock
def test_issuer_add_oidc_sends_the_url_and_the_key_set(runner, tmp_path):
    route = respx.post("http://localhost:20900/api/tenant/workload/issuer/create").mock(
        return_value=httpx.Response(200, json={"ok": True})
    )
    keys = {"keys": [{"kty": "RSA", "kid": "k1", "n": "AQAB", "e": "AQAB"}]}
    jwks = tmp_path / "jwks.json"
    jwks.write_text(json.dumps(keys), encoding="utf-8")
    result = runner.invoke(
        app,
        ["tenant", "workload", "issuer", "add", "acme", "prod-k8s", "--kind", "oidc",
         "--issuer-url", "https://k8s.example.com", "--jwks-file", str(jwks)],
    )
    assert result.exit_code == 0, result.output
    assert json.loads(route.calls.last.request.content) == {
        "tenant": "acme", "name": "prod-k8s", "kind": "oidc",
        "config": {"issuerUrl": "https://k8s.example.com", "jwks": keys},
    }
    plain = runner.invoke(
        app,
        ["tenant", "workload", "issuer", "add", "acme", "eks", "--kind", "oidc",
         "--issuer-url", "https://oidc.eks.eu-west-3.amazonaws.com/id/ABC"],
    )
    assert plain.exit_code == 0, plain.output
    assert json.loads(route.calls.last.request.content)["config"] == {
        "issuerUrl": "https://oidc.eks.eu-west-3.amazonaws.com/id/ABC"
    }


@pytest.mark.parametrize(
    "args, message",
    [
        (["--kind", "oidc"], "--issuer-url"),
        (["--kind", "oidc", "--issuer-url", "https://k", "--region", "us-east-1"], "--region"),
        (["--kind", "aws", "--region", "us-east-1", "--issuer-url", "https://k"], "--issuer-url"),
        (["--kind", "gcp", "--jwks-file", "x.json"], "--jwks-file"),
    ],
)
def test_issuer_add_refuses_options_of_another_kind(runner, args, message):
    result = runner.invoke(app, ["tenant", "workload", "issuer", "add", "acme", "x", *args])
    assert result.exit_code == 2
    assert message in result.output


def test_issuer_add_refuses_a_key_set_file_that_holds_no_object(runner, tmp_path):
    bad = tmp_path / "bad.json"
    bad.write_text("[1, 2]", encoding="utf-8")
    result = runner.invoke(
        app,
        ["tenant", "workload", "issuer", "add", "acme", "x", "--kind", "oidc",
         "--issuer-url", "https://k", "--jwks-file", str(bad)],
    )
    assert result.exit_code == 2
    assert "key set" in result.output


@respx.mock
def test_issuer_update_replaces_the_url_and_keys_and_needs_the_url_with_keys(runner, tmp_path):
    route = respx.post("http://localhost:20900/api/tenant/workload/issuer/update").mock(
        return_value=httpx.Response(200, json={"ok": True})
    )
    keys = {"keys": [{"kty": "EC", "kid": "k2", "crv": "P-256", "x": "AA", "y": "AA"}]}
    jwks = tmp_path / "jwks.json"
    jwks.write_text(json.dumps(keys), encoding="utf-8")
    result = runner.invoke(
        app,
        ["tenant", "workload", "issuer", "update", "acme", "prod-k8s",
         "--issuer-url", "https://k8s.example.com/", "--jwks-file", str(jwks)],
    )
    assert result.exit_code == 0, result.output
    assert json.loads(route.calls.last.request.content) == {
        "tenant": "acme", "name": "prod-k8s",
        "config": {"issuerUrl": "https://k8s.example.com/", "jwks": keys},
    }
    alone = runner.invoke(
        app, ["tenant", "workload", "issuer", "update", "acme", "prod-k8s", "--jwks-file", str(jwks)]
    )
    assert alone.exit_code == 2
    assert "--issuer-url" in alone.output
    mixed = runner.invoke(
        app,
        ["tenant", "workload", "issuer", "update", "acme", "prod-k8s",
         "--issuer-url", "https://k", "--region", "us-east-1"],
    )
    assert mixed.exit_code == 2
    assert "one kind" in mixed.output
    assert route.call_count == 1
