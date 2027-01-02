import hashlib
import json
import re

import httpx

from qod_cli.main import app

BASE = "http://localhost:20900"
YAML = "tenants:\n  - id: acme\n"


def test_export_to_stdout(runner, respx_mock):
    respx_mock.get(f"{BASE}/api/manifest/export").mock(return_value=httpx.Response(200, text=YAML))
    result = runner.invoke(app, ["manifest", "export"])
    assert result.exit_code == 0
    assert "id: acme" in result.output


def test_export_to_file(runner, respx_mock, tmp_path):
    respx_mock.get(f"{BASE}/api/manifest/export").mock(return_value=httpx.Response(200, text=YAML))
    target = tmp_path / "manifest.yaml"
    result = runner.invoke(app, ["manifest", "export", "--out", str(target)])
    assert result.exit_code == 0
    assert target.read_text() == YAML


def test_import_from_file(runner, respx_mock, tmp_path):
    route = respx_mock.post(f"{BASE}/api/manifest/import").mock(
        return_value=httpx.Response(200, json={"tenants": 1, "pools": 0})
    )
    source = tmp_path / "manifest.yaml"
    source.write_text(YAML)
    result = runner.invoke(app, ["manifest", "import", str(source)])
    assert result.exit_code == 0
    assert route.calls.last.request.content == YAML.encode()


def test_export_asks_for_tokens_only_when_told(runner, respx_mock):
    route = respx_mock.get(f"{BASE}/api/manifest/export").mock(return_value=httpx.Response(200, text=YAML))
    assert runner.invoke(app, ["manifest", "export"]).exit_code == 0
    assert "tokens" not in route.calls.last.request.url.params
    assert runner.invoke(app, ["manifest", "export", "--with-tokens"]).exit_code == 0
    assert route.calls.last.request.url.params["tokens"] == "true"


def test_export_refuses_tokens_with_a_mode(runner):
    result = runner.invoke(app, ["manifest", "export", "--mode", "rbac", "--tenant", "acme", "--with-tokens"])
    assert result.exit_code == 2
    assert "No such option" not in result.output


def test_token_prints_a_new_token_and_its_hash(runner):
    def made():
        result = runner.invoke(app, ["--json", "manifest", "token"])
        assert result.exit_code == 0
        return json.loads(result.stdout)

    first, second = made(), made()
    assert re.fullmatch(r"qod_pat_[A-Za-z0-9_-]{43}", first["token"])
    assert first["tokenHash"] == hashlib.sha256(first["token"].encode()).hexdigest()
    assert first["token"] != second["token"]
