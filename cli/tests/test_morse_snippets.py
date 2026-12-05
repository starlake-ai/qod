import json

import pytest

from qod_cli.config import Settings
from qod_cli.morse_doors import Door
from qod_cli.morse_snippets import (
    MARITIME_LANGUAGES,
    SnippetValues,
    connection_blocks,
    values_for,
)

BASE = "http://localhost:20900"
VALUES = SnippetValues("acme", "p1", "alice", tls_verify=False)


def _door(number: int, tls: bool = True) -> Door:
    return {
        0: Door(0, "MCP", True, f"{BASE}/mcp"),
        1: Door(1, "Flight SQL", True, "grpc+tls://flight.example:31338", "flight.example", 31338, tls),
        2: Door(2, "Quack", True, "quack:quack.example:9494", "quack.example", 9494),
        3: Door(3, "REST data", True, f"{BASE}/data/v1"),
        4: Door(4, "Console", True, f"{BASE}/ui"),
    }[number]


def _blocks(number: int, values: SnippetValues = VALUES, tls: bool = True) -> dict[str, str]:
    return dict(connection_blocks(_door(number, tls), values))


def test_values_without_login_are_placeholders():
    got = values_for(Settings(token="", tenant="acme", pool="p1", sql_user="alice"))
    assert got == SnippetValues("<tenant>", "<pool>", "<user>", False)


def test_values_with_login_come_from_the_profile():
    got = values_for(Settings(token="x", tenant="acme", pool="p1", sql_user="alice"))
    assert got == SnippetValues("acme", "p1", "alice", False)


def test_values_with_login_keep_placeholders_for_empty_fields():
    got = values_for(Settings(token="x", edge_tls_verify=True))
    assert got == SnippetValues("<tenant>", "<pool>", "<user>", True)


def test_mcp_blocks():
    blocks = _blocks(0)
    assert list(blocks) == ["Claude Code", "Claude Desktop (claude_desktop_config.json)"]
    assert (
        blocks["Claude Code"]
        == f'claude mcp add --transport http qod {BASE}/mcp --header "Authorization: Bearer <pat>"'
    )
    desktop = json.loads(blocks["Claude Desktop (claude_desktop_config.json)"])
    server = desktop["mcpServers"]["qod"]
    assert server["command"] == "npx"
    assert server["args"] == ["-y", "mcp-remote", f"{BASE}/mcp", "--header", "Authorization: Bearer <pat>"]


def test_flight_sql_blocks_self_signed():
    blocks = _blocks(1)
    assert list(blocks) == ["JDBC", "ADBC (Python)", "ODBC", "DBeaver"]
    assert blocks["JDBC"] == (
        "jdbc:arrow-flight-sql://flight.example:31338/?useEncryption=true&token=<pat>"
        "&tenant=acme&pool=p1&disableCertificateVerification=true"
    )
    assert blocks["ODBC"] == (
        "Driver={Arrow Flight SQL ODBC Driver};Host=flight.example;Port=31338;UseEncryption=true;"
        "UID=token;PWD=<pat>;TENANT=acme;POOL=p1;DisableCertificateVerification=true"
    )
    adbc = blocks["ADBC (Python)"]
    assert 'uri="grpc+tls://flight.example:31338"' in adbc
    assert '"username": "token"' in adbc
    assert '"password": "<pat>"' in adbc
    assert 'hdr + "tenant": "acme"' in adbc
    assert 'DatabaseOptions.TLS_SKIP_VERIFY.value: "true"' in adbc


def test_flight_sql_blocks_verified_tls():
    blocks = _blocks(1, SnippetValues("acme", "p1", "alice", tls_verify=True))
    for code in blocks.values():
        assert "isableCertificateVerification" not in code
        assert "TLS_SKIP_VERIFY" not in code


def test_flight_sql_without_tls_never_skips_verification():
    blocks = _blocks(1, tls=False)
    assert "useEncryption=false" in blocks["JDBC"]
    assert "UseEncryption=false" in blocks["ODBC"]
    assert 'uri="grpc://flight.example:31338"' in blocks["ADBC (Python)"]
    for code in blocks.values():
        assert "isableCertificateVerification" not in code
        assert "TLS_SKIP_VERIFY" not in code


def test_dbeaver_steps_have_no_sample_query():
    steps = _blocks(1)["DBeaver"]
    assert steps.splitlines()[0].startswith("1. Database > New Database Connection")
    assert steps.splitlines()[-1] == "3. Test Connection"
    assert "SELECT" not in steps


def test_quack_block_never_uses_pat_key():
    blocks = _blocks(2)
    assert list(blocks) == ["DuckDB"]
    code = blocks["DuckDB"]
    assert "pat=" not in code
    assert code == (
        "ATTACH 'quack:quack.example:9494' AS qod "
        "(TYPE quack, TOKEN 'tenant=acme&pool=p1&user=alice&password=<password>');"
    )


def test_rest_and_console_blocks():
    assert _blocks(3) == {
        "curl": f'curl -H "Authorization: Bearer <pat>" {BASE}/data/v1/tenant/acme/database/<database>/schemas'
    }
    assert _blocks(4) == {"Browser": f"{BASE}/ui"}


@pytest.mark.parametrize("number", [0, 1, 2, 3, 4])
def test_every_block_is_secret_free(number):
    settings = Settings(
        token="qod_pat_SECRET", sql_password="hunter2", tenant="acme", pool="p1", sql_user="alice"
    )
    for _, code in connection_blocks(_door(number), values_for(settings)):
        assert "qod_pat_SECRET" not in code
        assert "hunter2" not in code


def test_maritime_languages():
    assert MARITIME_LANGUAGES[2] == "French" and len(MARITIME_LANGUAGES) == 10
    assert MARITIME_LANGUAGES == {
        0: "Dutch", 1: "English", 2: "French", 3: "German", 4: "Greek",
        5: "Italian", 6: "Japanese", 7: "Norwegian", 8: "Russian", 9: "Spanish",
    }
