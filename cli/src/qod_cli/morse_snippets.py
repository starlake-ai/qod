"""Connection blocks for each door of a QoD station (shown by the hidden QOD? signal).

Formats follow README.md and ui/src/connect/setups.ts. A block never holds a secret:
tokens and passwords are always the placeholders `<pat>` and `<password>`.
"""

from __future__ import annotations

import json
from dataclasses import dataclass

from qod_cli.config import Settings
from qod_cli.morse_doors import Door

# ITU-R M.1172 language digits of the maritime Q code QOD (fr.wikipedia.org/wiki/QOD).
MARITIME_LANGUAGES: dict[int, str] = {
    0: "Dutch",
    1: "English",
    2: "French",
    3: "German",
    4: "Greek",
    5: "Italian",
    6: "Japanese",
    7: "Norwegian",
    8: "Russian",
    9: "Spanish",
}

_PAT = "<pat>"
_BEARER = f"Authorization: Bearer {_PAT}"
_SAMPLE = "SELECT n_name FROM nation ORDER BY n_name LIMIT 5"


@dataclass(frozen=True)
class SnippetValues:
    tenant: str
    pool: str
    user: str
    tls_verify: bool


def values_for(settings: Settings) -> SnippetValues:
    """Placeholders when not logged in; the profile's own values (if set) when a token exists."""
    logged_in = bool(settings.token)
    return SnippetValues(
        tenant=(settings.tenant if logged_in else "") or "<tenant>",
        pool=(settings.pool if logged_in else "") or "<pool>",
        user=(settings.sql_user if logged_in else "") or "<user>",
        tls_verify=settings.edge_tls_verify,
    )


def _mcp_blocks(door: Door) -> list[tuple[str, str]]:
    desktop = {
        "mcpServers": {
            "qod": {
                "command": "npx",
                "args": ["-y", "mcp-remote", door.address, "--header", _BEARER],
            }
        }
    }
    return [
        (
            "Claude Code",
            f'claude mcp add --transport http qod {door.address} --header "{_BEARER}"',
        ),
        ("Claude Desktop (claude_desktop_config.json)", json.dumps(desktop, indent=2)),
    ]


def _flight_sql_blocks(door: Door, v: SnippetValues) -> list[tuple[str, str]]:
    h, p = door.host, door.port
    enc = "true" if door.tls else "false"
    skip_verify = door.tls and not v.tls_verify
    scheme = "grpc+tls" if door.tls else "grpc"
    adbc = [
        "import adbc_driver_flightsql.dbapi as flight_sql",
        "from adbc_driver_flightsql import DatabaseOptions",
        "",
        "hdr = DatabaseOptions.RPC_CALL_HEADER_PREFIX.value",
        "conn = flight_sql.connect(",
        f'    uri="{scheme}://{h}:{p}",',
        "    db_kwargs={",
        '        "username": "token",',
        f'        "password": "{_PAT}",',
        f'        hdr + "tenant": "{v.tenant}",',
        f'        hdr + "pool": "{v.pool}",',
        *(['        DatabaseOptions.TLS_SKIP_VERIFY.value: "true",'] if skip_verify else []),
        "    },",
        ")",
        "cur = conn.cursor()",
        f'cur.execute("{_SAMPLE}")',
        "print(cur.fetchall())",
    ]
    jdbc = (
        f"jdbc:arrow-flight-sql://{h}:{p}/?useEncryption={enc}&token={_PAT}"
        f"&tenant={v.tenant}&pool={v.pool}"
        + ("&disableCertificateVerification=true" if skip_verify else "")
    )
    odbc = (
        f"Driver={{Arrow Flight SQL ODBC Driver}};Host={h};Port={p};UseEncryption={enc};"
        f"UID=token;PWD={_PAT};TENANT={v.tenant};POOL={v.pool}"
        + (";DisableCertificateVerification=true" if skip_verify else "")
    )
    dbeaver = "\n".join(
        [
            '1. Database > New Database Connection, search "Flight", pick Arrow Flight SQL (not DuckDB)',
            "2. Connect by URL and paste the JDBC URL above (leave user and password empty)",
            '   If DBeaver asks for credentials, use user "token" and the token as the password',
            "3. Test Connection",
        ]
    )
    return [
        ("JDBC", jdbc),
        ("ADBC (Python)", "\n".join(adbc)),
        ("ODBC", odbc),
        ("DBeaver", dbeaver),
    ]


def connection_blocks(door: Door, values: SnippetValues) -> list[tuple[str, str]]:
    """`(title, code)` pairs for an open door, secret-free."""
    if door.number == 0:
        return _mcp_blocks(door)
    if door.number == 1:
        return _flight_sql_blocks(door, values)
    if door.number == 2:
        # Never `pat=`: the Quack front door refuses that key.
        token = f"tenant={values.tenant}&pool={values.pool}&user={values.user}&password=<password>"
        return [
            ("DuckDB", f"ATTACH 'quack:{door.host}:{door.port}' AS qod (TYPE quack, TOKEN '{token}');")
        ]
    if door.number == 3:
        return [
            (
                "curl",
                f'curl -H "{_BEARER}" {door.address}/tenant/{values.tenant}/database/<database>/schemas',
            )
        ]
    if door.number == 4:
        return [("Browser", door.address)]
    return []
