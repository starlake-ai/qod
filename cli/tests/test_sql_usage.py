import pytest

from qod_cli.main import app


def test_sql_without_user_is_usage_error(runner):
    result = runner.invoke(app, ["sql", "SELECT 1"])
    assert result.exit_code == 2
    assert "run qod login or set QOD_USER" in result.output


def test_sql_missing_adbc_driver_fails_with_platform_hint(monkeypatch, capsys):
    """No wheels exist for adbc-driver-flightsql on some platforms (Windows on
    ARM64), where pyproject markers skip the dependency: connecting must fail
    with a clear message, not an ImportError traceback."""
    import sys as _sys

    from qod_cli.config import Settings
    from qod_cli.sql import SqlClient

    monkeypatch.setitem(_sys.modules, "adbc_driver_flightsql", None)
    settings = Settings(sql_user="alice", sql_password="pw", tenant="acme", pool="bi")
    with pytest.raises(SystemExit):
        SqlClient.connect(settings)
    err = capsys.readouterr().err
    assert "adbc-driver-flightsql" in err
    assert "ARM64" in err


from qod_cli.config import Settings  # noqa: E402
from qod_cli.sql import credentials  # noqa: E402


def test_pat_in_qod_token_is_sent_as_basic_password():
    s = Settings(token="qod_pat_abc", sql_user="", sql_password="")
    assert credentials(s) == ("token", "qod_pat_abc")


def test_explicit_password_wins_over_token():
    s = Settings(token="qod_pat_abc", sql_user="alice", sql_password="pw")
    assert credentials(s) == ("alice", "pw")


def test_session_token_is_not_a_sql_credential():
    s = Settings(token="eyJhbGciOi.session.jwt", sql_user="alice", sql_password="pw")
    assert credentials(s) == ("alice", "pw")


@pytest.mark.parametrize(
    "args",
    [
        ["--profile", "warehouse", "sql", "SELECT 1"],
        ["sql", "--workload", "aws", "--tenant", "acme", "--pool", "bi", "SELECT 1"],
    ],
)
def test_sql_workload_connects_without_prompt(runner, monkeypatch, args):
    from qod_cli.commands import sql_cmd
    from qod_cli.config import save_profile

    save_profile("warehouse", {"workload": "aws", "tenant": "acme", "pool": "bi"})

    def connect(settings):
        assert settings.workload == "aws"
        assert settings.sql_user == ""
        assert settings.sql_password == ""
        raise RuntimeError("reached Flight connection")

    monkeypatch.setattr(sql_cmd.SqlClient, "connect", connect)
    result = runner.invoke(app, args)
    assert result.exit_code == 1
    assert "reached Flight connection" in result.output


def test_sql_workload_sends_bearer_with_verified_tls(monkeypatch, tmp_path):
    import adbc_driver_flightsql.dbapi as flight_sql
    from adbc_driver_flightsql import DatabaseOptions
    from qod_cli import sql

    ca = tmp_path / "ca.pem"
    ca.write_text("test CA", encoding="utf-8")
    settings = Settings(
        workload="aws",
        edge_host="warehouse.example.com",
        edge_tls_ca_file=str(ca),
        sql_password="saved-password",
        tenant="acme",
        pool="bi",
    )

    def sign(kind, *, audience, aws_region, token_file):
        assert token_file == ""
        assert (kind, audience, aws_region) == ("aws", "warehouse.example.com", "")
        return "Bearer qod_wi_v1_aws_example"

    def connect(*, uri, db_kwargs, autocommit):
        assert uri == "grpc+tls://warehouse.example.com:31338"
        assert db_kwargs == {
            DatabaseOptions.AUTHORIZATION_HEADER.value: "Bearer qod_wi_v1_aws_example",
            DatabaseOptions.TLS_ROOT_CERTS.value: "test CA",
            DatabaseOptions.RPC_CALL_HEADER_PREFIX.value + "tenant": "acme",
            DatabaseOptions.RPC_CALL_HEADER_PREFIX.value + "pool": "bi",
        }
        assert autocommit
        return object()

    monkeypatch.setattr(sql.workload, "authorization", sign)
    monkeypatch.setattr(flight_sql, "connect", connect)
    sql.SqlClient.connect(settings)


def test_sql_workload_never_skips_tls_verification(monkeypatch):
    import adbc_driver_flightsql.dbapi as flight_sql
    from adbc_driver_flightsql import DatabaseOptions
    from qod_cli import sql

    settings = Settings(workload="aws", edge_tls_verify=False, tenant="acme", pool="bi")
    monkeypatch.setattr(sql.workload, "authorization", lambda kind, **_: "Bearer x")

    def connect(*, uri, db_kwargs, autocommit):
        assert DatabaseOptions.TLS_SKIP_VERIFY.value not in db_kwargs
        return object()

    monkeypatch.setattr(flight_sql, "connect", connect)
    sql.SqlClient.connect(settings)


@pytest.mark.parametrize(
    ("settings", "message"),
    [
        (Settings(workload="aws", edge_tls=False, tenant="acme", pool="bi"), "over TLS"),
        (Settings(workload="aws", superuser=True, tenant="acme", pool="bi"), "never a superuser"),
        (Settings(workload="aws", tenant="", pool="bi"), "tenant and a pool"),
        (Settings(workload="aws", tenant="acme", pool=""), "tenant and a pool"),
        (Settings(workload="kerberos", tenant="acme", pool="bi"), "unsupported workload kind"),
    ],
)
def test_sql_workload_rejects_incompatible_connection(settings, message):
    from qod_cli.sql import SqlClient

    with pytest.raises(ValueError, match=message):
        SqlClient.connect(settings)


def test_sql_workload_reads_its_settings_from_the_environment(monkeypatch):
    from qod_cli.config import load_settings

    monkeypatch.setenv("QOD_WORKLOAD", "aws")
    monkeypatch.setenv("QOD_WORKLOAD_AUDIENCE", "warehouse.example.com")
    monkeypatch.setenv("QOD_WORKLOAD_AWS_REGION", "eu-west-3")
    monkeypatch.setenv("QOD_TLS_CA_FILE", "/etc/qod/ca.pem")
    settings = load_settings()
    assert (
        settings.workload,
        settings.workload_audience,
        settings.workload_aws_region,
        settings.edge_tls_ca_file,
    ) == ("aws", "warehouse.example.com", "eu-west-3", "/etc/qod/ca.pem")


def test_sql_workload_failure_prints_no_proof(runner, monkeypatch):
    # The proof is a bearer for its window: an error on the way to the edge never quotes it.
    import adbc_driver_flightsql.dbapi as flight_sql
    from qod_cli import sql

    monkeypatch.setattr(
        sql.workload, "authorization", lambda kind, **_: "Bearer qod_wi_v1_aws_SIGNEDPROOF"
    )

    def connect(*, uri, db_kwargs, autocommit):
        raise RuntimeError("edge refused the connection")

    monkeypatch.setattr(flight_sql, "connect", connect)
    result = runner.invoke(
        app, ["sql", "--workload", "aws", "--tenant", "acme", "--pool", "bi", "SELECT 1"]
    )
    assert result.exit_code == 1
    assert "edge refused the connection" in result.output
    assert "SIGNEDPROOF" not in result.output


@pytest.fixture
def example_aws_keys(tmp_path, monkeypatch):
    """The AWS documentation's example keys in the SDK's environment, and no AWS file or
    instance metadata of this machine in reach."""
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "aws-config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "aws-credentials"))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIAIOSFODNN7EXAMPLE")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
    monkeypatch.setenv("AWS_SESSION_TOKEN", "example+session/token=")
    return ("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "example+session/token=")


@pytest.mark.parametrize(
    ("region", "missing_extra", "message"),
    [
        ("moon-base-1", False, "no AWS partition serves region 'moon-base-1'"),
        ("eu-west-3", True, "pip install 'qod[aws]'"),
    ],
)
def test_sql_workload_signer_failure_is_one_clean_line(
    runner, monkeypatch, example_aws_keys, region, missing_extra, message
):
    import sys

    pytest.importorskip("boto3")
    if missing_extra:
        monkeypatch.setitem(sys.modules, "boto3", None)
    monkeypatch.setenv("QOD_WORKLOAD_AWS_REGION", region)
    result = runner.invoke(
        app, ["sql", "--workload", "aws", "--tenant", "acme", "--pool", "bi", "SELECT 1"]
    )
    assert result.exit_code == 1
    assert message in result.output
    assert "Traceback" not in result.output
    for secret in (*example_aws_keys, "qod_wi_v1_"):
        assert secret not in result.output
