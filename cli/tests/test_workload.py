"""The workload identity signer, pinned to the server's fixture (Task 8)."""

import base64
import datetime
import json
import os
from pathlib import Path
from unittest import mock
from urllib.parse import parse_qs

import pytest

boto3 = pytest.importorskip("boto3")

from qod_cli import workload  # noqa: E402

FIXTURE = Path(__file__).resolve().parents[2] / "src/test/resources/workload/aws-proof-fixture.json"

# The AWS documentation's example keys: never real ones.
SECRET_KEY = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
SESSION_TOKEN = "example+session/token="


def _session(region="us-east-1"):
    return boto3.Session(
        aws_access_key_id="AKIAIOSFODNN7EXAMPLE",
        aws_secret_access_key=SECRET_KEY,
        aws_session_token=SESSION_TOKEN,
        region_name=region,
    )


def _query(header):
    token = header.removeprefix("Bearer " + workload.PREFIX + "aws_")
    return parse_qs(base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode())


def test_aws_proof_matches_the_server_fixture():
    fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
    signed_at = datetime.datetime.strptime(fixture["signedAt"], "%Y-%m-%dT%H:%M:%SZ")
    with mock.patch("botocore.auth.get_current_datetime", return_value=signed_at):
        header = workload.authorization(
            "aws",
            audience=fixture["audience"],
            aws_region=fixture["region"],
            session=_session(),
        )
    if os.environ.get("QOD_REGEN_FIXTURES") == "1":
        fixture["authorization"] = header
        FIXTURE.write_text(json.dumps(fixture, indent=2) + "\n", encoding="utf-8")
    assert header == fixture["authorization"]


def test_aws_proof_signs_the_audience_for_one_minute():
    header = workload.authorization("aws", audience="warehouse.example.com", session=_session())
    assert header.startswith("Bearer qod_wi_v1_aws_")
    query = _query(header)
    assert query["X-Amz-SignedHeaders"] == ["host;x-qod-workload-audience"]
    assert query["X-Amz-Expires"] == ["60"]
    assert query["X-Amz-Security-Token"] == ["example+session/token="]
    assert query["X-Amz-Credential"][0].endswith("/us-east-1/sts/aws4_request")


def test_aws_region_comes_from_the_argument_before_the_session():
    header = workload.authorization(
        "aws", audience="a.example.com", aws_region="cn-north-1", session=_session()
    )
    assert _query(header)["X-Amz-Credential"][0].endswith("/cn-north-1/sts/aws4_request")


@pytest.mark.parametrize("region", ["us-iso-east-1", "moon-base-1"])
def test_a_region_no_partition_serves_is_refused(region):
    with pytest.raises(ValueError, match="no AWS partition"):
        workload.authorization(
            "aws", audience="a.example.com", aws_region=region, session=_session()
        )


def test_unsupported_kind_and_missing_audience_are_refused():
    with pytest.raises(ValueError, match="unsupported workload kind"):
        workload.authorization("kerberos", audience="a.example.com")
    with pytest.raises(ValueError, match="audience"):
        workload.authorization("aws", audience="", session=_session())


def test_a_missing_extra_names_it(monkeypatch):
    import sys

    monkeypatch.setitem(sys.modules, "boto3", None)
    with pytest.raises(RuntimeError, match=r"qod\[aws\]"):
        workload.authorization("aws", audience="a.example.com")


class _NoCredentials:
    """A session whose credential chain found nothing."""

    region_name = "us-east-1"

    def get_credentials(self):
        return None


def _no_extra(monkeypatch):
    import sys

    monkeypatch.setitem(sys.modules, "boto3", None)


@pytest.mark.parametrize(
    ("arrange", "kwargs", "error", "message"),
    [
        (None, {"session": _NoCredentials()}, RuntimeError, "found no credentials"),
        (None, {"aws_region": "moon-base-1"}, ValueError, "no AWS partition"),
        (None, {"aws_region": "us-iso-east-1"}, ValueError, "no AWS partition"),
        (_no_extra, {}, RuntimeError, r"qod\[aws\]"),
    ],
)
def test_a_failure_answers_no_secret(monkeypatch, arrange, kwargs, error, message):
    # The proof holds the session token and a signature, a bearer for its window: a refusal
    # must quote neither, nor any of the keys it would be signed with.
    if arrange is not None:
        arrange(monkeypatch)
    with pytest.raises(error, match=message) as refused:
        workload.authorization("aws", audience="a.example.com", **{"session": _session(), **kwargs})
    for text in (str(refused.value), repr(refused.value)):
        for secret in (SECRET_KEY, SESSION_TOKEN, workload.PREFIX, "X-Amz-Signature"):
            assert secret not in text


def test_the_wire_names_are_the_servers():
    assert workload.PREFIX == "qod_wi_v1_"
    assert workload.AUDIENCE_HEADER == "x-qod-workload-audience"
    assert workload.KINDS == ("aws", "azure", "gcp", "oidc")
    assert workload.MAX_JWT_PROOF_CHARS == 16384
    assert workload.EXPIRES_SEC == 60


def test_the_proof_goes_to_the_regions_sts_endpoint(monkeypatch):
    # The server sends the query to https://sts.<region>.<partition dns suffix>/; the client
    # signs for that host, so a proof signed elsewhere fails its signature check there.
    from botocore import awsrequest

    hosts = []

    original = awsrequest.AWSRequest.__init__

    def record(self, *args, **kwargs):
        original(self, *args, **kwargs)
        hosts.append(self.url)

    monkeypatch.setattr(awsrequest.AWSRequest, "__init__", record)
    workload.authorization(
        "aws", audience="a.example.com", aws_region="eusc-de-east-1", session=_session()
    )
    assert hosts == [
        "https://sts.eusc-de-east-1.amazonaws.eu/?Action=GetCallerIdentity&Version=2011-06-15"
    ]
