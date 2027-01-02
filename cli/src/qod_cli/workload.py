"""Workload identity proofs for the Flight SQL edge (examples/python/WORKLOAD_IDENTITY.md).

A proof is the value of ADBC's authorization option: `Bearer qod_wi_v1_<kind>_<token>`. The
provider SDKs are optional extras, imported only for their kind (`pip install 'qod[aws]'` or
`'qod[azure]'` or `'qod[gcp]'`). An `oidc` proof needs no SDK: it is the projected service account
token kubelet keeps at `QOD_WORKLOAD_TOKEN_FILE`.

A proof holds the caller's session token and a signature: anyone holding it signs in as that
workload until it expires. Nothing here prints, logs or quotes one, and no error names a key.
"""

from __future__ import annotations

import base64
import ipaddress
import json
import os
from urllib.parse import urlsplit

from .aws_partitions import for_region

PREFIX = "qod_wi_v1_"
AUDIENCE_HEADER = "x-qod-workload-audience"
EXPIRES_SEC = 60
MAX_JWT_PROOF_CHARS = 16384  # the server's JwtWorkloadVerifier.MaxProofChars, prefix included


def may_carry_proofs(url: str) -> bool:
    """Whether a proof may be sent to `url`: over HTTPS, or over plain HTTP to this host only
    (`localhost`, 127.0.0.0/8, ::1), whose traffic never reaches a network. The console's
    `mayCarryProofs` (ui/src/api/workloadIdentity.ts) applies the same rule."""
    try:
        parts = urlsplit(url.strip())
        scheme = parts.scheme.lower()
        host = (parts.hostname or "").lower()
    except ValueError:
        return False
    if scheme == "https":
        return host != ""
    if scheme != "http":
        return False
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def audience_for(kind: str, configured: str, edge_host: str) -> str:
    """The audience a proof of `kind` names: the configured one, else for AWS, Google Cloud and oidc
    the Flight SQL host. An Azure token names the app registration the issuer trusts, which no host
    can stand for."""
    if configured:
        return configured
    if kind == "azure":
        raise ValueError(
            "an azure proof names its audience, the App ID URI (api://...) or client id of the app "
            "registration the issuer trusts: set QOD_WORKLOAD_AUDIENCE or the profile's "
            "workload_audience"
        )
    return edge_host


def authorization(
    kind: str,
    *,
    audience: str,
    aws_region: str = "",
    session=None,
    credential=None,
    token_file: str = "",
) -> str:
    """The `Bearer ...` value proving this process's cloud identity to the edge `audience`."""
    signer = _SIGNERS.get(kind)
    if signer is None:
        raise ValueError(f"unsupported workload kind {kind!r}; supported: {', '.join(KINDS)}")
    if not audience:
        raise ValueError("a workload proof needs an audience: set QOD_WORKLOAD_AUDIENCE")
    return "Bearer " + signer(
        audience=audience,
        aws_region=aws_region,
        session=session,
        credential=credential,
        token_file=token_file,
    )


def aws_proof(*, audience: str, region: str = "", session=None) -> str:
    """A presigned STS GetCallerIdentity query, valid 60 s, signing the audience header.

    The region comes from the argument, else AWS_REGION, else the AWS profile; the STS host from
    the region's partition (the table the server reads). botocore signs a presigned query over the
    SHA-256 of the empty body, as the server recomputes it.
    """
    try:
        import boto3
        from botocore.auth import SigV4QueryAuth
        from botocore.awsrequest import AWSRequest
    except ImportError as exc:
        raise RuntimeError("install the AWS extra: pip install 'qod[aws]'") from exc
    session = session or boto3.Session()
    region = region or os.getenv("AWS_REGION") or session.region_name or ""
    if not region:
        raise ValueError(
            "set an AWS region: QOD_WORKLOAD_AWS_REGION, AWS_REGION or the AWS profile's region"
        )
    partition = for_region(region)
    if partition is None:
        raise ValueError(f"no AWS partition serves region {region!r}")
    credentials = session.get_credentials()
    if credentials is None:
        raise RuntimeError("the AWS SDK found no credentials")
    request = AWSRequest(
        method="GET",
        url=partition.sts_endpoint(region) + "?Action=GetCallerIdentity&Version=2011-06-15",
        headers={AUDIENCE_HEADER: audience},
    )
    SigV4QueryAuth(
        credentials.get_frozen_credentials(), "sts", region, expires=EXPIRES_SEC
    ).add_auth(request)
    query = urlsplit(request.url).query.encode("ascii")
    return PREFIX + "aws_" + base64.urlsafe_b64encode(query).rstrip(b"=").decode("ascii")


def azure_proof(*, audience: str, credential=None) -> str:
    """A Microsoft Entra access token for `<audience>/.default`, from whatever
    DefaultAzureCredential finds (a managed identity, workload identity, the environment, the
    Azure CLI). The token's audience is the app registration's client id (v2 tokens) or the App
    ID URI asked for (v1 tokens): the issuer's audience on the manager must be that value."""
    scope = f"{audience}/.default"
    if credential is not None:
        return _jwt_proof(credential.get_token(scope).token)
    try:
        from azure.identity import DefaultAzureCredential
    except ImportError as exc:
        raise RuntimeError("install the Azure extra: pip install 'qod[azure]'") from exc
    with DefaultAzureCredential() as owned:
        return _jwt_proof(owned.get_token(scope).token)


def gcp_proof(*, audience: str, credential=None) -> str:
    """A Google-signed ID token for `audience`, from what fetch_id_token finds:
    GOOGLE_APPLICATION_CREDENTIALS naming a service account key file or the impersonation file
    `gcloud auth application-default login --impersonate-service-account <sa>` writes, else the
    metadata server (Compute Engine, Cloud Run, Cloud Functions, GKE workload identity with a bound
    service account). A gcloud user login cannot mint one.

    With `credential` given (a google-auth ID token credential, for example
    impersonated_credentials.IDTokenCredentials), its token is used and `audience` is not: the
    credential's own target audience must equal the deployment's effective audience, else the
    server refuses the proof on `aud`."""
    try:
        from google.auth.exceptions import DefaultCredentialsError
        from google.auth.transport.requests import Request
        from google.oauth2 import id_token
    except ImportError as exc:
        raise RuntimeError("install the Google Cloud extra: pip install 'qod[gcp]'") from exc
    if credential is not None:
        credential.refresh(Request())
        return _jwt_proof(credential.token)
    try:
        token = id_token.fetch_id_token(Request(), audience)
    except DefaultCredentialsError:
        # Its text can name a credentials file; say only what works.
        raise RuntimeError(
            "no Google service account identity found. Run on Google Cloud as a service account "
            "(Compute Engine, Cloud Run, Cloud Functions, GKE workload identity), or set "
            "GOOGLE_APPLICATION_CREDENTIALS to a readable service account key file or to the "
            "impersonation file `gcloud auth application-default login "
            "--impersonate-service-account <service account>` writes. A gcloud user login cannot "
            "sign in. From Python, gcp_proof also takes an ID token credential (its credential "
            "argument)."
        ) from None
    return _jwt_proof(token)


def oidc_proof(*, audience: str, token_file: str) -> str:
    """The token at `token_file`: a Kubernetes projected service account token (or any OIDC token
    a workload holds in a file), read afresh on every call since kubelet rotates it. Its `aud` must
    be `audience` alone, checked here before anything is sent: the default service account token is
    for the Kubernetes API server, and sending it would hand the manager a token valid there; the
    manager refuses one that names another audience too. Never
    read from an environment variable, never printed."""
    if not token_file:
        raise ValueError(
            "an oidc proof is read from a token file: set QOD_WORKLOAD_TOKEN_FILE (or the "
            "profile's workload_token_file) to the path of a projected service account token"
        )
    try:
        # A file past the limit cannot hold a proof's token: read one character past it at most.
        with open(token_file, encoding="ascii") as f:
            text = f.read(MAX_JWT_PROOF_CHARS + 1)
    except OSError as exc:
        reason = f": {exc.strerror}" if exc.strerror else ""
        raise RuntimeError(f"cannot read the token file {token_file}{reason}") from None
    except UnicodeDecodeError:
        raise RuntimeError(f"cannot read the token file {token_file}") from None
    if len(text) > MAX_JWT_PROOF_CHARS:
        raise ValueError(
            f"the token file {token_file} holds more than the {MAX_JWT_PROOF_CHARS} characters a "
            "proof may hold"
        )
    token = text.strip()
    audiences = _audiences(token)
    if audiences is None:
        raise ValueError(f"{token_file} holds no JWT")
    if audience not in audiences:
        raise ValueError(
            f"the token in {token_file} is for {', '.join(audiences) or 'no audience'}, not "
            f"{audience}: mount a projected service account token for that audience "
            "(serviceAccountToken.audience in the pod's projected volume), never the default "
            "service account token"
        )
    others = [a for a in audiences if a != audience]
    if others:
        raise ValueError(
            f"the token in {token_file} is for {', '.join(others)} as well as {audience}: "
            "whoever runs that service could sign in with it, so the manager refuses it. Mount a "
            f"token for {audience} alone"
        )
    return _jwt_proof(token)


def _audiences(token: str) -> list[str] | None:
    """The `aud` of a compact JWT, read without checking its signature (the manager checks it),
    as a list; None when `token` is no JWT."""
    parts = token.split(".")
    if len(parts) != 3:
        return None
    try:
        payload = json.loads(base64.urlsafe_b64decode(parts[1] + "=" * (-len(parts[1]) % 4)))
    except ValueError:
        return None
    if not isinstance(payload, dict):
        return None
    aud = payload.get("aud")
    if isinstance(aud, str):
        return [aud]
    if isinstance(aud, list):
        return [a for a in aud if isinstance(a, str)]
    return []


def _jwt_proof(token: str) -> str:
    proof = PREFIX + "jwt_" + token
    if len(proof) > MAX_JWT_PROOF_CHARS:
        raise ValueError(
            f"the proof would be longer than the {MAX_JWT_PROOF_CHARS} characters it may hold "
            "(the token with its prefix)"
        )
    return proof


def _aws(*, audience, aws_region, session, credential, token_file):
    return aws_proof(audience=audience, region=aws_region, session=session)


def _azure(*, audience, aws_region, session, credential, token_file):
    return azure_proof(audience=audience, credential=credential)


def _gcp(*, audience, aws_region, session, credential, token_file):
    return gcp_proof(audience=audience, credential=credential)


def _oidc(*, audience, aws_region, session, credential, token_file):
    return oidc_proof(audience=audience, token_file=token_file)


_SIGNERS = {"aws": _aws, "azure": _azure, "gcp": _gcp, "oidc": _oidc}
KINDS = tuple(_SIGNERS)
