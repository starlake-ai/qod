"""`qod tenant workload ...`: a tenant's workload identity issuers and mappings, and the dry run
of a proof (examples/python/WORKLOAD_IDENTITY.md)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import typer

from .. import workload
from ..registry import covers
from ._run import call

app = typer.Typer(
    help="Workload identities: cloud identities (an AWS IAM role, an Azure managed identity, a "
    "Google Cloud service account, a Kubernetes service account) that sign in to Flight SQL as a "
    "tenant user, with no password."
)
issuer_app = typer.Typer(
    help="Issuers: which cloud partitions, Entra tenants, Google Cloud or OIDC issuers (Kubernetes "
    "clusters) a tenant trusts."
)
mapping_app = typer.Typer(help="Mappings: which cloud identity signs in as which tenant user.")
app.add_typer(issuer_app, name="issuer")
app.add_typer(mapping_app, name="mapping")


# Which kind each config option belongs to: another kind's is a usage error naming the kind.
_OPTION_KIND = {
    "--region": "aws",
    "--entra-tenant-id": "azure",
    "--issuer-url": "oidc",
    "--jwks-file": "oidc",
}


def _read_jwks(path: str) -> dict:
    """The key set at `path` ('-' reads stdin), as `kubectl get --raw /openid/v1/jwks` prints it.
    The server checks its keys."""
    try:
        text = sys.stdin.read() if path == "-" else Path(path).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        raise typer.BadParameter(f"cannot read the key set file {path}") from None
    try:
        value = json.loads(text)
    except ValueError:
        value = None
    if not isinstance(value, dict):
        raise typer.BadParameter(f"{path} holds no JSON key set, an object with keys")
    return value


def _oidc_config(issuer_url: str | None, jwks_file: str | None) -> dict:
    if not issuer_url:
        raise typer.BadParameter("an oidc issuer needs --issuer-url, exactly the iss its tokens carry")
    config: dict = {"issuerUrl": issuer_url}
    if jwks_file is not None:
        config["jwks"] = _read_jwks(jwks_file)
    return config


def _config(
    kind: str,
    regions: list[str] | None,
    entra_tenant_id: str | None,
    issuer_url: str | None,
    jwks_file: str | None,
) -> dict:
    """The issuer config of `kind` from its own options; another kind's option is a usage error."""
    given = {
        "--region": bool(regions),
        "--entra-tenant-id": entra_tenant_id is not None,
        "--issuer-url": issuer_url is not None,
        "--jwks-file": jwks_file is not None,
    }
    for option, used in given.items():
        if used and _OPTION_KIND[option] != kind:
            raise typer.BadParameter(f"{option} is for {_OPTION_KIND[option]} issuers")
    if kind == "gcp":
        return {}
    if kind == "azure":
        return {"entraTenantId": entra_tenant_id or ""}
    if kind == "oidc":
        return _oidc_config(issuer_url, jwks_file)
    return {"regions": list(regions or [])}


@issuer_app.command("list")
@covers("POST", "/api/tenant/workload/issuer/list", {"tenant": "TENANT"})
def issuer_list(ctx: typer.Context, tenant: str = typer.Argument(..., metavar="TENANT")):
    """List the tenant's issuers and the deployment's defaults."""
    call(ctx, "POST", "/api/tenant/workload/issuer/list", body={"tenant": tenant})


@issuer_app.command("add")
@covers(
    "POST",
    "/api/tenant/workload/issuer/create",
    {
        "tenant": "TENANT",
        "name": "NAME",
        "kind": "--kind",
        "config": "--region/--entra-tenant-id/--issuer-url/--jwks-file",
        "audience": "--audience",
    },
)
def issuer_add(
    ctx: typer.Context,
    tenant: str = typer.Argument(..., metavar="TENANT"),
    name: str = typer.Argument(..., metavar="NAME"),
    kind: str = typer.Option(..., "--kind", help="The provider: aws, azure, gcp or oidc."),
    region: list[str] = typer.Option(None, "--region", help="An AWS region whose STS may answer (repeatable)."),
    entra_tenant_id: str = typer.Option(
        None, "--entra-tenant-id", help="An azure issuer's directory (tenant) id, a GUID."
    ),
    issuer_url: str = typer.Option(
        None,
        "--issuer-url",
        help="An oidc issuer's URL, exactly the iss its tokens carry (a trailing / included): "
        "for a cluster, the issuer kubectl get --raw /.well-known/openid-configuration prints.",
    ),
    jwks_file: str = typer.Option(
        None,
        "--jwks-file",
        help="An oidc issuer's public signing keys, a JSON key set ('-' reads stdin), for a "
        "cluster whose discovery the manager cannot reach: kubectl get --raw /openid/v1/jwks. "
        "Without it the keys are read from the issuer's discovery document.",
    ),
    audience: str = typer.Option(None, "--audience", help="The audience proofs must name (default: the deployment's)."),
):
    """Add an issuer."""
    body: dict = {
        "tenant": tenant,
        "name": name,
        "kind": kind,
        "config": _config(kind.strip().lower(), region, entra_tenant_id, issuer_url, jwks_file),
    }
    if audience is not None:
        body["audience"] = audience
    call(ctx, "POST", "/api/tenant/workload/issuer/create", body=body)


@issuer_app.command("update")
@covers(
    "POST",
    "/api/tenant/workload/issuer/update",
    {
        "tenant": "TENANT",
        "name": "NAME",
        "config": "--region/--entra-tenant-id/--issuer-url/--jwks-file",
        "audience": "--audience",
    },
)
def issuer_update(
    ctx: typer.Context,
    tenant: str = typer.Argument(..., metavar="TENANT"),
    name: str = typer.Argument(..., metavar="NAME"),
    region: list[str] = typer.Option(None, "--region", help="Replaces the regions (repeatable)."),
    entra_tenant_id: str = typer.Option(
        None,
        "--entra-tenant-id",
        help="An azure issuer's directory (tenant) id, a GUID. An issuer's Entra tenant never "
        "changes: the server refuses another one (create a new issuer to trust another tenant).",
    ),
    issuer_url: str = typer.Option(
        None,
        "--issuer-url",
        help="Replaces an oidc issuer's config: its URL (an issuer's URL keeps its host and path; "
        "only the host's case and one trailing / may change), with --jwks-file its keys. Without "
        "--jwks-file the keys are read from discovery again.",
    ),
    jwks_file: str = typer.Option(
        None,
        "--jwks-file",
        help="An oidc issuer's public signing keys, a JSON key set ('-' reads stdin), for a "
        "cluster whose discovery the manager cannot reach: kubectl get --raw /openid/v1/jwks. "
        "Without it the keys are read from the issuer's discovery document.",
    ),
    audience: str = typer.Option(None, "--audience", help="Replaces the issuer's audience."),
    clear_audience: bool = typer.Option(False, "--clear-audience", help="Use the deployment's audience."),
):
    """Change an issuer's config or audience. Omitted options keep their value.

    An issuer's Entra tenant never changes: create a new issuer to trust another tenant.
    """
    if audience is not None and clear_audience:
        raise typer.BadParameter("pass --audience or --clear-audience, not both")
    kinds = [
        kind
        for kind, used in (
            ("aws", bool(region)),
            ("azure", entra_tenant_id is not None),
            ("oidc", issuer_url is not None or jwks_file is not None),
        )
        if used
    ]
    if len(kinds) > 1:
        raise typer.BadParameter(
            "pass the options of one kind only: --region (aws), --entra-tenant-id (azure), or "
            "--issuer-url with --jwks-file (oidc)"
        )
    if jwks_file is not None and issuer_url is None:
        raise typer.BadParameter(
            "--jwks-file needs --issuer-url: an update replaces the issuer's whole config"
        )
    body: dict = {"tenant": tenant, "name": name}
    # The server refuses a config of the wrong shape for the issuer's kind, and an update never
    # moves the issuer's key.
    if region:
        body["config"] = {"regions": list(region)}
    elif entra_tenant_id is not None:
        body["config"] = {"entraTenantId": entra_tenant_id}
    elif issuer_url is not None:
        body["config"] = _oidc_config(issuer_url, jwks_file)
    if audience is not None:
        body["audience"] = audience
    if clear_audience:
        body["audience"] = ""
    call(ctx, "POST", "/api/tenant/workload/issuer/update", body=body)


@issuer_app.command("remove")
@covers("POST", "/api/tenant/workload/issuer/delete", {"tenant": "TENANT", "name": "NAME"})
def issuer_remove(
    ctx: typer.Context,
    tenant: str = typer.Argument(..., metavar="TENANT"),
    name: str = typer.Argument(..., metavar="NAME"),
):
    """Remove an issuer and every mapping under it."""
    call(ctx, "POST", "/api/tenant/workload/issuer/delete", body={"tenant": tenant, "name": name})


@mapping_app.command("list")
@covers("POST", "/api/tenant/workload/mapping/list", {"tenant": "TENANT", "issuer": "--issuer"})
def mapping_list(
    ctx: typer.Context,
    tenant: str = typer.Argument(..., metavar="TENANT"),
    issuer: str = typer.Option(None, "--issuer", help="Only this issuer's mappings."),
):
    """List the tenant's mappings."""
    body: dict = {"tenant": tenant}
    if issuer is not None:
        body["issuer"] = issuer
    call(ctx, "POST", "/api/tenant/workload/mapping/list", body=body)


@mapping_app.command("add")
@covers(
    "POST",
    "/api/tenant/workload/mapping/create",
    {"tenant": "TENANT", "issuer": "ISSUER", "subject": "SUBJECT", "user": "--user"},
)
def mapping_add(
    ctx: typer.Context,
    tenant: str = typer.Argument(..., metavar="TENANT"),
    issuer: str = typer.Argument(..., metavar="ISSUER"),
    subject: str = typer.Argument(
        ...,
        metavar="SUBJECT",
        help="For aws, the role ARN (arn:aws:iam::<account>:role/<name>) or the assumed-role ARN "
        "`aws sts get-caller-identity` prints; for azure, the identity's object (principal) id, "
        "not an application (client) id: a user-assigned managed identity's from "
        "`az identity show --name <identity> --resource-group <group> --query principalId -o tsv`, "
        "a system-assigned one's from its resource (for example `az vm identity show --name <vm> "
        "--resource-group <group> --query principalId -o tsv`), a service principal's from "
        "`az ad sp show --id <app id> --query id -o tsv`; for gcp, the service account's unique id, "
        "never its email: "
        "`gcloud iam service-accounts describe <email> --format='value(uniqueId)'`; for oidc, the "
        "token's sub, for a Kubernetes service account system:serviceaccount:<namespace>:<name>.",
    ),
    user: str = typer.Option(..., "--user", help="The tenant user the identity signs in as."),
):
    """Map a cloud identity to a tenant user."""
    call(
        ctx,
        "POST",
        "/api/tenant/workload/mapping/create",
        body={"tenant": tenant, "issuer": issuer, "subject": subject, "user": user},
    )


@mapping_app.command("remove")
@covers(
    "POST",
    "/api/tenant/workload/mapping/delete",
    {"tenant": "TENANT", "issuer": "ISSUER", "subject": "SUBJECT"},
)
def mapping_remove(
    ctx: typer.Context,
    tenant: str = typer.Argument(..., metavar="TENANT"),
    issuer: str = typer.Argument(..., metavar="ISSUER"),
    subject: str = typer.Argument(..., metavar="SUBJECT"),
):
    """Remove a mapping. Its open sessions are refused at their next statement."""
    call(
        ctx,
        "POST",
        "/api/tenant/workload/mapping/delete",
        body={"tenant": tenant, "issuer": issuer, "subject": subject},
    )


def _stdin_is_terminal() -> bool:
    return sys.stdin.isatty()


def _piped_proof() -> str:
    """The proof piped on stdin, or "" when nothing is: a terminal is never read, since that would
    wait for input and echo a typed proof on the screen."""
    if sys.stdin is None or _stdin_is_terminal():
        return ""
    return sys.stdin.read().strip()


@app.command("check")
@covers("POST", "/api/tenant/workload/check", {"tenant": "TENANT", "proof": "--workload"})
def check(
    ctx: typer.Context,
    tenant: str = typer.Argument(..., metavar="TENANT"),
    kind: str = typer.Option(
        None,
        "--workload",
        help="Sign a proof here with this kind's local credentials (aws, azure, gcp, oidc).",
    ),
    audience: str = typer.Option(
        None,
        "--audience",
        help="Default: QOD_WORKLOAD_AUDIENCE, else the edge host (aws, gcp and oidc; azure needs "
        "one).",
    ),
    region: str = typer.Option(None, "--region", help="Default: QOD_WORKLOAD_AWS_REGION, else the AWS profile's."),
    token_file: str = typer.Option(
        None,
        "--token-file",
        help="Only with --workload oidc: the token's file. Default: QOD_WORKLOAD_TOKEN_FILE (or "
        "the profile's workload_token_file), which other kinds and a piped proof ignore.",
    ),
):
    """Say which issuer, identity, mapping and user a proof resolves to, or why it is refused.
    Without --workload, reads a proof piped on stdin. Nothing opens and the proof is not printed.
    The proof goes only to an https manager URL, or a plain http one on this host."""
    # Another kind, or a piped proof, reads no token file: an explicit one would be dropped unread.
    if token_file is not None and kind != "oidc":
        raise typer.BadParameter("--token-file is for --workload oidc")
    settings = ctx.obj.settings
    # A proof signs in as its mapped user until it expires: never put one on a network in the
    # clear. Refused before anything is signed or read.
    if not workload.may_carry_proofs(settings.manager_url):
        typer.echo(
            f"error: a workload proof is sent only over HTTPS, or to this host: {settings.manager_url} "
            "is neither. Set QOD_MANAGER_URL (or the profile's manager_url) to the manager's https:// "
            "address, or run the check on the manager's host.",
            err=True,
        )
        raise typer.Exit(1)
    if kind:
        try:
            proof = workload.authorization(
                kind,
                audience=workload.audience_for(
                    kind, audience or settings.workload_audience, settings.edge_host
                ),
                aws_region=region or settings.workload_aws_region,
                token_file=token_file or settings.workload_token_file,
            )
        except Exception as exc:  # the SDKs raise their own types (an expired SSO session)
            typer.echo(f"error: {exc}", err=True)
            raise typer.Exit(1)
    else:
        proof = _piped_proof()
        if not proof:
            raise typer.BadParameter("pass --workload <kind>, or pipe a proof on stdin")
    call(ctx, "POST", "/api/tenant/workload/check", body={"tenant": tenant, "proof": proof})
