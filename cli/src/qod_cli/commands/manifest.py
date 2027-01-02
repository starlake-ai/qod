import hashlib
import secrets

import typer

from ..output import render
from ..registry import covers
from ..rest import ApiError, RestClient
from ._run import call

app = typer.Typer(help="Topology manifest export/import (YAML).")


@app.command()
@covers(
    "GET",
    "/api/manifest/export",
    {"mode": "--mode", "tenant": "--tenant", "tokens": "--with-tokens"},
)
def export(
    ctx: typer.Context,
    out: str = typer.Option(None, "--out", help="File path; omit = stdout."),
    mode: str = typer.Option(None, "--mode", help="rbac: only one tenant's roles and groups."),
    tenant: str = typer.Option(None, "--tenant", help="The tenant, with --mode rbac."),
    with_tokens: bool = typer.Option(
        False,
        "--with-tokens",
        help="Include the hashes of the users' personal access tokens: the tokens then work "
        "wherever this file is imported. Tokens that never expire and tokens made from another "
        "token are left out.",
    ),
):
    """Export the whole control-plane topology as YAML."""
    if with_tokens and mode is not None:
        raise typer.BadParameter("--with-tokens does not apply with --mode: only a full export has users")
    params = {"mode": mode, "tenant": tenant}
    if with_tokens:
        params["tokens"] = "true"
    try:
        text = RestClient(ctx.obj.settings).request(
            "GET", "/api/manifest/export", params=params, text=True
        )
    except ApiError as exc:
        typer.echo(f"error: {exc}", err=True)
        raise typer.Exit(1)
    if out is None:
        typer.echo(text, nl=False)
    else:
        with open(out, "w") as f:
            f.write(text)
        typer.echo(f"wrote {out}", err=True)


@app.command("import")
@covers(
    "POST",
    "/api/manifest/import",
    {"body": "FILE", "mode": "--mode", "tenant": "--tenant"},
)
def import_(
    ctx: typer.Context,
    file: typer.FileText = typer.Argument(..., help="Manifest YAML file, or - for stdin."),
    mode: str = typer.Option(
        None,
        "--mode",
        help="rbac: make one tenant's custom roles and groups exactly this file.",
    ),
    tenant: str = typer.Option(None, "--tenant", help="The tenant, with --mode rbac."),
):
    """Import a topology manifest (YAML) into the control plane."""
    call(
        ctx,
        "POST",
        "/api/manifest/import",
        params={"mode": mode, "tenant": tenant},
        body=file.read(),
    )


@app.command()
def token(ctx: typer.Context):
    """Make a personal access token for a manifest user. It is printed ONCE; store it now.

    Asks no manager. Put `tokenHash` in the manifest under the user's `tokens`, with a `name` and an
    `expiresAt`, and give the token itself to whoever uses it.
    """
    value = "qod_pat_" + secrets.token_urlsafe(32)
    render(
        {"token": value, "tokenHash": hashlib.sha256(value.encode()).hexdigest()},
        ctx.obj.json_output,
    )
