"""`qod tenant export-destination ...`: a tenant's export destinations, its admins' to manage. The
secret is read from stdin or a prompt, never argv (shell history, `ps`)."""

from __future__ import annotations

import sys

import httpx
import typer

from ..output import print_fields, print_rows, show
from ..registry import covers
from ._run import call, call_once

app = typer.Typer(
    help="Export destinations: the object-store folders a tenant's query exports go to, each with "
    "keys that may write there, and read there for download links."
)

_TENANT = typer.Argument(..., metavar="TENANT", help="The tenant's id.")
_NAME = typer.Argument(..., metavar="NAME", help="The destination's name.")
_SECRET_STDIN = typer.Option(False, "--secret-stdin", help="Read the secret access key from stdin.")
_SECRET_PROMPT = typer.Option(
    False, "--secret-prompt", help="Prompt for the secret access key (hidden, confirmed)."
)

_ENDPOINT = (
    "host[:port] (http:// for plain HTTP): only one the operator allows (QOD_USER_S3_ALLOWED_ENDPOINTS); "
    "none for AWS."
)
_LINK_SECONDS = "How long a download link lives, in seconds; 0 for no links."
_SIGNED_IN_LINKS = (
    "Whether a link opens only for the user who ran the export, signed in to the console, in place of one "
    "that anyone holding it may use; not with a --link-seconds above 0. A script that fetches the URL of "
    "`qod export link` stops working: move it to `qod export download` first."
)

# For a write that tries the keys: the manager makes three calls on the store, each ended after 5
# minutes, and then answers.
_KEYS_TRIED = httpx.Timeout(30.0, read=20 * 60)

_COLUMNS = [
    "name",
    "location",
    "accessKeyId",
    "region",
    "endpoint",
    "urlStyle",
    "maxBytes",
    "linkSeconds",
    "signedInLinks",
    "updatedAt",
    "createdBy",
]


def _read_secret(stdin: bool, prompt: bool) -> str | None:
    """The secret access key, from stdin or a confirmed prompt; None when neither was asked for."""
    if stdin and prompt:
        raise typer.BadParameter("pass exactly one of --secret-stdin / --secret-prompt")
    if stdin:
        value = sys.stdin.read().rstrip("\r\n")
    elif prompt:
        value = typer.prompt("Secret access key", hide_input=True, confirmation_prompt=True)
    else:
        return None
    if not value.strip():
        raise typer.BadParameter("the secret access key read is blank")
    return value


def _link_life(signed_in_links: bool | None, link_seconds: int | None) -> int | None:
    """The life of the links to send: 0 with --signed-in-links, unless one was given. A manager of an
    earlier release ignores the sign-in and answers 200 all the same; with the 0 it gives no links,
    where it would go on giving ones that anyone may use."""
    return 0 if signed_in_links and link_seconds is None else link_seconds


def _write(
    ctx: typer.Context, verb: str, tenant: str, name: str, timeout: httpx.Timeout | None = None, **given
) -> None:
    """Sends the write `verb` with the fields that were given, once, and shows the destination it
    answered."""
    answer = call_once(
        ctx,
        f"/api/tenant/export-destination/{verb}",
        {"tenant": tenant, "name": name, **{k: v for k, v in given.items() if v is not None}},
        f"the change may have been made: look with `qod tenant export-destination list {tenant}`",
        timeout,
    )
    show(answer, ctx.obj.json_output, print_fields)


@app.command("list")
@covers("POST", "/api/tenant/export-destination/list", {"tenant": "TENANT"})
def list_destinations(ctx: typer.Context, tenant: str = _TENANT):
    """The tenant's destinations, with their key ids and never a secret. The manager's own limits
    apply on top of the ones shown: the lower counts."""
    answer = call(ctx, "POST", "/api/tenant/export-destination/list", body={"tenant": tenant}, quiet=True)
    show(answer, ctx.obj.json_output, lambda found: print_rows(found["destinations"], _COLUMNS))


@app.command("add")
@covers(
    "POST",
    "/api/tenant/export-destination/add",
    {
        "tenant": "TENANT",
        "name": "NAME",
        "location": "LOCATION",
        "accessKeyId": "--access-key-id",
        "secretAccessKey": "--secret-stdin/--secret-prompt",
        "region": "--region",
        "endpoint": "--endpoint",
        "urlStyle": "--url-style",
        "maxBytes": "--max-bytes",
        "linkSeconds": "--link-seconds",
        "signedInLinks": "--signed-in-links/--no-signed-in-links",
    },
)
def add(
    ctx: typer.Context,
    tenant: str = _TENANT,
    name: str = _NAME,
    location: str = typer.Argument(
        ..., metavar="LOCATION", help="s3://<bucket>/<folder>/, never a bucket's root."
    ),
    access_key_id: str = typer.Option(..., "--access-key-id", help="The access key id."),
    secret_stdin: bool = _SECRET_STDIN,
    secret_prompt: bool = _SECRET_PROMPT,
    region: str = typer.Option(
        None, "--region", help="The bucket's region; AWS needs it outside us-east-1."
    ),
    endpoint: str = typer.Option(None, "--endpoint", help=_ENDPOINT),
    url_style: str = typer.Option(None, "--url-style", help="path or vhost."),
    max_bytes: int = typer.Option(
        None, "--max-bytes", help="The largest file, in bytes; the manager's own limit by default."
    ),
    link_seconds: int = typer.Option(
        None,
        "--link-seconds",
        help=f"{_LINK_SECONDS} By default 900, or the manager's maximum when lower; 0 with "
        "--signed-in-links.",
    ),
    signed_in_links: bool = typer.Option(
        None, "--signed-in-links/--no-signed-in-links", help=_SIGNED_IN_LINKS
    ),
):
    """Add a destination. The manager checks the keys by uploading one byte in an upload it then
    aborts."""
    secret = _read_secret(secret_stdin, secret_prompt)
    if secret is None:
        raise typer.BadParameter("pass exactly one of --secret-stdin / --secret-prompt")
    _write(
        ctx,
        "add",
        tenant,
        name,
        _KEYS_TRIED,
        location=location,
        accessKeyId=access_key_id,
        secretAccessKey=secret,
        region=region,
        endpoint=endpoint,
        urlStyle=url_style,
        maxBytes=max_bytes,
        linkSeconds=_link_life(signed_in_links, link_seconds),
        signedInLinks=signed_in_links,
    )


@app.command("update")
@covers(
    "POST",
    "/api/tenant/export-destination/update",
    {
        "tenant": "TENANT",
        "name": "NAME",
        "location": "--location",
        "accessKeyId": "--access-key-id",
        "secretAccessKey": "--secret-stdin/--secret-prompt",
        "region": "--region",
        "endpoint": "--endpoint",
        "urlStyle": "--url-style",
        "maxBytes": "--max-bytes",
        "linkSeconds": "--link-seconds",
        "signedInLinks": "--signed-in-links/--no-signed-in-links",
    },
)
def update(
    ctx: typer.Context,
    tenant: str = _TENANT,
    name: str = _NAME,
    location: str = typer.Option(None, "--location", help="s3://<bucket>/<folder>/, never a bucket's root."),
    access_key_id: str = typer.Option(None, "--access-key-id", help="The access key id."),
    secret_stdin: bool = _SECRET_STDIN,
    secret_prompt: bool = _SECRET_PROMPT,
    region: str = typer.Option(None, "--region", help="The bucket's region; empty clears it."),
    endpoint: str = typer.Option(None, "--endpoint", help=f"{_ENDPOINT} Empty clears it."),
    url_style: str = typer.Option(None, "--url-style", help="path or vhost; empty clears it."),
    max_bytes: int = typer.Option(
        None, "--max-bytes", help="The largest file, in bytes; 0 clears it, for the manager's own limit."
    ),
    link_seconds: int = typer.Option(None, "--link-seconds", help=_LINK_SECONDS),
    signed_in_links: bool = typer.Option(
        None,
        "--signed-in-links/--no-signed-in-links",
        help=f"{_SIGNED_IN_LINKS} Turned off, the destination gives no links until --link-seconds is set.",
    ),
):
    """Change a destination; what is left out stays as it is. A change of the location, endpoint,
    region, URL style or key id needs the secret again. After any change, exports running there
    publish nothing, unless already completing."""
    given = {
        "location": location,
        "accessKeyId": access_key_id,
        "region": region,
        "endpoint": endpoint,
        "urlStyle": url_style,
        "maxBytes": max_bytes,
        "linkSeconds": _link_life(signed_in_links, link_seconds),
        "signedInLinks": signed_in_links,
    }
    # The manager takes an update with nothing to change for a change, and ends the exports there.
    if not (secret_stdin or secret_prompt) and all(value is None for value in given.values()):
        raise typer.BadParameter("nothing to change: give at least one option")
    secret = _read_secret(secret_stdin, secret_prompt)
    _write(ctx, "update", tenant, name, _KEYS_TRIED, secretAccessKey=secret, **given)


@app.command("remove")
@covers("POST", "/api/tenant/export-destination/remove", {"tenant": "TENANT", "name": "NAME"})
def remove(ctx: typer.Context, tenant: str = _TENANT, name: str = _NAME):
    """Remove a destination. Exports running there publish nothing, unless already completing;
    published files stay, without links."""
    _write(ctx, "remove", tenant, name)
