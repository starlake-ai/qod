# Workload identity for Flight SQL

A workload running under a cloud identity (an AWS IAM role: EKS pod identity or IRSA, an EC2
instance profile, ECS or Lambda task roles, IAM Identity Center; an Azure managed identity or
service principal: a VM, Container Apps, AKS workload identity; a Google Cloud service account:
Cloud Run, Compute Engine, Cloud Functions, GKE workload identity with a bound service account; or
a Kubernetes service account: EKS, GKE, AKS, OVHcloud MKS, any cluster, through a projected
service account token) can open a Flight SQL session with the credentials it already holds, so no
QoD password is stored anywhere. The client sends a proof of who it is, which expires (an AWS proof
at most 60 s after it is signed, an Azure access token after up to 24 hours, a Google ID token
after one hour, a Kubernetes projected token after the `expirationSeconds` its pod sets or, by
default, one hour); the manager has it verified (by AWS STS, against the signing keys Microsoft
Entra or Google publishes, or against the keys the cluster publishes or the keys the issuer holds),
finds the tenant user that identity is mapped to, and opens an ordinary session as that user: the
user's roles, pool grants and policies apply, and the sign-in's audit row names both the user and
the cloud identity.

ADBC is the supported client.

## Configure the manager

Workload identity is on by default (`QOD_WORKLOAD_IDENTITY_ENABLED=false` turns sign-in off; tenant
admins can still manage issuers and mappings). It needs:

- **Flight SQL over TLS** (the default) with a certificate the clients trust. A proof is refused on
  a plain-text edge.
- **An audience unique to this deployment**, usually the Flight SQL host name clients connect to:
  `QOD_WORKLOAD_AUDIENCE=warehouse.example.com`, the same on every replica. An issuer can carry its
  own audience instead. A proof must name the audience its issuer takes (the issuer's own, else the
  deployment's), so a proof made for another service alone is useless here. An AWS proof signs
  exactly one audience, and Entra and Google issue a token for one audience, but a token of an oidc
  issuer (Kubernetes, or any OpenID Connect issuer) may list several: one that lists another
  audience besides this one is refused (`wrong_audience`), since each service it lists holds a
  token that would sign in here (see the Kubernetes section). While the deployment sets
  none, creating or updating an issuer without one is refused (`audience_required`); an issuer left
  with neither (the deployment's audience removed later, or a manifest import) refuses every
  sign-in, and the manager logs one WARN for it.
- **Outbound HTTPS from every manager replica to STS** in the regions the tenants trust
  (`https://sts.<region>.amazonaws.com/`, `amazonaws.com.cn` in China, `amazonaws.eu` in the
  European Sovereign Cloud), to `https://login.microsoftonline.com/` for Azure issuers, to
  `https://www.googleapis.com/` for Google Cloud issuers, and, for an oidc issuer that reads its
  keys from its discovery document, to the issuer URL's host and to the host of the `jwks_uri` that
  document names. A tenant admin chooses those two, so the manager asks them only when they resolve
  to public addresses, redirects included, or are listed in `QOD_AUTH_PRIVATE_ISSUER_HOSTS`
  (comma-separated host names, the setting a tenant's SSO issuer follows too).

`QOD_WORKLOAD_AWS_REGIONS` (comma-separated) pre-fills the regions of a new issuer in the console,
and `quack-flightsql.workloadIdentity.presets` (a list of `{ name, kind, config, audience }` in a
configuration file, `config` being `{ regions = [...] }` for aws, `{ entraTenantId = "..." }` for
azure, `{}` for gcp and `{ issuerUrl = "https://..." }` for oidc) offers ready-made issuers there;
neither registers anything.
The manager refuses to start when `QOD_WORKLOAD_AUDIENCE`, `QOD_WORKLOAD_AWS_REGIONS` or a preset
is not one an issuer could take.

Workload sign-in does not count as a Flight SQL authenticator: the manager still needs a password
backend or a bearer provider to boot.

## Trust a partition's regions and map roles (tenant admins)

An **issuer** is what a tenant trusts: for AWS, the regions whose STS may vouch for a caller, 1 to
32 regions of one partition (`aws`, `aws-cn`, `aws-us-gov` or `aws-eusc`). It names no account: a
mapping's role ARN pins the account. A tenant holds at most one issuer per partition. A **mapping**
pairs a role with a user of the tenant.

```sh
qod tenant workload issuer add acme corp-aws --kind aws --region us-east-1 --region eu-west-3
qod tenant workload mapping add acme corp-aws arn:aws:iam::123456789012:role/Loader --user loader
```

The console does the same under Tenant > Workload identities, and checks a proof there too. Change
an issuer's regions or audience with `qod tenant workload issuer update` (its regions stay in its
partition); removing an issuer removes its mappings.

A mapping names a role ARN (`arn:aws:iam::<account>:role/<name>`; an IAM path in it is dropped), or
the assumed-role ARN that `aws sts get-caller-identity` prints on the workload. For an IAM Identity
Center permission set, that is its `AWSReservedSSO_<set>_<suffix>` role, suffix included. The role
must be in the issuer's partition, and its name is stored lowercased, as IAM role names are unique
ignoring case. Every session of the role signs in as that one user: map separate roles when access
or audit must differ. Only roles sign in: an IAM user or the account root is refused.

Removing a mapping or its issuer, revoking the user's grants or disabling the user takes effect at
the session's next statement.

## Trust an Entra tenant and map its identities (Azure)

An Azure workload signs in with a Microsoft Entra access token for an app registration of your
own, the resource whose audience the issuer names. Entra issues that token in the workload's own
directory (Entra tenant). Register the app once per directory whose workloads sign in, or once as
a multi-tenant app, which needs a service principal in each directory other than its own whose
workloads sign in (`az ad sp create --id <client id>` there), else their clients fail
(`AADSTS500011`) before QoD sees anything. A multi-tenant app is one registered for accounts in
any organizational directory (`az ad app create ... --sign-in-audience AzureADMultipleOrgs`, or the
portal's Supported account types), and its Application ID URI must use a verified domain of its
directory or be `api://<client id>`. Each issuer's `--audience` names the app as that directory's
tokens carry it, its App ID URI or its client id (step 2). To register it:

1. In Entra ID, register an application (no redirect URI) and give it an Application ID URI
   (Expose an API). `api://<client id>`, which the portal suggests, always works; a URI of your
   own, for example `api://warehouse.example.com`, must contain a verified domain of the
   directory, its tenant id or the app's client id under the directory's default policy. From the
   CLI: `az ad app create --display-name <name> --identifier-uris api://warehouse.example.com`,
   then `az ad sp create --id <client id>` (the portal creates that service principal itself; it
   holds the app's enterprise application settings). Keep the app without redirect URIs and with
   public client flows off: an ID token issued to the app would carry the same `iss`, `aud`, `tid`
   and `oid` as an access token for it.
2. Choose the token version, the manifest's `api.requestedAccessTokenVersion`: `2` puts the app's
   client id in the token's audience, whatever the workload asked for; `null` (the default) or `1`
   the App ID URI the workload asked for. The issuer's audience on QoD must be that value, and the
   workload asks for the same one: the App ID URI with v1 tokens, the client id with v2 tokens.
   Set it in the portal's manifest editor, or through Microsoft Graph, which names the app by its
   object id, not its client id:

   ```sh
   OBJECT_ID=$(az ad app show --id <client id> --query id -o tsv)
   az rest --method PATCH --uri "https://graph.microsoft.com/v1.0/applications/$OBJECT_ID" \
     --headers Content-Type=application/json --body '{"api":{"requestedAccessTokenVersion":2}}'
   ```

   After a change of version, a managed identity is still handed the token it holds for the
   resource it asks for, for up to 24 hours: ask by the value the new version expects (the client
   id for v2), or wait for that token to expire.

Then a tenant admin adds the issuer and maps each identity by its object id:

```sh
qod tenant workload issuer add acme corp-azure --kind azure \
  --entra-tenant-id <directory (tenant) id> --audience api://warehouse.example.com
qod tenant workload mapping add acme corp-azure <object id> --user loader
```

Give an azure issuer its own `--audience`: without one it takes the deployment's
(`QOD_WORKLOAD_AUDIENCE`, usually the Flight SQL host name), which an Entra token never carries
unless that value is the app's App ID URI or client id, so every sign-in through it would fail
(`wrong_audience`). A tenant holds at most one issuer per Entra tenant;
`qod tenant workload issuer update --audience` changes its audience, and its Entra tenant never
changes (remove the issuer and add another).

The subject is the identity's object (principal) id, a GUID, never an app registration's
application (client) id:

- a user-assigned managed identity:
  `az identity show --name <identity> --resource-group <group> --query principalId -o tsv`;
- a system-assigned one, the resource's identity, for example a VM's:
  `az vm identity show --name <vm> --resource-group <group> --query principalId -o tsv`;
- a service principal: `az ad sp show --id <app id> --query id -o tsv`.

QoD fetches the Entra tenant's signing keys from
`https://login.microsoftonline.com/<tenant id>/discovery/v2.0/keys` only, so the manager needs
egress to that host.

On the workload, `pip install 'qod[azure]'`, set `QOD_WORKLOAD_AUDIENCE` to the same audience (or
the profile's `workload_audience`: an Azure proof has no default audience), and run
`qod sql --workload azure ...` or pass `qod_cli.workload.authorization("azure", audience=...)` to
ADBC. The token comes from `DefaultAzureCredential`: a VM's or Container App's managed identity
(`AZURE_CLIENT_ID` picks one when a resource has several user-assigned identities), AKS workload
identity, the environment's service principal, or a developer's `az login`. For `az login`, the app
registration must pre-authorize the Azure CLI, client id `04b07795-8ddb-461a-bbee-02f9e1bf7b46`
(Expose an API, Authorized client applications, which needs a scope of the app's own), the
mapping names the developer's own object id (`az ad signed-in-user show --query id -o tsv`), and
the sign-in's audit row names that Azure CLI client id as the caller.

## Trust Google Cloud and map its service accounts

A Google Cloud workload signs in with an ID token Google signs for its service account, for the
audience the workload asks for. Google signs every service account's tokens with one key set, so
a gcp issuer names no project: it trusts Google, and the mappings say which service accounts sign
in. A tenant holds one gcp issuer.

```sh
qod tenant workload issuer add acme corp-gcp --kind gcp
qod tenant workload mapping add acme corp-gcp <unique id> --user loader
```

The issuer takes the deployment's audience (`QOD_WORKLOAD_AUDIENCE`, usually the Flight SQL host
name) unless `--audience` names another; the workload asks for the same value, which the qod
client does by default.

The subject is the service account's unique id, its digits, never its email: an email can name
another account once the first is deleted and a new one takes its name.

```sh
gcloud iam service-accounts describe loader@acme-prod.iam.gserviceaccount.com \
  --format='value(uniqueId)'
```

QoD fetches Google's signing keys from `https://www.googleapis.com/oauth2/v3/certs` only, so the
manager needs egress to that host.

On the workload, `pip install 'qod[gcp]'` and run `qod sql --workload gcp ...`, or pass
`qod_cli.workload.authorization("gcp", audience=...)` to ADBC. The token comes from google-auth's
`fetch_id_token`: the metadata server of Compute Engine, Cloud Run, Cloud Functions or GKE (GKE
workload identity needs the Kubernetes service account bound to a Google service account; a
Kubernetes service account used as a principal directly has no ID token there), or
`GOOGLE_APPLICATION_CREDENTIALS` naming a service account key file. A gcloud user login cannot
mint an ID token for another audience.

A developer signs in as a service account they may impersonate (the Service Account OpenID
Connect Identity Token Creator role, `roles/iam.serviceAccountOpenIdTokenCreator`, on it) with
`gcloud auth application-default login --impersonate-service-account <email>`, then sets
`GOOGLE_APPLICATION_CREDENTIALS` to the file it writes
(`~/.config/gcloud/application_default_credentials.json`, or
`%APPDATA%\gcloud\application_default_credentials.json` on Windows): `fetch_id_token` reads only
the file that variable names, never gcloud's default file on its own. The mapping names that
service account's unique id.

## Trust a Kubernetes cluster and map its service accounts

A pod signs in with a projected service account token: kubelet writes it to a file in the pod,
signed by the cluster for the audience the pod spec names, and renews it before it expires. An
oidc issuer trusts one cluster, named by its service account issuer URL, which the cluster's
tokens carry as `iss`: register it exactly as they carry it, a trailing `/` included (AKS writes
one).

```sh
kubectl get --raw /.well-known/openid-configuration   # prints the issuer URL as "issuer"
```

On EKS, GKE and AKS the cluster publishes its keys, and QoD reads them from the issuer's discovery
document (`<issuer URL>/.well-known/openid-configuration`, one trailing `/` of the URL dropped
first, then the `jwks_uri` it names), so the manager needs HTTPS egress to that host, and to the
`jwks_uri`'s when it names another. The document must name the issuer URL exactly as its `issuer`
and an `https://` `jwks_uri`; a replica keeps that `jwks_uri` a day, and a read that failed 10 s.

```sh
qod tenant workload issuer add acme prod-eks --kind oidc \
  --issuer-url https://oidc.eks.eu-west-3.amazonaws.com/id/0123456789ABCDEF0123456789ABCDEF
qod tenant workload mapping add acme prod-eks system:serviceaccount:etl:loader --user loader
```

| Cluster | Issuer URL | How to read it |
|---|---|---|
| Amazon EKS | `https://oidc.eks.<region>.amazonaws.com/id/<id>` | `aws eks describe-cluster --name <cluster> --query cluster.identity.oidc.issuer --output text` |
| Google GKE | `https://container.googleapis.com/v1/projects/<project>/locations/<location>/clusters/<cluster>` | `kubectl get --raw /.well-known/openid-configuration` |
| Azure AKS | `https://<region>.oic.prod-aks.azure.com/<tenant id>/<id>/` (turn it on with `az aks update --enable-oidc-issuer`) | `az aks show --name <cluster> --resource-group <group> --query oidcIssuerProfile.issuerUrl -o tsv` |

The console's Add issuer (Tenant > Workload identities) starts from a Kubernetes preset for each,
and one for another cluster, which say where to read the URL.

A self-managed API server (kubeadm, k3s and the like) answers its discovery endpoints
(`/.well-known/openid-configuration`, `/openid/v1/jwks`) only to authenticated callers by default:
the `system:service-account-issuer-discovery` ClusterRole is bound to service accounts alone. The
manager sends no credential, so such a cluster fails as `keys_unavailable` even when the manager
reaches it, and the manager log reads `JWKS read failed: HTTP 401` or `HTTP 403`, for the discovery
read too. That is a WARN line, and the manager logs WARN lines (this guide's others included) only
with `QOD_LOG_LEVEL=WARN` or a lower level: the default, `ERROR`, shows none. Either the cluster
admin allows unauthenticated discovery, which is their choice:

```sh
kubectl create clusterrolebinding qod-oidc-discovery \
  --clusterrole=system:service-account-issuer-discovery --group=system:unauthenticated
```

or the issuer holds the cluster's keys, as it must for a cluster whose discovery document the
manager cannot reach over HTTPS with a certificate it trusts (on premises, a private API server,
the default issuer `https://kubernetes.default.svc.cluster.local`, which OVHcloud Managed
Kubernetes keeps). A host that resolves to a private
address is not asked unless the manager's operator lists it in `QOD_AUTH_PRIVATE_ISSUER_HOSTS` (the
`jwks_uri`'s host too), which the manager log says at ERROR; an issuer holding its keys needs no
listing:

```sh
kubectl get --raw /openid/v1/jwks > prod-jwks.json
qod tenant workload issuer add acme prod-k8s --kind oidc \
  --issuer-url https://kubernetes.default.svc.cluster.local --jwks-file prod-jwks.json
```

Those keys stay as given: when the cluster rotates its service account signing key, tokens signed
with the new key are refused (`bad_signature`) until you replace them (the issuer's Edit in the
console's Tenant > Workload identities, or `qod tenant workload issuer update acme prod-k8s
--issuer-url <url> --jwks-file <file>`; an update replaces the whole config, so name the URL
again, and `--issuer-url` without `--jwks-file` drops the keys, which are then read from the
discovery document, as an Edit whose Signing keys field is left empty does). A key they hold also
keeps verifying after the cluster retires it, until they are replaced (see Security). Only public
RSA keys of 2048 bits or more and EC keys on P-256, P-384 or P-521 are taken, their `use` `sig` or
absent, at most 50 KiB in all. A set holding any other key (an `oct` or `OKP` key, an RSA key under
2048 bits, an EC key on another curve, a private key, a key whose `use` is not `sig`) is refused
whole, `invalid_config`; only a key of a type the manager does not know at all is dropped, and the
set must still hold one. The issuer keeps the `keys` alone, and any other member of the file is
dropped.

A tenant holds one issuer per issuer URL, the host's letter case and one trailing `/` aside (the
path's case counts), and an update, the console's Edit included, may change only those two
(`issuer_key_fixed` otherwise): two clusters that share one URL (the default
`https://kubernetes.default.svc.cluster.local` of kubeadm, k3s and OVHcloud MKS) need distinct
`--service-account-issuer` values to be trusted by one tenant.

The subject is the token's `sub`, `system:serviceaccount:<namespace>:<service account>`, exactly
as the cluster writes it. The pod mounts a token for the deployment's audience (or the issuer's
own, `--audience`):

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: loader
  namespace: etl
spec:
  serviceAccountName: loader
  containers:
    - name: loader
      image: python:3.12-slim
      env:
        - name: QOD_WORKLOAD
          value: oidc
        - name: QOD_WORKLOAD_TOKEN_FILE
          value: /var/run/secrets/qod/token
        - name: QOD_HOST
          value: warehouse.example.com
      volumeMounts:
        - name: qod-token
          mountPath: /var/run/secrets/qod
          readOnly: true
  volumes:
    - name: qod-token
      projected:
        sources:
          - serviceAccountToken:
              audience: warehouse.example.com
              expirationSeconds: 3600
              path: token
```

Never use the default service account token (`/var/run/secrets/kubernetes.io/serviceaccount/token`):
its audience is the Kubernetes API server, and whoever holds it acts as the service account
against the cluster. Mount a token for this deployment's audience alone, as above: a projected
`serviceAccountToken` names one `audience`, and a token minted for several (`kubectl create token`
with `--audience` repeated, or the TokenRequest API) is refused, as each other service it lists
could sign in here with it. The qod client refuses to send a token whose `aud` is not the audience
it signs in for, alone.

The oidc kind trusts any OpenID Connect issuer the same way: an `https://` URL with a host and no
user, query or fragment, at most 2048 characters, which its tokens carry exactly as `iss`, their
`sub` (1 to 1024 characters) being the subject. A URL on `login.microsoftonline.com`,
`sts.windows.net` or `accounts.google.com` (one trailing `.` on the host counts as none) is refused
(`invalid_config: tokens of <host> are verified by the <kind> kind: register an issuer of that
kind`): an azure or a gcp issuer verifies those tokens.

## Connect from a client

```sh
pip install 'qod[aws]'
AWS_PROFILE=engineering QOD_HOST=warehouse.example.com \
  qod sql --workload aws --tenant acme --pool analytics 'SELECT 1'
```

With `--workload aws` the client takes the credentials from the AWS SDK's chain and the region
from `QOD_WORKLOAD_AWS_REGION`, else `AWS_REGION`, else the region the AWS SDK resolves
(`AWS_DEFAULT_REGION` or the AWS profile); the region must be one the issuer lists. The audience
is `QOD_WORKLOAD_AUDIENCE`, else the Flight SQL host.

```sh
pip install 'qod[azure]'
QOD_WORKLOAD_AUDIENCE=api://warehouse.example.com QOD_HOST=warehouse.example.com \
  qod sql --workload azure --tenant acme --pool analytics 'SELECT 1'
```

With `--workload azure` the token comes from `DefaultAzureCredential`, and the audience must be set
(`QOD_WORKLOAD_AUDIENCE` or the profile's `workload_audience`): an Azure proof has no default
audience.

```sh
pip install 'qod[gcp]'
QOD_HOST=warehouse.example.com qod sql --workload gcp --tenant acme --pool analytics 'SELECT 1'
```

With `--workload gcp` the audience is `QOD_WORKLOAD_AUDIENCE`, else the Flight SQL host, as for
AWS.

```sh
pip install qod
QOD_WORKLOAD_TOKEN_FILE=/var/run/secrets/qod/token QOD_HOST=warehouse.example.com \
  qod sql --workload oidc --tenant acme --pool analytics 'SELECT 1'
```

With `--workload oidc` the client reads the token from the file `QOD_WORKLOAD_TOKEN_FILE` names
(or the profile's `workload_token_file`) at every sign-in, never from an environment variable, and
the audience is `QOD_WORKLOAD_AUDIENCE`, else the Flight SQL host. It needs no extra, and before it
sends anything it refuses a file that it cannot read, that holds more than 16384 characters or no
JWT, or whose token's `aud` lacks the audience.

Every kind needs TLS and always verifies the edge certificate; set `QOD_TLS_CA_FILE` for a
private CA. A profile in `~/.qod/config.toml` keeps it all:

```toml
[profiles.warehouse]
workload = "aws"
edge_host = "warehouse.example.com"
tenant = "acme"
pool = "analytics"
```

```sh
qod --profile warehouse sql 'SELECT 1'
uv run --project cli --extra aws examples/python/workload_client.py --profile warehouse
QOD_WORKLOAD_AUDIENCE=api://warehouse.example.com uv run --project cli --extra azure \
  examples/python/workload_client.py --profile warehouse --workload azure
uv run --project cli --extra gcp \
  examples/python/workload_client.py --profile warehouse --workload gcp
QOD_WORKLOAD_TOKEN_FILE=/var/run/secrets/qod/token uv run --project cli \
  examples/python/workload_client.py --profile warehouse --workload oidc
```

The example script signs with the kind its `--workload` names (`aws` unless told otherwise),
whatever the profile says. `workload_audience`, `workload_aws_region` and `workload_token_file`
set the audience, the region and the token file in a profile. To sign in with a password on a
profile that names a workload, pass `--workload ""` or set `QOD_WORKLOAD=` (empty).

From your own Python code, without the profile:

```python
import adbc_driver_flightsql.dbapi as flight_sql
from adbc_driver_flightsql import DatabaseOptions
from qod_cli.workload import authorization

header = DatabaseOptions.RPC_CALL_HEADER_PREFIX.value
conn = flight_sql.connect(
    uri="grpc+tls://warehouse.example.com:31338",
    db_kwargs={
        DatabaseOptions.AUTHORIZATION_HEADER.value: authorization("aws", audience="warehouse.example.com"),
        header + "tenant": "acme",
        header + "pool": "analytics",
    },
    autocommit=True,
)
```

For Azure, the header is `authorization("azure", audience="api://warehouse.example.com")`. For
Google Cloud, `authorization("gcp", audience="warehouse.example.com")`. For a Kubernetes pod,
`authorization("oidc", audience="warehouse.example.com", token_file="/var/run/secrets/qod/token")`.

A proof is checked once, when the connection opens; the manager answers with a session bearer, which
the driver sends on every later call, and the session then runs until the edge's session lifetime
ends (`QOD_SESSION_TTL_SEC`, default 3600 s after the sign-in; see Security for what ends it sooner).
Opening another connection signs a fresh proof.

## When a sign-in is refused

Every proof refused for what it holds or whom it names gets the same answer, `UNAUTHENTICATED`
with `invalid, expired or unmapped workload identity proof`, so that a caller learns nothing about
the tenant's issuers and mappings; the manager logs the reason at DEBUG. A tenant admin sees the
exact reason with:

```sh
qod tenant workload check acme --workload aws        # signs here with the local AWS credentials
qod tenant workload check acme --workload azure --audience api://warehouse.example.com
qod tenant workload check acme --workload gcp        # the audience defaults to the edge host
(umask 077; kubectl exec -n etl loader -- cat /var/run/secrets/qod/token > token)
qod tenant workload check acme --workload oidc --token-file token   # then delete the file
qod tenant workload check acme < proof.txt            # or reads a proof piped on stdin
```

which answers with the issuer, the identity (a role, an object id, a unique id or a `sub`), the
mapping and the user the proof resolves to, or the reason it fails (an expired proof, a region the
issuer does not list, no audience, a proof STS refuses (one signed for another audience), an
identity no mapping names, a disabled user, ...). For an Azure, a Google or a Kubernetes token it
can also answer:

- `bad_signature`: the signature does not verify against the issuer's published keys, or the
  token is signed with an algorithm other than RS256/384/512 or ES256/384/512; for an oidc issuer
  holding its keys, the cluster may have rotated its signing key: replace them.
- `wrong_audience`, the usual one: the token's `aud` is not the issuer's audience. An Azure v2
  token carries the app registration's client id, a v1 token the App ID URI the workload asked
  for; a Google token the audience the workload asked for (`QOD_WORKLOAD_AUDIENCE`, else the
  Flight SQL host); a Kubernetes token the audience of its projected volume
  (`serviceAccountToken.audience`). Make the issuer's audience (or the deployment's
  `QOD_WORKLOAD_AUDIENCE` when the issuer names none) and the audience the workload requests the
  same. An oidc token must name that audience alone: one that lists another too is refused.
- `missing_claim`: the token has no expiry (`exp`); for Azure no object id (`oid`) or tenant id
  (`tid`); for Google no subject (`sub`) of digits, a service account's unique id; for oidc no
  subject (`sub`) of 1 to 1024 characters with no control character and no surrounding space.
- `tenant_mismatch`: the token's `tid` is not the issuer's Entra tenant (Azure).
- `issuer_mismatch`: the token's `iss` is not the oidc issuer's URL exactly (the case of its host,
  or a trailing `/`). Set the issuer's URL to the `iss` the cluster's tokens carry: the issuer's
  Edit in the console, which opens with the issuer's keys filled in and so keeps them, or `qod
  tenant workload issuer update acme <issuer> --issuer-url <iss>`, which replaces the whole config:
  give `--jwks-file` again when the issuer holds its keys, else they are dropped and read from the
  discovery document.
- `keys_unavailable`: the issuer's signing keys could not be fetched (retry): Google's from
  `www.googleapis.com`, or Microsoft's from `login.microsoftonline.com`, where an Entra tenant id
  Microsoft does not know fails too: check it; an oidc issuer's from its discovery document, which
  the manager must reach over HTTPS with a certificate it trusts, on public addresses unless
  `QOD_AUTH_PRIVATE_ISSUER_HOSTS` lists the host, and whose `issuer` must be the
  issuer URL exactly: otherwise give the issuer its keys (the issuer's Edit in the console, or
  `--jwks-file`). The manager logs a WARN for a discovery document it refuses, naming the issuer
  URL and quoting nothing of the document, and for an issuer whose stored keys do not parse
  (replace them).

For a Kubernetes token, copy the pod's token out as above and check it from your own machine; the
copy is a bearer credential until its `exp` plus 60 s, so the `umask 077` creates it readable by
you alone; delete it once checked. The same check also runs in the pod (`--token-file
/var/run/secrets/qod/token`). Give a token with `--token-file`: a proof piped on stdin, or pasted
on the console's Check a proof card, is the whole proof, `qod_wi_v1_jwt_<token>` (a leading
`Bearer ` is dropped), so a bare token pasted or piped there reads `malformed_proof`. Before it
sends anything, `--workload oidc` refuses a token whose `aud` is not, alone, the audience it checks for:
`--audience`, else this machine's `QOD_WORKLOAD_AUDIENCE` (or the profile's `workload_audience`),
else the profile's edge host. From a machine whose settings differ from the workload's, pass
`--audience <the issuer's effective audience>` (its own, else the deployment's
`QOD_WORKLOAD_AUDIENCE`).

The check opens no session and does not look at the pool. It sends the proof to the manager's REST
API, so the CLI sends it only to an `https://` manager URL or a plain `http://` one on the same host
(`localhost`, 127.0.0.0/8, `::1`), and refuses any other before it signs or reads a proof; the
console's Tenant > Workload identities checks a pasted proof only when the console itself is open
over HTTPS or on that host.

The other answers:

- A request the sign-in cannot take says what is wrong, as `UNAUTHENTICATED`: an edge without TLS,
  the `superuser` header, no `tenant` or `pool` header, sign-in turned off, or (once the proof
  signed in) a pool the tenant does not have.
- `UNAVAILABLE`, `the workload identity proof could not be verified right now; retry`: STS could not
  be reached, answered with a server error or throttled the manager, or the manager already has as
  many STS calls in flight as it allows; for an Azure, a Google or a Kubernetes token, the issuer's
  signing keys could not be fetched. Retry with a fresh proof. A discovery document the manager
  refuses (it names another issuer, or no `https://` `jwks_uri`) answers so too, and a retry does
  not cure it: a check shows it as `keys_unavailable`, and the manager logs a WARN for it.
- `UNAUTHORIZED`, `permission denied: ...`: the proof signed in, but the mapped user may not use the
  pool (a disabled user, or no grant on the pool), as for any tenant user.

## Security

- An AWS proof is a bearer credential for its window: up to 60 s after its signing time, which may
  be up to 5 minutes ahead of the manager's clock. Whoever holds it within that window opens
  sessions as the mapped user. It travels only over TLS (the check above also takes the loopback
  interface); never log it. Turning on botocore's DEBUG logging (the `botocore.auth` logger) in a
  program that signs proofs logs the canonical request and the signature, from which a proof can be
  rebuilt for its window.
- An Azure token is a bearer credential until its `exp` plus 60 s, the clock skew the manager
  allows, and a managed identity's token lasts up to 24 hours, unlike the 60 s of an AWS proof:
  whoever holds one opens sessions as its mapped user until then. Keep it to TLS and out of logs, as
  the qod CLI does. Apps whose tokens are signed with custom signing keys (claims-mapping policies)
  are not supported, nor are Azure sovereign clouds.
- A Google ID token is a bearer credential until its `exp` (one hour after it is minted) plus
  60 s: whoever holds one opens sessions as its mapped user until then. A Google account's (a
  person's) ID token carries the same issuer: it signs in only if a mapping names its subject, so
  map service accounts' unique ids only.
- A Kubernetes projected token is a bearer credential for its audience until its expiry plus 60 s
  (`expirationSeconds`: an hour by default, 10 minutes at least). Deleting the service account or
  the pod stops neither it nor open sessions (QoD verifies tokens offline, with no TokenReview);
  removing the mapping refuses it at once. A token that also lists another audience is refused:
  whoever runs or breaks into that service could otherwise sign in here as the mapped user.
- Keys an oidc issuer holds verify tokens until they are replaced, whether or not the cluster
  still uses them: a service account signing key the cluster retired, or one stolen from it, still
  signs tokens the manager accepts, for any service account (any `sub`) and with any `exp`, so
  whoever holds it signs in as every user the issuer's mappings name. On a compromise, replace the
  issuer's keys at once, which refuses new sign-ins with the old key but ends no open session, or
  remove the issuer, which also refuses its open sessions at their next statement. An issuer that
  reads its keys from the discovery document stops accepting a key once the cluster no longer
  publishes it, within 5 minutes: each replica reads the key set again at the first sign-in after
  its copy is 5 minutes old (the document, which only names the key set's URL, is kept a day).
  Removing the issuer refuses the key at once there too.
- A workload session, opened from one proof, runs until the edge's session lifetime ends:
  `QOD_SESSION_TTL_SEC` (`quack-flightsql.sessionTtlSec`, default 3600 s) after its sign-in.
  Revoking the role's sessions in AWS (an `aws:TokenIssueTime` deny, deleting the role, changing its
  trust policy), or deleting or disabling the identity in Azure or the service account in Google
  Cloud, ends no open QoD session: removing the mapping or the issuer, disabling the user or
  revoking its grants does, at the session's next statement.
- Deleting or disabling an identity in Azure, or a service account in Google Cloud, does not stop
  new sign-ins with a token Entra or Google already issued either: the manager verifies a token
  offline, against the published keys, so the token signs in until its `exp` plus 60 s. Removing
  its mapping refuses those sign-ins at once.
- The manager checks an AWS proof's shape, date and region before it calls STS, but not its
  signature, which only STS can check. So a forged but well-formed AWS proof naming a tenant with a
  matching issuer makes the manager call STS, and a flood of them (at most 32 STS calls in flight,
  16 to one regional STS host) can slow genuine AWS sign-ins, or get them throttled and answered
  `UNAVAILABLE`, while it lasts; a tenant admin's dry run (`check`, console or CLI) uses the same
  STS exchange pool as sign-in.
- An anonymous caller needs no AWS credentials to tell, with a forged but well-formed proof, from
  the answer's time or from an `UNAVAILABLE` while STS is down, whether a tenant has an AWS issuer
  that accepts the proof's region and has an audience: the manager calls STS only once those checks
  pass. Likewise, a forged token naming an Entra tenant tells, from the answer's time (a fetch of
  the keys the manager does not hold yet) or from an `UNAVAILABLE` while the keys cannot be fetched,
  whether a tenant has an azure issuer for that Entra tenant with an audience. A forged token naming
  Google tells, the same ways, whether a tenant has a gcp issuer with an audience. However many
  forged tokens arrive, a replica refetches an issuer's keys at most twice per 30 s.
- A manager that cannot reach `login.microsoftonline.com` holds every sign-in through an azure
  issuer on that issuer's key set while it tries: a fetch waits up to 5 s, the other sign-ins
  through the issuer up to 15 s, and forged tokens with fresh key ids can keep it so, holding the
  manager's Flight SQL threads. Open egress from every manager replica to
  `login.microsoftonline.com`, or register no azure issuer on a manager without it. The same holds
  for gcp issuers and `www.googleapis.com`.
- An oidc issuer's URL, and so the host the manager reads its discovery document from (and the
  host of the `jwks_uri` that document names), is chosen by a tenant admin. A token naming it,
  forged or not, makes the manager read that document (at most once a day per replica, or once per
  10 s after a failure) and the key set it names (at most twice per 30 s), as a tenant's SSO issuer
  does, from public addresses or hosts `QOD_AUTH_PRIVATE_ISSUER_HOSTS` lists only (each fetch
  resolves the host first, so a DNS rebinding race between the two remains), and through the exchanges the manager shares with every identity provider: 128 at once, and at
  most half of them to any one origin (scheme, host and port). An issuer that hangs holds the
  sign-ins naming it on the manager's Flight SQL threads: the discovery read runs on the sign-in's
  own thread for up to 5 s, every other sign-in naming that URL waiting on it, as may a first read
  of another issuer URL that meets it in the discovery cache (the read runs inside the cache's
  update), then the key set's lock holds them as for Azure above. So forged well-formed tokens
  naming a hanging issuer can stall Flight SQL for every tenant while they last. A tenant admin may
  register several issuers, and issuers on several hanging hosts can take every exchange with
  identity providers: other tenants' SSO sign-ins and azure and gcp key reads are then refused as
  busy meanwhile. The host is the tenant admin's choice, so opening or closing egress is not the
  operator's cure here. Removing the hanging issuer (a superuser or the tenant's admins can) stops
  the reads made for its tenant and touches no other tenant: a token naming an issuer URL its
  tenant holds no issuer for is refused before anything is fetched (another tenant's issuer for the
  same URL still reads it). `QOD_WORKLOAD_IDENTITY_ENABLED=false` turns workload sign-in and the
  check off on the manager for every tenant, before any proof is read. Answer time, or an
  `UNAVAILABLE` while the document cannot be read, tells an anonymous caller whether a tenant has
  an issuer for a URL with an audience. An issuer holding its keys reads nothing.
- A workload session never runs the manager's SQL admin statements (`CREATE USER`, `GRANT`, ...):
  they go to the node as ordinary SQL, as on a personal access token's session.
- The native Quack front door (port 9494) does not take workload proofs.

## Wire format

For a client in another language (the ADBC Flight SQL driver of Go and R takes the same options),
an AWS proof:

1. Presign an HTTPS `GET` to `https://sts.<region>.<partition domain>/` with
   `Action=GetCallerIdentity&Version=2011-06-15`: SigV4 query signing (`AWS4-HMAC-SHA256`), service
   `sts`, the region, `X-Amz-Expires` from 1 to 60, the session token (`X-Amz-Security-Token`) when
   the credentials carry one, and the SHA-256 of the empty body as the payload hash, as botocore
   presigns it. Sign exactly the `host` header and `x-qod-workload-audience: <audience>`. The query
   holds `Action`, `Version` and the parameters SigV4 adds (`X-Amz-Algorithm`, `X-Amz-Credential`,
   `X-Amz-Date`, `X-Amz-Expires`, `X-Amz-SignedHeaders`, `X-Amz-Signature`, and
   `X-Amz-Security-Token` when present), each once, and nothing else. A proof is good until
   `X-Amz-Expires` seconds after its `X-Amz-Date`, which may be up to 5 minutes ahead of the
   manager's clock.
2. Encode the query string (without `?`) as unpadded base64url and send
   `authorization: Bearer qod_wi_v1_aws_<encoded query>` (ADBC database option
   `adbc.flight.sql.authorization_header`; at most 12288 characters from `qod_wi_v1_` on), with the
   call headers `tenant` and `pool` (`adbc.flight.sql.rpc.call_header.tenant`, `...pool`), over TLS.
   A proof is a credential for its window: never log it.
3. The manager answers with a Flight SQL session bearer, which the driver sends on every later call.

The partition domains are in the qod package's `aws-partitions.json`. Checked live against
`sts.us-east-1` in the `aws` partition: sign-in from a role assumed with an IAM user's keys and from
an EC2 instance profile; a session still running statements 90 s after its proof; a refusal at the
session's next statement once its mapping is removed; and the refusals of an account root, a proof
signed for another audience, a region the issuer does not list and an expired proof. An IAM Identity
Center session and the `aws-cn`, `aws-us-gov` and `aws-eusc` partitions have not been tried.

An Azure proof is `qod_wi_v1_jwt_<compact JWS>`: the Entra access token for the issuer's audience
(the scope `<audience>/.default`), as Entra issued it, at most 16384 characters, prefix included.
It is signed with RS256/384/512 or ES256/384/512 and must carry `iss`
(`https://login.microsoftonline.com/<tid>/v2.0` or `https://sts.windows.net/<tid>/`), `exp` (`exp`
and `nbf` are judged with 60 s of skew), `aud`, `tid` and `oid`. Send
`authorization: Bearer qod_wi_v1_jwt_<token>` with the `tenant` and `pool` call headers, over TLS,
as for an AWS proof.

A Google Cloud proof is `qod_wi_v1_jwt_<ID token>`, the token Google signs for the service
account with `aud` the issuer's effective audience (the metadata server's
`/computeMetadata/v1/instance/service-accounts/default/identity?audience=<audience>`, or IAM
`generateIdToken`), at most 16384 characters with the prefix, sent like an Azure proof.

Checked live against Google Cloud (December 2026): a Compute Engine VM's metadata server issues
an RS256 token with `iss` `https://accounts.google.com`, `sub` the service account's unique id and
a lifetime of 3600 s, and Google's discovery document names
`https://www.googleapis.com/oauth2/v3/certs`; `qod sql --workload gcp` signs in from that VM; a
check names `wrong_audience` for another audience and `no_mapping` once the mapping is removed;
`GOOGLE_APPLICATION_CREDENTIALS` naming a key file or the impersonation file signs in, the latter
with only `roles/iam.serviceAccountOpenIdTokenCreator`; and a gcloud user login is refused, whether
left at gcloud's default path or named by the variable. Cloud Run, Cloud Functions and GKE workload
identity have not been tried.

An oidc proof is `qod_wi_v1_jwt_<token>`, the token as its issuer signed it (for Kubernetes, the
projected token file's content, surrounding whitespace removed), at most 16384 characters with the
prefix, signed with RS256/384/512 or ES256/384/512 and carrying `iss` (the issuer URL exactly),
`exp`, `aud` (the issuer's effective audience, alone) and `sub`, sent like an Azure proof.

Checked live against Kubernetes (January 2027), from a pod with a projected token through `qod sql
--workload oidc`: Amazon EKS 1.37, its keys read from the discovery document, and OVHcloud Managed
Kubernetes 1.36, whose issuer is the cluster-internal `https://kubernetes.default.svc.cluster.local`,
so the issuer holds its keys (without them a check reads `keys_unavailable`). On both, a check names
`bad_signature` with another cluster's keys, `issuer_mismatch` with a trailing `/` added to the URL
and `wrong_audience` for a token of two audiences; the client refuses the default service account
token before it sends it; and an open session is refused at its next statement once its mapping is
removed. GKE and AKS have not been tried.
