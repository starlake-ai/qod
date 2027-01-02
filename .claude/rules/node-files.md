---
paths:
  - "native/qod-node/src/**"
  - "scripts/spawn-quack-node.*"
  - "native/qod-node/init-*.txt"
  - "src/main/scala/ai/starlake/quack/edge/authz/location/**"
  - "src/main/scala/ai/starlake/quack/edge/authz/UserS3Credentials.scala"
  - "src/main/scala/ai/starlake/quack/model/UserS3Credential*.scala"
  - "src/main/scala/ai/starlake/quack/ondemand/api/UserS3CredentialHandlers.scala"
  - "src/main/scala/ai/starlake/quack/ondemand/initsql/**"
  - "src/main/scala/ai/starlake/quack/ondemand/runtime/**"
---

# Files, S3 credentials, local folders, extensions and initSql on nodes

Files by path, for non-superusers (decisions 15, 18, 23). **S3 only with keys of the user's own.**
Every user registers credentials for a scope `s3://<bucket>/` or `s3://<bucket>/<prefix>/` (whole
segments, a lowercase bucket, never an access point alias) from their profile session or PAT: REST
`POST /api/profile/s3/list|add|remove` (on the profile allowlist), `qod profile s3 list|add|remove`
(the secret and a session token only from stdin or a prompt), the profile page. Rows are in
`qodstate_user_s3_credential` (Liquibase `0052`, one per user and scope, at most 32 per user:
`too_many_credentials`; the secret write-only, `secretSet` on responses, redacted in `toString` and
logs; not in manifests; deleted with the user). A tenant admin lists and removes their own users'
credentials (`POST /api/user/s3/list|remove`, `TenantScopeCheck`, `qod user s3 list|remove`, the admin
user view), never adds one; MCP lists and removes only (`list_my_s3_credentials`,
`remove_my_s3_credential`). An endpoint other than AWS's own must be listed in
`quack-on-demand.userS3.allowedEndpoints` (`QOD_USER_S3_ALLOWED_ENDPOINTS`: `host[:port]` for TLS,
`http://host[:port]` for plain HTTP; empty means AWS only). A scope at or under a data folder that
counts against the user is refused when added (`400 scope_in_data_folder`) and again at use, through
one function, `LiveLocationRules.foldersAgainst`, at add, in the statement's rules and in the
credentials a replica serves. A folder of a row holding complete keys of its own
(`TenantDb.holdsOwnKeys`, not on the managed store's key nor the manager's own, `QOD_S3_ACCESS_KEY_ID`, its branch's parent holding them too) counts
against the users of that row's tenant only; anything else against every non-superuser: QoD placed,
managed storage or a branch of it, a superuser's row signing with the manager's keys, a local path,
`DataFolders.Unplaced`, a path a row merely states. So do these, whatever the row holds: several rows at
one path when one does not qualify (else each one's tenant), a path a holder left (a drop, keys cleared)
within `RecentMs`, a managed prefix within retention; a store read that fails gives no list, so no
verdict. A location several folders cover is refused if any counts against the user.
`namedDataPathTaken` and `409 data_path_taken` keep the whole set (`LiveLocationRules.dataFolders`),
whoever owns it. A trusted writer's row is judged by `PoolSupervisor.ownFolderTaken` instead, on a
create and on an update that moves its data path: other databases' folders and unpurged managed prefixes
only, as the orphan step of a DuckLake database's maintenance deletes every file under its path that its
catalog does not know. A manifest import does not come here. **On a bucket tenants share, a user's own keys reach another tenant's folder holding
its own keys wherever the store allows them, for reads and writes; the store's key permissions are what
protects it.** A node holds no secret of another tenant's row. A change of a row's keys moves every
tenant's policy version (`0057`). Every handle carries `creds`, the
SHA-256 of the user's credential ids and update times (empty for none); when it differs from what a
node connection last installed, or a client ROLLBACK undid those secrets, `qod_session` fetches the set
from the handle's replica (`POST /api/internal/authz/credentials`, `CredentialsRoute`, mounted beside
the decide endpoint and signed the same way, honored only for a handle that replica minted
(`IssuedHandles`), answered in the verdicts' signed format and bound to the digest), keeps it per
principal and digest for 5 minutes, and installs one connection secret `qod_uc_<id8>` per credential
(DuckDB's `connection` secret storage: invisible to other connections, transactional, every s3 key
named so no session setting fills one in). A failed fetch refuses the statement, retryable, and no
statement runs on that connection until a prelude succeeds. A user's `s3://` URL is admitted only
under one of their own scopes and outside every data folder that counts against them; one that a node secret of its own (an
Iceberg catalog's `qod_ice_*`, an operator's) would sign over the user's is refused on the node. The
keys travel manager to node signed, not encrypted, like the node token: a private network is
required. The keys sit in plaintext in the control-plane database (`qodstate_user_s3_credential.
secret_access_key`, `session_token`), so its backups and replicas carry them. Superusers are not
restricted by these rules, but the node's own keys no longer sign for them outside the data path: they
use credentials they registered, or a secret they create.
**Local folders are tenant-authorized** (`qodstate_tenant_location`, Liquibase `0051`, kind `local`
only; REST `POST /api/tenant/location/list|add|remove` (superusers and the tenant's admins; an `s3://`
location is refused, `400 invalid_location`), `qod tenant location list|add|remove`, MCP
`list_tenant_locations` / `add_tenant_location` / `remove_tenant_location`, the tenant page of the UI,
manifest `tenants[].locations`): an absolute POSIX folder under `<root>/<tenant>/`, `root` being
`QOD_TENANT_FILES_ROOT` (`quack-on-demand.tenantFiles.root`; unset = no local folder can be authorized;
a Windows path cannot be stored, so Windows nodes admit no local folder). No path may lie under any
database's data path (every tenant's, branch siblings, managed prefixes within retention), compared
on whole segments; relative paths, empty, `.` and `..` segments, percent-escapes and globs in a stored
folder are refused; the node resolves the deepest existing ancestor of a path (symlinks included)
before the check, but does not judge links below it (CONTRACT item 33): through a glob segment
(DuckDB expands one with `stat()`, following links) or a COPY with `PARTITION_BY`,
`PER_THREAD_OUTPUT` or `OVERWRITE` (its directory walk follows linked directories), a symbolic link
inside an authorized folder can lead out of it. Keeping tenant folders free of symbolic links is an
operator duty, uploads that preserve links (`rsync -a`, some SFTP clients) included; users cannot
create links with SQL. The stakes: such a link can point into any tenant's data folder, and a COPY
with `OVERWRITE` deletes files under its target. A data path the checker cannot place
on the node (a relative one off the local runtime, or `DataFolders.Unplaced`: a DuckLake or
duckdb-file row with no data path while the default metastore has none) denies every local location
to every tenant. Every other scheme (`http(s)`, `gs`, `az`, `r2`) is refused to non-superusers. Not
covered: an attached Iceberg catalog's raw warehouse files (decision 21); a node reads whatever files
its catalog lists, so the manager prints one stdout `WARN:` line per `iceberg_rest` source (`IcebergSourceWarning`, whose advice is `QOD_NODE_ALLOW_LOCAL_FILES=false`: disabled ones too, from `FederatedSourceHandlers.createSource` on a create or a change, and from `BootPreflight.warnIcebergSources` at each boot, never at node spawn), naming the source and nothing of its connection. An Iceberg catalog that
neither vends credentials nor has `awsCredentials` reads its table data with each reading user's own
keys. Iceberg tables on S3 are read-only through QoD for every principal, superusers included, until
upstream duckdb-iceberg signs its commits with connection secrets (DuckDB v2.0.0 commits manifests
without them, and qod-node installs every registered credential `IN connection`: HTTP 403 at
commit). An Iceberg source's `awsCredentials` carry no
S3 endpoint, so an S3-compatible (non-AWS) warehouse is read only with users' own keys or vended
credentials. A change of the default metastore's `dataPath`
in the configuration bumps no policy version: restart the nodes after one.

**Credential refresh under the lock-down.** A `PROVIDER credential_chain` secret created with
`REFRESH 'auto'` (`qod_data_s3`, an Iceberg source's `qod_ice_<alias>`) stores its options in
`refresh_info`. httpfs and iceberg renew it by replaying them through the provider, which the aws
extension refuses once `enable_external_access` is false (`QOD_NODE_ALLOW_LOCAL_FILES=false`); they
log that only at DEBUG and keep the old keys, so every read fails once the session token expires.
On such a node only, qod-node renews these secrets itself (`credential_refresh.cpp`): after the init
SQL it records every such TEMPORARY secret and checks that a private in-memory DuckDB loads the aws
and httpfs extensions and accepts its credential-network settings (the node's extension policy and
`extension_directory`, no install; when it cannot, the node does not start, so the launcher sees the
failure at once and not hours later as failed reads). After init SQL the refresher captures an owned
snapshot of the database-wide AWS HTTP transport and proxy settings, including proxy credentials.
When `aws_network_calls_via_duckdb` is on, it also captures the selected httpfs transport, TLS,
timeout, retry and header settings. Each private database applies the snapshot globally, with the
settings' validation and callbacks, before resolving credentials; an AWS-type secret also loads
httpfs when that transport is selected. Setting values are never included in configuration errors.
This network snapshot is fixed for the node's lifetime: restart nodes after changing their startup
network configuration. The credential chain itself is still resolved on each refresh.
15 min before a secret's credentials expire (every 4 min when they name no expiry;
when they expire sooner, every minute, or after half their remaining life when that is shorter) it
creates the secret again with the recorded options in such a database, which keeps external access
and is closed after each refresh, and installs the result as a static secret of the same name, type,
scope and storage, without `refresh_info`. The install checks, in its own transaction, that the
secret still holds the keys the refresher last saw: a secret a superuser dropped or replaced after
start is left as it is and no longer renewed (logged). A failure keeps the current keys, logs
`cannot refresh the credentials of secret`, and is retried after a minute. So is a chain that hands
out no keys for a secret that has some (with `VALIDATION 'none'`, as `qod_data_s3` has, a credential
source that is down hands out none instead of failing); for a secret without keys (a node without
credentials) it is asked again after 15 min. An expiry from 2100 on (`kNoExpiryFromMs`) reads as
none: the AWS SDK gives credentials that report no expiry `time_point::max`, which the aws extension
stores as it is, and an EC2 instance profile's are among them (the SDK drops the expiry the instance
metadata service sends), as are static keys; read as an expiry, that value put the first refresh
centuries away. The 4 min stay under the 5 min by which an instance publishes new credentials
before the old ones expire, and an unchanged answer installs nothing. `credential_refresh_imds` runs
it against a loopback stand-in for the metadata service. Every due secret starts its resolution independently,
with at most one outstanding attempt per secret, so a slow or failed source never delays another
secret's renewal or ends the node. Completed answers wake the refresher immediately. A chain that
has not answered within a minute is logged once and its answer used when it comes; the warning
does not start a duplicate attempt, and stopping the node does not wait for it. So a
`credential_process` that never exits leaves its secret unrenewed until the node restarts, and
nothing more is logged when the keys the node holds expire. Retries run on the steady
clock, refreshes before an expiry on both clocks. A node with such a secret in PERSISTENT storage
does not start: the refresher installs only temporary secrets. Residual: a statement, or a native
front door transaction, that started before an install keeps reading the secret it started with
(DuckDB's catalog MVCC), so one still open when those keys expire fails its later reads; nothing
renews them for it, as the old secret's `refresh_info` replay is refused under the lock-down and the
installed one has none.

**Node S3 hardening (decision 23).** Every node opens with `enable_external_file_cache` and
`enable_http_metadata_cache` false (both are node-wide and keyed by path, so a session could read
bytes another user's keys fetched). Nodes hold no unscoped `quack_s3` any more (only the manager's own
embedded DuckDB in `DuckLakeInitializer` does): the data path signs with `qod_data_s3` (the manager's
`QOD_S3_*` keys, or `PROVIDER credential_chain` after `INSTALL aws` / `LOAD aws` when there are none)
or the database's own `qod_db_store`, scoped to the data path and its branches' `<path>__br_` prefix
(a branch node: the parent's and its own), every key named; `quack_azure` exists under the same two
rules (only on a row with no `objectStore`, scoped to those data scopes), from the manager's
`QOD_AZURE_CONNECTION_STRING` or, without one, `PROVIDER credential_chain` when either of
`QOD_AZURE_CREDENTIAL_CHAIN` (default `workload_identity`) and `QOD_AZURE_ACCOUNT_NAME` is set.
Both are `CloudSettingKeys`, so never an inherited secret, checked raw by `AzureCredentialChain` at
boot and again by the spawn scripts. A path whose authority holds no '.' (`az://<container>/`,
`abfss://<container>@<account>/`) names no account: with the chain and no `QOD_AZURE_ACCOUNT_NAME`
the azure extension throws an internal error at the first data read that invalidates the node's
DuckDB, so boot refuses such a default data path, a create such a row (`400
azure_account_required`), boot blocks a stored one (`PoolSupervisor.azureAccountBlock`) and the
spawn scripts exit 1. The manager's DuckLake initializer creates no chain secret (its init reads no
data file). Fleet nodes get no `AZURE_*` of the server's, so only an Azure VM's managed identity or
`cli` works there. AKS Workload Identity: `QOD_K8S_AZURE_WORKLOAD_IDENTITY` labels
`azure.workload.identity/use` only the node pods that sign through the chain
(`KubernetesQuackBackend.signsThroughChain`). When httpfs loads, qod-node resets the
GLOBAL settings httpfs copied from `AWS_*` / `DUCKDB_S3_*` to their defaults
(`ResetS3EnvironmentDefaults`), and when aws loads it sets `aws_default_credentials` false (its default
storage would sign any URL no secret matches with the instance's credential chain). Non-superusers may
not CREATE or DROP a SECRET (any storage, `connection` included), SET or RESET an `s3_*` or
`external_file_cache_*` setting nor any of `kReservedSettings` in `screen_rules.cpp` (secret
defaults, certificate verification, proxies, `extra_http_headers`, the HTTP client and connection
caching, credential refresh, `gcs_user_project`, etag checks, the caches), nor ATTACH (an attached
database keeps the keys it was opened with and serves every connection). For every principal, a remote
path (`az`, `azure`, `abfs`, `abfss`, `s3`, `s3a`, `s3n`, `r2`, `gs`, `gcs`, `http`, `https`) holding a
`.` or `..` segment is refused whatever reads it, a catalog's file list included: `remote_path_guard.cpp`
registers, right after the database opens, a file system DuckDB's virtual file system picks first for
such a path (`IsManuallySet`), whose every operation refuses it; secret scopes are string prefixes and a
store may resolve the segment after a secret was chosen. Disabling it by name (`disabled_filesystems`)
makes DuckDB refuse the path instead.

`allow_community_extensions`, `allow_unsigned_extensions` and `autoinstall_known_extensions` are
false on every node unless the operator sets `quack-on-demand.nodeExtensions.{allowCommunity,
allowUnsigned, autoinstallKnown}` (`QOD_NODE_ALLOW_COMMUNITY_EXTENSIONS`,
`QOD_NODE_ALLOW_UNSIGNED_EXTENSIONS`, `QOD_NODE_AUTOINSTALL_KNOWN_EXTENSIONS`; no Helm value: set them
in the chart's `env`), which reach qod-node as `--allow-community-extensions` etc. through the
non-secret spawn env on every backend and apply before the database opens, so init SQL cannot load
community or unsigned code either. Only superusers change them at runtime, and DuckDB refuses either
`allow_*` once the database runs. With autoinstall off, the spawn scripts `INSTALL httpfs` and
`INSTALL avro` before the tenant's initSql (an `extension_directory` or
`custom_extension_repository` a database's initSql sets does not apply to those two), and any other
statement that relied on autoinstall fails unless its extension is installed explicitly.

**Local files off (`QOD_NODE_ALLOW_LOCAL_FILES=false`, `quack-on-demand.nodeFiles.allowLocal`, default
`true`; no Helm value: set it in the chart's `env`).** Every launcher hands the variable to the spawn
script (local spawn env, Kubernetes pod env, the fleet assignment's `nodeFiles`, `qod fleet join`), and
only the exact value `false` makes the script end the init SQL, after every INSTALL, LOAD and ATTACH, the
federation SQL included, with `NodeFilesConfig.InitStatements` (written out in both scripts, pinned by
`NodeFilesScriptsSpec`, and fenced from the text above by two empty marker lines, so that a trusted text
that never closes a quote cannot swallow them): `LOAD httpfs`; `allowed_directories` set to the remote
schemes, azure's only where the init SQL loaded azure, since DuckDB stores a scheme with no file system
loaded as a local path; `allowed_paths` set to the five CA bundles httpfs looks for (`CaBundles`, re-check
the list at every DuckDB pin bump), since it reads them through DuckDB's file system and refuses every
HTTPS request when it may not ask; `enable_external_access` false. Then nothing on the node opens a local
path outside DuckDB's own temp directory and those five files, for anyone, a catalog's file list,
deletion schedule or Iceberg manifest included (`Permission Error: Cannot access file ...`), except
qod-node's own credential refresh (above): its private database, which no statement reaches, loads the
aws and httpfs extension files, and the AWS credential chain reads the AWS config and credentials files
and may start a `credential_process`, as it did for the init SQL. DuckDB
refuses SET or RESET of `enable_external_access`, `allowed_directories`, `allowed_paths` and
`temp_directory` while it runs. Spills keep working. It applies at each node's next start, and the health
probe checks it: with `false` it also reads `current_setting('enable_external_access')` on each node, as
the system principal (`QuackHttpAdapter.healthProbe`, `QuackBackend.allowsLocalFiles`), and only an answer
of exactly `false` passes. Anything else, a failed read included, holds the node out of routing like a node
that runs the canary (`ProbeVerdict.LocalFilesNotOff`, `NodeLoad.localFilesNotOff`, which a statement's
success does not clear): it is unhealthy, a statement answers as for no routable node, one ERROR line says
so, and the pool's `statusDetail` names the node and the setting and says to restart it or to upgrade its
image or fleet server (`status` does not move, as node health is not what it says). So an older node image
or `qod fleet join`, a node started before the setting and a switch statement that failed at init all
show. The probe has no threshold, so neither has this: a read that fails holds the node for one tick, and
the next read answering `false` lets it go. Reconcile goes by whether the process lives, so it never
restarts such a node: it stays as it is until someone restarts it, with no loop on a server whose release
will never apply the setting. With `true` the probe sends nothing more. A row whose resolved data path is
local (or a DuckLake or duckdb-file row with none) is blocked (`PoolSupervisor.localFilesBlock`, read from
the row, so on every replica), a `memory` row naming a local path included, though no node opens that path
(it is only the scope of the row's object-store secret): reconcile starts none of its
pools, no maintenance or merge node starts, no DuckLake init runs, `startupProblems` and the banner list
it, `/api/pool/list` says `blocked` with `statusDetail`. A create or an update that would make one, on a
derived path too (a tenant admin naming a path reads `403 superuser_required` first), and a pool create,
scale-up, resume or node restart of one,
answer `400 local_files_off`; a statement that would wake a suspended pool of one is refused at once, Flight
`INVALID_ARGUMENT`, naming the setting and no path (`FlightSqlRouter.CannotWakeLocalFilesOff`, no wait for
`resumeHoldTimeoutSec`); a manifest still imports one, and it is then blocked, so a backup always restores. `QOD_TENANT_FILES_ROOT` set with it refuses boot (`BootPreflight.checkNodeFiles`); the shipped
default data path is not judged, only rows and creates. The costs: what the init SQL did not load stays
out, `INSTALL` and `LOAD` being refused to superusers too, so of the extensions only `icu`, `json`,
`parquet` (built in) and `httpfs` always work, `ducklake` and `postgres` on a DuckLake node, `iceberg` and
`avro` where an Iceberg source loaded them, anything else only through a database's or pool's initSql;
`duckdb_extensions()` reads a `Permission Error`; a federated source that failed at a node's start no
longer heals on its own, nor does one added to a running node attach (`IcebergAttachVerifier`'s re-attach
starts with INSTALL, and a late Postgres ATTACH is refused anyway): restart the node; a `ca_cert_file` at a
path of its own is refused, so a private CA goes in the system bundle; views over local files (`qod serve
<local file>`, whose `memory` row names no path, so it is not blocked) start and refuse every read.
Residuals: it covers local files only and says nothing about what the node's own keys reach on object
storage. DuckDB leaves the temp directory allowed: a superuser reads and writes it, a non-superuser is
refused by the location rules, and a file list naming a file there reads it, which holds only spill files
(no Parquet: they read as nothing) and what a superuser put there; a superuser's init SQL that moves
`temp_directory` moves that allowance to the node's own `qod-spill.*` leaf under it (see "Spill folders" in
.claude/rules/qod-node.md), and a tenant admin's cannot (it is not on the initSql allowlist). The five CA files stay open to DuckDB, for reading and for writing: a superuser's statement
reads them, and writes them as far as the node's OS user may, and a deletion schedule naming one of them
removes it when the node's OS user may (root; the node images run as uid 1000). A local file a superuser's
init SQL attached before the switch stays reachable (DuckDB adds attached paths to `allowed_paths`). A
superuser's `enable_logging` with file storage at a local path aborts the node (DuckDB's log writer throws
past the switch), and reconcile starts it again. A node is out of routing until this replica's probe has
read it (`not_checked`), so no statement reaches it first, but no probe visits a maintenance or merge node. Windows has not run it: `.ps1` is pinned by its dry run only.

**Tenant initSql runs under an allowlist.** `initSqlTrusted` on `qodstate_tenant_db` and
`qodstate_pool` (Liquibase `0053`, read-only on responses) records who wrote the text: a superuser,
the manager (`qod serve` boot provisioning, manifest import, a branch copying its parent) or an empty
text is trusted; a tenant admin's is not (`InitSqlTrust`). Trust rides the secret file's name
(`tenantDbInitSqlTrusted` / `tenantPoolInitSqlTrusted` vs `tenantDbInitSql` / `tenantPoolInitSql`);
the spawn scripts wrap an untrusted text between `-- qod:untrusted-begin <nonce> <label>` and
`-- qod:untrusted-end <nonce>`, and qod-node (`init_policy.cpp`) runs such a section statement by
statement, each parsed by DuckDB and run only when it is one `SET` / `RESET` (default or GLOBAL scope,
one literal) of the 15 names in `native/qod-node/init-settings.txt`, a read-only `PRAGMA` with literal
arguments, or `INSTALL` / `LOAD` by bare name of the 21 in `init-extensions.txt` (no `FORCE`, `FROM`,
`VERSION`, path or URL); anything else is skipped and logged by position, never by text. A database's
initSql runs before the catalog ATTACH, a pool's after it and before the federation SQL. Writes
(`database/create|update`, `pool/create`, `POST /api/pool/setInitSql` / `qod pool set-init-sql` / MCP
`set_pool_init_sql`) check a tenant admin's changed text with `qod-node --check-init` (SQL on stdin,
nothing run) and refuse `400 init_sql_refused` naming each statement's position and reason; where the
manager has no local qod-node (Kubernetes, fleet without `QOD_FLEET_EPHEMERAL=local`) the write is
accepted unchecked with `initSqlWarning`. A tenant admin's initSql holds at most 65536 bytes; the
`qod:untrusted-` marker text is refused in any initSql, every writer. A superuser re-saving an
unchanged text marks it trusted; boot WARNs per untrusted row that loses statements
(`InitSqlTrustReport`).
Federation sources of type `sql` (free-form `setupSql`) are superuser-only to create or change (`403
superuser_required`; `setup_sql_trusted`, false for every sql row stored before `0053`,
boot WARN per such row), and every `{{secret.NAME}}` in a `sql` template must sit inside a plain
single-quoted literal (`SecretPlaceholderScan`, `400 invalid_federated_source` naming the
placeholder); a stored template's unquoted placeholder is substituted only for a plain-token value
next to no quote, `-`, `/`, `*`, `$` or letter, else that source's block is left out
with a WARN. Manifests carry `initSqlTrusted` and `setupSqlTrusted`. A source's stored secrets, an
`externalRef`'s included, go only where they were saved for, the rule `TenantSignInWrite` holds for a client
secret: on a source holding any, `FederatedSourceHandlers.createSource` refuses a writer who is not a superuser
another `connection` or `config` (`403 superuser_required`, nothing written, audited denied), compared by
`FederatedSourceRules.sameConfig` on the whole value as its type reads it, so a client sending the stored values
back changes nothing, and likewise a write that would leave a read-only one writable, judged on the row it would
leave (`changesUseOfSecrets`), whoever made the source, since secrets record no author; its other fields stay open,
as do a source holding none and a delete and recreate. Every true to false written logs a WARN.

## A node S3 secret is scoped to a data path and names every key

- **A node S3 secret is scoped to a data path and names every key.** DuckDB signs a URL with the
  secret of the longest matching scope, and httpfs fills any key a secret lacks from the session's
  `s3_*` settings. An unscoped or bucket-wide node secret would sign users' URLs with the node's keys
  (qod-node's screen then refuses every URL it shadows), and a missing key lets a session supply it.
  The spawn scripts' `qod_data_s3` / `qod_db_store`, `ObjectStoreSecret` and qod-node's `qod_uc_*`
  name `KEY_ID`, `SECRET`, `SESSION_TOKEN`, `REGION`, `ENDPOINT`, `URL_STYLE`, `USE_SSL`,
  `KMS_KEY_ID`, `URL_COMPATIBILITY_MODE` and `REQUESTER_PAYS` (re-check that list against httpfs's
  `S3AuthResolver::ReadConfig` at every DuckDB pin bump).
