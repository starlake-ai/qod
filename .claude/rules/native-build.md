---
paths:
  - "native/**"
  - "libquackwire/**"
  - "build.sbt"
  - "project/**"
  - "scripts/release/**"
  - "scripts/dev/*classif*"
  - "scripts/dev/fetch-qod-node-binaries.sh"
  - "scripts/run-jar.*"
  - ".github/workflows/**"
  - "Dockerfile"
  - "src/main/resources/authz/**"
  - "cli/src/qod_cli/launcher.py"
  - "cli/src/qod_cli/qod_node.py"
  - "cli/pyproject.toml"
  - "src/main/scala/ai/starlake/quack/edge/adapter/QuackNative*.scala"
  - "src/main/scala/ai/starlake/quack/ondemand/runtime/QodNodeBinary.scala"
---

# Native binaries, the DuckDB pin, JVM forking, platform jars

On **Windows** the manager runs natively (no WSL/Docker) via PowerShell twins:
`scripts/run-jar.ps1` / `scripts/stop-jar.ps1`, and nodes spawn through
`scripts/spawn-quack-node.ps1` (a mirror of the bash spawn script: it starts
`qod-node.exe` with the init SQL on its stdin as UTF-8 bytes, and qod-node exits when
its wrapper does). Teardown uses `taskkill /T` so the `qod-node.exe` grandchild dies
with its wrapper. The native `quackwire.dll` is
bundled automatically whenever `libquackwire/binaries/windows-x86_64/quackwire.dll`
(and `windows-aarch64/quackwire.dll` for Windows on ARM64) exists in the checkout; the
JVM loads the one for its own `os.arch`, so an ARM64 host needs an ARM64 JVM and the
windows-arm64 DuckDB (`run-jar.ps1` picks the DuckDB build from the JVM's `os.arch`). The native client is the manager's only client to its nodes (the embedded
JDBC fallback, `QOD_NATIVE_CLIENT` and `QOD_NODE_DISABLE_SSL` were dropped with DuckDB 2.0, whose
JDBC disables Arrow export): `QuackNativeSupport.bootCheck` loads it early in `Main.bootManager`
and a platform with no bundled binary or a native that
cannot load refuses to boot, naming `os.name`/`os.arch`, the expected
`libquackwire/binaries/<platform>/` file and the `DUCKDB_CACHE_DIR` hint.
Each libquackwire binary embeds `quackwire-build-info:protocol=..;duckdb=..;duckdb_source=..;quack=..`
(set by `native/quackwire/CMakeLists.txt`, which probes the linked libduckdb); `bootCheck` compares it
with `/native/VERSION` and the loaded libduckdb and refuses a stale native, and
`scripts/release/quackwire-build-info.sh` checks the same marker on the files. A DuckDB pin bump
therefore needs every vendored native rebuilt (the host's locally, the others from the
`quackwire.yml` and `qod-node.yml` runs of the bump's commit) before it boots anywhere but the
host. `scripts/release/check-release-pins.sh` (workflow `release pins`)
keeps the pre-release JDBC and `mavenLocal` off main. The qod CLI caches DuckDB per release
(`<user cache>/qod/duckdb/<version>/{bin,lib}`, the `DUCKDB_CACHE_DIR` layout) and exports
`DUCKDB_CACHE_DIR` to the manager JVM on every launcher path, so the preload never depends on
`DYLD_*` (stripped by SIP from `/usr/bin/java`) or a baked rpath.

**DuckDB 2.0.** The engine is the v2.0.1 release and the JDBC is `org.duckdb:duckdb_jdbc:2.0.1.0` from Maven Central. `run-jar.sh` and the qod CLI provision the CLI and libduckdb from the release's `duckdb-cli-<platform>.tar.gz` / `duckdb-shared-libs-<platform>.tar.gz` (2.x asset names; 1.x shipped `.zip`s). `scripts/dev/build-duckdb-prerelease.sh` is obsolete: it deletes the cache it writes to, the release's included, so never run it.

## JVM forking (don't disable it)

[build.sbt](build.sbt) sets `Compile / run / fork := true` and `Test / fork := true` and adds `--add-opens=java.base/java.nio=ALL-UNNAMED` + `--add-opens=java.base/sun.nio.ch=ALL-UNNAMED`. Arrow Flight's `arrow-memory-unsafe` allocator reflects into `java.nio` internals; without forked JVM + the opens, Arrow crashes at class init under Java 17+. The assembly jar embeds an `Add-Opens` manifest attribute (JEP 261) so `java -jar` works without extra flags, and `Enable-Native-Access: ALL-UNNAMED` for the JNI loads JDK 25 would warn about. The manager needs JDK 25 or later (`MIN_JAVA_MAJOR` in the qod CLI). Both forks, the image, `run-jar.sh` / `run-jar.ps1` and the qod CLI's `build_jar_command` pass `--sun-misc-unsafe-memory-access=allow` (no manifest attribute covers it): Scala's lazy vals, Arrow and Netty use `sun.misc.Unsafe`, which JDK 25 warns about at every boot. The startup script also passes `-Darrow.allocation.manager.type=Unsafe` - without it Arrow auto-picks the netty allocator, which crashes with `NoSuchFieldError: chunkSize` because the assembly bundles a newer Netty than `arrow-memory-netty 14.0.1` reflects against. Both forks also pass `-Dio.netty.tryReflectionSetAccessible=true`, which `Main` sets itself before any Netty class loads (see "FlightSQL's memory" in .claude/rules/edge-limits.md), so the suite runs the allocator production runs. The test fork also passes `-Dorg.apache.arrow.driver.jdbc.shaded.io.netty.noUnsafe=false`: the Flight SQL JDBC driver (tests only) shades Netty 4.2, which turns Unsafe off by default on Java 25+, and bundles only Arrow's Netty allocator, which needs it, so without the flag `FlightJdbcSpec` aborts in `BaseAllocator`'s static init.

Which binary: `QodNodeBinary` (`ondemand/runtime/`) resolves it once at boot for every manager that
starts nodes on its host (runtime local, or fleet with `QOD_FLEET_EPHEMERAL=local`) and refuses to
boot without one, naming both ways to one (`QOD_NODE_BIN`, or a jar bundling CI's binaries).
`QOD_NODE_BIN` wins (a local build; the Windows launchers' download), else the binary the jar bundles
for its platform, installed as `<root>/<sha12>/bin/qod-node` beside a `<root>/<sha12>/lib` link to the
libduckdb the manager loaded (the shipped build's only rpath is `../lib`). Either way it must answer `--build-info` with this build's node protocol
(`QOD_NODE_PROTOCOL` in native/qod-node/CMakeLists.txt = `QodNodeBinary.Protocol`) and DuckDB
release; `--build-info` also checks the libduckdb it loaded. `LocalQuackBackend` hands it to every
spawn as `QOD_NODE_BIN`. Where no manager starts the node, the same protocol check runs elsewhere:
`qod fleet join` refuses (exit 2) a qod-node whose marker names another protocol than its
`qod_node.NODE_PROTOCOL`, and the node image build fails on one other than its `ARG
QOD_NODE_PROTOCOL` (both pinned to `QOD_NODE_PROTOCOL`).

CI builds the binaries and git tracks none (libquackwire stays vendored): every workflow that builds
the jar, the qod wheel or an image (release.yml, snapshot.yml, quack-node-snapshot.yml, nightly.yml,
one-image.yml) calls qod-node.yml in its own run (`workflow_call`) and stages that run's Linux and
macOS artifacts with `scripts/release/stage-qod-node-binaries.sh`. It checks all three first
(`verify_qod_node_binaries`: this checkout's node protocol and DuckDB release, `exchange=true`, one
DuckDB source id, and for Linux the glibc floor of `scripts/release/glibc-floor.sh`, which CI's
manylinux_2_28 build holds) and places nothing when one is missing or fails; otherwise it installs
them, executable, at `native/qod-node/binaries/<platform>/qod-node` (linux-x86_64, linux-aarch64,
osx-aarch64: the jar, through build.sbt, and the node image; Intel Macs are not supported: `qod start`
/ `serve` / `fleet join`, `run-jar.sh` and `QuackNativeSupport.hostRefusal` refuse them, and an x86_64
Python or JVM under Rosetta, pointing to Docker or an arm64 runtime; `Main.onSupportedHost` asks it
before the demo's or the embedded control plane's Postgres starts, none being shipped for an Intel Mac,
and `bootCheck` asks it first) and
`cli/src/qod_cli/qod-node/<platform>/qod-node` (the qod wheel and sdist, through
`cli/pyproject.toml`'s `artifacts`, for `qod fleet join`; release.yml checks both carry all three),
both gitignored (`cli/tests/test_qod_node_bundle.py` checks git tracks none). A push to main runs
qod-node.yml only through snapshot.yml, the one caller whose run uploads the Windows binaries to the
snapshot pre-release. In a checkout, `scripts/dev/fetch-qod-node-binaries.sh` downloads with `gh` the
artifacts of a successful run of HEAD by qod-node.yml or a workflow calling it, else of the newest such
run whose commit has HEAD's qod-node inputs (qod-node.yml's `paths`, which `ReleaseGateScriptsSpec` pins equal
to the script's list), or of `QOD_NODE_CI_RUN`, and stages them the same way. It takes only push,
workflow_dispatch and schedule runs, and release.yml's only on a tag push (a dispatched release builds the tag
it is given, not the commit its run names); a `QOD_NODE_CI_RUN` naming another is refused. A branch that changes
those inputs has binaries once qod-node.yml ran on it. `QOD_VERSION=BUILD ./scripts/run-jar.sh`
builds and stages the host's binary alone with cmake (Arrow included). A jar built with nothing
staged bundles no qod-node, and its manager boots only with `QOD_NODE_BIN`.
Both natives build for macOS 15.0 (never below 11.0, libduckdb's own minimum), set once in
`native/cmake/macos-deployment-target.cmake`, which both natives' CMakeLists.txt include and
`scripts/release/macos-floor.sh` reads for every script that needs the value (`build-arrow-flight.sh`
builds Arrow and OpenSSL for it, and qod-node.yml's Arrow cache key hashes the file). The qod-node gate
checks a macOS binary against it on any host (`qod_node_macos_floor_check`, which reads the load
commands itself), and `scripts/release/macos-floor.sh` holds libquackwire to it in its refresh script,
the macOS CI legs and the release gate (skipped off macOS).
**One jar per platform.** `scripts/release/platform_jars.py` cuts the full assembly into
`quack-on-demand-assembly-<version>-<platform>.jar` (`linux-x86_64`, `linux-aarch64`, `osx-aarch64`,
`windows`), each without the other platforms' native files, and release.yml and snapshot.yml publish them
beside the full jar. `launcher.ensure_jar`, `run-jar.sh` and `run-jar.ps1` download the host's, and the
full one only when the release has none (a 404). Keep the full jar published: a qod CLI up to 0.19.0 asks
the latest release for it. A native file added to the jar goes in `PLATFORMS`, and in `_NATIVE` when it
lies outside the folders that pattern covers, else every platform's jar carries it.
Windows' static `qod-node.exe` is too large to bundle: release.yml publishes
`qod-node-windows-<arch>.exe` with each release (snapshot.yml's `qod-node-windows-assets` job refreshes the
snapshot's), and
`qod start` / `qod serve` / `run-jar.ps1` download the one of the jar's release. The Kubernetes node
image ships the staged Linux binary and libduckdb in `/opt/qod-node`, and no DuckDB CLI; the root
image installs the wheel's at `/opt/qod-node` and drops the jar's. Build and test
locally: `cmake -S native/qod-node -B native/qod-node/build -DQOD_NODE_TESTS=ON
-DDUCKDB_HOME=<.duckdb/2.0.0, with include/>`, then `DUCKDB_CLI=<release duckdb> ctest --test-dir
native/qod-node/build`; forked Scala tests use that build (build.sbt sets `QOD_NODE_BIN`).

## Classify every function and setting at a DuckDB pin bump

- **Classify every function and setting at a DuckDB pin bump** (and whenever qod-node registers a
  function or a node starts loading another extension). Nodes refuse an unclassified one to
  non-superusers ("function <name> is not classified"). Run `DUCKDB_CLI=<the node's release duckdb>
  scripts/dev/gen-qod-node-classification.sh` (it rebuilds `native/qod-node/functions.json`,
  `settings.json` and `macros.json` from the host's qod-node build and the release CLI with every
  extension a node loads, then the generated `src/main/resources/authz/function-classes.tsv`,
  `setting-classes.tsv`, `native/qod-node/file-functions.txt`, `admitted-table-functions.txt` and
  `native/qod-node/src/function_classes.inc`), review every `review:` default it prints, change the rule tables in
  `scripts/dev/classify-qod-node.py` where a default is wrong (a setting is `session` only when changing
  it for one session cannot reach credentials, files, I/O endpoints, resources or other sessions), then
  rebuild qod-node. `FunctionClassesSpec` (its fixture case needs `python3`), `FunctionClassesHeaderSpec`
  and `SettingClassesSpec` fail until the tables and the JSON agree; `InitSettingsAllowlistSpec` fails
  when a setting of the tenant initSql allowlist changes class. The classifier makes a built-in
  scalar macro whose body reaches a catalog listing superuser-class (`pg_get_viewdef`: with the
  gateway screens gone it would print every view's SQL); that rule reads scalar macros only, so
  review any new built-in table macro that reads a listing by hand (DuckDB 2.0.1 has none).
