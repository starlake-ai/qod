// src/test/scala/ai/starlake/quack/ondemand/bootstrap/DemoBootstrapHookSpec.scala
package ai.starlake.quack.ondemand.bootstrap

import ai.starlake.quack.model.Tenant
import ai.starlake.quack.ondemand.state.{
  BuiltinRbac,
  InMemoryControlPlaneStore,
  InMemoryFederatedSourceStore
}
import cats.effect.unsafe.implicits.global
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.util.{Failure, Success, Try}

/** Unit tests for [[DemoBootstrapHook]]. The hook is dependency-injected (env reader + file reader
  * + store) so the suite never touches the real filesystem nor the real process environment.
  */
class DemoBootstrapHookSpec extends AnyFlatSpec with Matchers:

  private val ValidYaml: String =
    """|apiVersion: quack-on-demand/v1
       |kind: ConfigManifest
       |exportedAt: '1970-01-01T00:00:00Z'
       |exportedFrom: { managerVersion: 'test', hostname: 'spec' }
       |tenants:
       |  - name: acme
       |  - name: globex
       |users:
       |  - username: root
       |    password: demo-root
       |    kind: admin
       |""".stripMargin

  private val Head: String =
    """|apiVersion: quack-on-demand/v1
       |kind: ConfigManifest
       |exportedAt: '1970-01-01T00:00:00Z'
       |exportedFrom: { managerVersion: 'test', hostname: 'spec' }""".stripMargin

  private def run(
      store: InMemoryControlPlaneStore,
      readFile: String => Try[String],
      path: String = "/etc/qod/boot.yaml",
      requireEncryption: Boolean = false,
      tenantFilesRoot: Option[String] = None
  ): Unit =
    DemoBootstrapHook
      .run(
        envWith("QOD_BOOTSTRAP_YAML", path),
        readFile,
        store,
        fedStore = Some(new InMemoryFederatedSourceStore()),
        requireEncryption = requireEncryption,
        tenantFilesRoot = tenantFilesRoot,
        patCeilingSec = 0L
      )
      .unsafeRunSync()

  private def refusal(
      store: InMemoryControlPlaneStore,
      readFile: String => Try[String],
      requireEncryption: Boolean = false
  ): String =
    (the[DemoBootstrapHook.BootstrapFailed] thrownBy
      run(store, readFile, requireEncryption = requireEncryption)).getMessage

  private def emptyEnv: String => Option[String]                      = _ => None
  private def envWith(k: String, v: String): String => Option[String] = s =>
    if s == k then Some(v) else None

  "DemoBootstrapHook.run" should "no-op when QOD_BOOTSTRAP_YAML is unset" in {
    val store = new InMemoryControlPlaneStore()
    DemoBootstrapHook
      .run(
        emptyEnv,
        _ => Success(""),
        store,
        requireEncryption = false,
        tenantFilesRoot = None,
        patCeilingSec = 0L
      )
      .unsafeRunSync()
    store.listTenants() shouldBe empty
  }

  it should "read a blank QOD_BOOTSTRAP_YAML as unset, as Docker Compose passes one" in {
    val store = new InMemoryControlPlaneStore()
    List("", "  ").foreach(blank => run(store, _ => fail("opened a file"), path = blank))
    store.listTenants() shouldBe empty
  }

  it should "fail when the manifest file is unreadable" in {
    val store = new InMemoryControlPlaneStore()
    val msg   = refusal(
      store,
      _ => Failure(new java.io.FileNotFoundException("/etc/qod/boot.yaml (No such file)"))
    )
    msg should include("QOD_BOOTSTRAP_YAML")
    msg should include("/etc/qod/boot.yaml (No such file)")
    store.listTenants() shouldBe empty
  }

  it should "fail when the YAML is malformed, naming the place" in {
    val store = new InMemoryControlPlaneStore()
    val msg   = refusal(store, _ => Success("tenants:\n  - name: acme\n bad: [\n"))
    msg should include("line 3, column 2")
    store.listTenants() shouldBe empty
  }

  // The reason is logged at ERROR, and the parsers quote what they refuse.
  it should "never quote a value of the file it could not read" in {
    val passwords = List(
      "@hunter2",
      "*hunter2",
      "!hunter2 x",
      "hunter2: x",
      "[hunter2]",
      "{hunter2: x}",
      "\"hunter2\\q\"",
      "82002",
      "true"
    )
    passwords.foreach { password =>
      val yaml = s"$Head\nusers:\n  - username: root\n    password: $password\n"
      val e    = the[Exception] thrownBy run(new InMemoryControlPlaneStore(), _ => Success(yaml))
      val text = new java.io.StringWriter()
      e.printStackTrace(new java.io.PrintWriter(text))
      withClue(s"$password: $text") {
        text.toString should not include "hunter2"
        text.toString should not include "82002"
        e.getMessage should (include("line 7") or include("users[0].password"))
      }
    }
  }

  it should "not show the password of a federated source it refuses" in
    List("postgres", "mysql").foreach { kind =>
      val yaml =
        s"""$Head
           |tenants:
           |  - name: acme
           |    tenantDbs:
           |      - name: acme_db
           |        kind: memory
           |        federatedSources:
           |          - alias: crm
           |            sourceType: $kind
           |            config: '{"host":"h","database":"d","user":"u","password":82002777}'
           |""".stripMargin
      val msg = refusal(new InMemoryControlPlaneStore(), _ => Success(yaml))
      msg should (include("'crm'") and include("password"))
      msg should not include "82002777"
    }

  it should "fail when the import refuses the manifest, naming every reason" in {
    val store = new InMemoryControlPlaneStore()
    val yaml  = s"$Head\nusers:\n  - { username: a, password: x, kind: KIND_A }\n" +
      "  - { username: b, password: x, kind: KIND_B }\n"
    val msg = refusal(store, _ => Success(yaml))
    msg should include("KIND_A")
    msg should include("KIND_B")
    store.listUsers(None) shouldBe empty
  }

  it should "fail when an unencrypted database meets QOD_REQUIRE_ENCRYPTION" in {
    val store = new InMemoryControlPlaneStore()
    val yaml  =
      s"$Head\ntenants:\n  - name: acme\n    tenantDbs: [{ name: acme_db, kind: ducklake }]\n"
    refusal(store, _ => Success(yaml), requireEncryption = true) should include("ncrypt")
  }

  it should "fail when the manifest holds nothing, a misspelt key included" in {
    val store = new InMemoryControlPlaneStore()
    List(Head, s"$Head\ntenant:\n  - name: acme\n", "").foreach(yaml =>
      withClue(s"[$yaml] ")(refusal(store, _ => Success(yaml)) should include("QOD_BOOTSTRAP_YAML"))
    )
    refusal(store, _ => Success(s"$Head\ntenant:\n  - name: acme\n")) should include("tenants")
  }

  it should "import a manifest that holds only users" in {
    val store = new InMemoryControlPlaneStore()
    run(store, _ => Success(s"$Head\nusers:\n  - { username: root, password: x, kind: admin }\n"))
    store.findUser(None, "root").isDefined shouldBe true
  }

  it should "import a tenant's local folders under QOD_TENANT_FILES_ROOT" in {
    val yaml =
      s"$Head\ntenants:\n  - name: acme\n    locations: [{ location: /srv/files/acme/in }]\n"
    val store = new InMemoryControlPlaneStore()
    run(store, _ => Success(yaml), tenantFilesRoot = Some("/srv/files"))
    store.listAllTenantLocations().map(_.location) should have size 1
    refusal(new InMemoryControlPlaneStore(), _ => Success(yaml)) should include(
      "QOD_TENANT_FILES_ROOT"
    )
  }

  it should "not open the file again once it was imported" in {
    val store = new InMemoryControlPlaneStore()
    run(store, _ => Success(s"$Head\nusers:\n  - { username: root, password: x, kind: admin }\n"))
    run(store, _ => fail("opened a file"))
  }

  it should "not open the file on a store that holds a tenant" in {
    val store = new InMemoryControlPlaneStore()
    store.upsertTenant(Tenant(id = "wonka", displayName = "Wonka Industries"))
    run(store, _ => fail("opened a file"))
    store.listTenants().map(_.id) shouldBe List("wonka")
  }

  it should "import the manifest on an empty store" in {
    val store = new InMemoryControlPlaneStore()
    run(store, _ => Success(ValidYaml))
    store.listTenants().map(_.id).toSet shouldBe Set("acme", "globex")
    // Demo tenants are created after the boot backfill ran, so the importer is what seeds them.
    val builtins = BuiltinRbac.RoleNames ++ BuiltinRbac.GroupNames
    Set("acme", "globex").foreach { t =>
      (store.listRoles(t).filter(_.builtin).map(_.name) ++
        store.listGroups(t).filter(_.builtin).map(_.name)).toSet shouldBe builtins
    }
  }

  it should "skip import when a demo tenant already exists" in {
    val store = new InMemoryControlPlaneStore()
    // The demo tenant's key is its slug id "acme"; pre-seed that id so the
    // bootstrap guard (which keys collisions by tenant id) detects it.
    store.upsertTenant(Tenant(id = "acme", displayName = "Acme"))
    run(store, _ => Success(ValidYaml))
    // 'globex' from the manifest must NOT have been added because the guard tripped on 'acme'.
    store.listTenants().map(_.id).toSet shouldBe Set("acme")
  }

  it should "skip import when a non-demo tenant already exists in the store" in {
    val store = new InMemoryControlPlaneStore()
    // Pre-seed a tenant whose name is neither "acme" nor "globex". The old
    // gate only checked for demo-named collisions, so it would re-import
    // the demo manifest here and the importer's delete-then-upsert semantics
    // would wipe any REST-API-added rows under this tenant. The gate must be
    // "any tenant already present" so a non-demo store is left untouched.
    store.upsertTenant(Tenant(id = "wonka", displayName = "Wonka Industries"))
    run(store, _ => Success(ValidYaml))
    // Neither "acme" nor "globex" must have been imported, and "wonka" must
    // be left exactly as it was.
    store.listTenants().map(_.id).toSet shouldBe Set("wonka")
  }
