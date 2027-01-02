from qod_cli.main import app


def test_as_of_and_tag_are_mutually_exclusive(runner):
    result = runner.invoke(
        app,
        ["catalog", "preview", "acme", "tpch1", "main", "orders", "--as-of", "1", "--as-of-tag", "v1"],
    )
    assert result.exit_code == 2
    assert "mutually exclusive" in result.output


def test_schema_and_table_names_are_encoded_as_one_segment_each(runner, respx_mock):
    respx_mock.route().respond(json={})
    path = "/api/catalog/tenant/acme/database/db1/schemas/%22a%2Fb.c%22/tables/"
    # A name holding `/`, `?`, `#` or `%` would otherwise ask for another resource.
    for command, suffix in [
        (["tables"], ""),
        (["describe", "t?1#%"], "t%3F1%23%25"),
        (["history", "t?1#%"], "t%3F1%23%25/history"),
        (["preview", "t?1#%"], "t%3F1%23%25/preview"),
    ]:
        args = ["catalog", command[0], "acme", "db1", '"a/b.c"', *command[1:]]
        result = runner.invoke(app, args, env={"QOD_MANAGER_URL": "http://m.test", "QOD_TOKEN": "k"})
        assert result.exit_code == 0, result.output
        sent = respx_mock.calls.last.request.url.raw_path.decode().split("?")[0]
        assert sent == (path + suffix).rstrip("/")
