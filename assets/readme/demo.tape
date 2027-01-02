# The README's demo: one query, two users. Re-record it with Docker, from this folder,
# with a Linux DuckDB 2.0 client (duckdb-cli-linux-<arch>.tar.gz) unpacked at $DUCKDB:
#
#   docker run -d --name qod-readme starlakeai/quack-on-demand demo
#   docker logs -f qod-readme        # wait for "is up"
#   docker run --rm --network container:qod-readme -v "$PWD:/vhs" \
#     -v "$DUCKDB:/usr/local/bin/duckdb:ro" ghcr.io/charmbracelet/vhs demo.tape
#   docker rm -f qod-readme

Output demo.gif

Set Shell bash
Set FontSize 22
Set Width 1200
Set Height 740
Set Padding 24
Set Framerate 20
Set TypingSpeed 22ms
Set CursorBlink false
# Start on the finished result, so the first frame tells the story.
Set LoopOffset 85%
Set Theme { "name": "qod", "black": "#16181D", "red": "#F87171", "green": "#23B26D", "yellow": "#F97316", "blue": "#60A5FA", "magenta": "#F97316", "cyan": "#5EC8D8", "white": "#FAFAF7", "brightBlack": "#7C828D", "brightRed": "#F87171", "brightGreen": "#34D399", "brightYellow": "#FDBA74", "brightBlue": "#93C5FD", "brightMagenta": "#FDBA74", "brightCyan": "#A5E3EC", "brightWhite": "#FFFFFF", "background": "#0F1115", "foreground": "#E6E6E3", "selection": "#2A2E37", "cursor": "#F97316" }

# Off camera: load the extension once, and start a client that prints no banner.
Hide
Type "duckdb -c 'INSTALL quack' ; clear ; duckdb -init /dev/null"
Enter
Sleep 4s
Type ".prompt 'duckdb> '"
Enter
Ctrl+L
Sleep 500ms
Show

Type "ATTACH 'quack:localhost:9494' AS admin (TYPE quack,"
Enter
Type "  TOKEN 'tenant=acme&pool=bi&user=acme-admin&password=demo-acme-admin');"
Enter
Sleep 2s
Type "ATTACH 'quack:localhost:9494' AS alice (TYPE quack,"
Enter
Type "  TOKEN 'tenant=acme&pool=bi&user=alice&password=demo-alice');"
Enter
Sleep 2s
Ctrl+L
Sleep 300ms

Type "USE admin.tpch1;"
Enter
Sleep 300ms
Type "SELECT c_name, c_phone, c_mktsegment FROM customer LIMIT 4;"
Enter
Sleep 2500ms

Type "USE alice.tpch1;"
Enter
Sleep 300ms
Type "SELECT c_name, c_phone, c_mktsegment FROM customer LIMIT 4;"
Enter
Sleep 5s
