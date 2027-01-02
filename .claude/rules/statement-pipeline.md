---
paths:
  - "src/main/scala/ai/starlake/quack/edge/{FlightSqlRouter,FlightProducerImpl,ActiveStatementRegistry,StoppableReader,ClientGoneWatch,RunningStatements,TableSchemas,BoundStatement,DictionaryDecoding,PrepareStrategy}*.scala"
  - "src/main/scala/ai/starlake/quack/route/**"
  - "src/main/scala/ai/starlake/quack/edge/adapter/**"
  - "src/main/scala/ai/starlake/quack/boot/RoutedExecutor.scala"
  - "src/main/scala/ai/starlake/quack/ondemand/api/ActiveStatementHandlers.scala"
---

# The statement pipeline: routing, retries, kills, time limits, late errors

A FlightSQL request flows: `client → FlightProducerImpl → AuthenticationService → FlightSqlRouter.execute (policy holders' guard, metadata filter; column and row policies are signed into the handle and applied by the node) → StatementClassifier (READ/WRITE/DDL) → Router.pick(snapshot, kind) → QuackHttpAdapter (session handle, then the statement) → child node's /quack HTTP endpoint → qod-node's parse screen and plan decision (verdict from the replica's DecideRoute / AuthzDecider) → Arrow stream back through Flight`. The node's verdict is the only table, function, setting and file check: the gateway has none of its own (in-engine authorization Phase D). Every FlightSQL request (and every REST / MCP statement through `FlightSqlRouter.execute`) runs on a node connection of its own, so a transaction lives within one request: `execute` refuses a request that leaves a transaction open or commits / rolls back one it did not open (`FlightSqlRouter.transactionControl`, `400`-class `BadRequest` naming the native front door), and `BEGIN; ...; COMMIT` sent as one request runs and leaves the session with no transaction state. Interactive transactions are the native front door's (it holds the link). A transport failure outside a client transaction is retried once on another node only when the statement never left (`notSent` on `QuackError.Transient` / `NodeOutcome.Transient`: no connection, a refused or unanswered session handle, a draining node, a node that answers the connection with its database closed or invalidated: the quack ERROR_RESPONSE's `must_invalidate`, `QuackProtocol.connectRefused`, which answers the manager's own `QuackProtocol.DatabaseClosed`, never the node's text, and health `database_closed`) or is a lone read (`FlightSqlRouter.repeatable`); any other statement (a write, DDL, a batch, `BEGIN; ...; COMMIT`) may have committed before its answer was lost and is answered INTERNAL "outcome is unknown" (`FlightSqlRouter.outcomeUnknown`), never sent twice. Each try is booked on its own node, a retry's `ok` included (its `sql.write` / `sql.ddl` event). Bound values become SQL in one place, `BoundStatement.bind`, before any check, so every check and the node judge the finished statement; the record must not. `execute` / `executeWith` take `recordAs`, the client's own text when the statement that runs is not it, with no default: a door that ran a finished statement and forgot it would store the values. `boundError` decides what a row keeps of the error, `hideValues` for QoD's refusals and `hideError` for the rest, and a log line about such a failure goes through `withoutMessages` or names the error's kind. Prepare never runs an `EXPLAIN ANALYZE` or a write answering with rows (`RETURNING`, a WITH-headed write): their schema is advertised absent (`PrepareStrategy.Unprobed`). Nor does it run a SUMMARIZE: the router puts the probe's `LIMIT 0` around what it sends for one (`PrepareStrategy.SchemaOnly`, `execute`'s `schemaOnly`), as a tenant user's is rewritten there. A dictionary-encoded column (DuckDB exports every ENUM so, at any depth) is streamed and announced as its values (`DictionaryDecoding`, `FlightProducerImpl.shownSchema`), as the Flight SQL JDBC driver reads indexes as values (#420), with the Flight SQL type name `ENUM` (only the driver's `getColumns` reads it); a reader that wraps a node's result must forward `lookup` and `getDictionaryIds`, which Arrow's base class answers only once it initialized itself. A metadata call's stream carries the schema its FlightInfo announced (`FlightProducerImpl.underAnnounced`), as ADBC refuses a difference; `getStreamCatalogs` lists no `memory` catalog, so a client that starts from the catalog list, as Power BI does, shows nothing of a memory database. **Kills and time limits stop the statement on its node** (GHSA-5px6-7m8w-p99q). A DISCONNECT alone does not:
the node keeps running a statement while a FETCH of its result waits. Every statement a door sends
is registered in `ActiveStatementRegistry` (probes and internal calls unlisted, `listed = false`)
with a cancel handle and a deadline. Before the handle runs, `kill` and `takeOverdue` run the entry's
fence, which never blocks: it marks the answer stopped and disarms a stamped write's COMMIT. A
COMMIT already taken leaves the statement registered, neither killed nor timed out. The native front
door gives each statement a guard that stays with its entry (`QuackStop`, handed to `executeWith` as
`callerStop`): it also ends the client transaction in the session at once (`txLink`, `txAborted`,
the router's pin), and takes a client's own COMMIT once sent. Its cancel holds its own reference to
the link, so a statement finished meanwhile does not use it up. A kill
(`POST /api/statement/kill`, a revoked token's kill) or
the deadline sweep (`ActiveStatementHandlers.expireOverdue`, every second from `Main`: it takes and
records every overdue entry first, `ActiveStatementRegistry.takeOverdue`, then runs each stop on a
fiber of its own, `ActiveStatementHandlers.stopApart`, so a node that does not answer holds back no
other) fires the handle, which has the node interrupt the statement: while the call runs, `QuackHttpClient.query`'s
`interrupt` sends a CANCEL_REQUEST on its own connection (`NodeInterrupt.around`, again every 200
ms until the call ends), and once the answer is handed out, closing it unread sends one before the
DISCONNECT (`ChainedQuackArrowReader.close`). DuckDB ignores interrupts from a COMMIT to the end of
the request that holds it, so qod-node takes them again after each COMMIT (`SessionState::QueryEnd`)
and keeps one that arrived while the transaction committed. One that lands between the two is lost,
so a stop asks again every 200 ms, for at most 2 s, until the node answers the first
(`NodeInterrupt.untilStopped`): a node answers a connection's first CANCEL_REQUEST once the statement
stopped and the next ones at once. A client's own CANCEL_REQUEST on the native front door is asked
again too. While a stop is under way on a node connection, `QuackNodeLink` neither closes it nor sends
a PREPARE on it (`stopsAnswered`, 2 s at most): the next cancels would find no connection, or another
statement's uuid. Once a stop went unconfirmed, the link sends no PREPARE at all (`HandleFailed`,
`StillStopping`), so a client transaction on it ends. The same holds for a connection of
`QuackHttpClient`: an interrupt asked while one is under way waits for it and sends nothing (the
reader's own close asks one as soon as a stop's first cancel ends the FETCH it waits on), and its
close waits for it before the DISCONNECT (`Connection.interrupt`). A node that does not confirm within
2 s is logged at ERROR, once per connection. On the
native front door, the cancel handle (`QuackStop.release`) interrupts a live
statement, in a client transaction too, before it disconnects, and so does whatever else ends one
that still produces (`finishStatement`'s `stop`): a client DISCONNECT, an expired session, `closeAll`,
a FETCH the node answered with an error, and the client's next statement, in a transaction too, which
the node would abort all the same and which the new statement may never reach. Once ended there, a
statement is out of reach of a kill and of its time limit, so `stop` is false only for one that is over
(served in full, its COMMIT refused after that, a stamped write to commit now). A stamped write whose
COMMIT was taken is not stopped either, whatever ends the statement: it stays registered until that
COMMIT ends, a kill answers `committing`, and the FETCH that sent it closes the link. A FETCH that names
another statement or no batch, or that cannot be read, is answered by the door and leaves the
statement as it is (`askedOf`): a node answers it with an error while the statement runs on. The
others are written again for the node, which reads their fields in one order only. A PREPARE holds
the session's lock while its node works on it, so
the sweep of a client whose lease lapsed, and `closeAll`, first complete `QuackSession.left`, which
cancels a lone read that runs; a write runs to its end, and so does a read whose session is past its
TTL alone. The sweep ends each session on a fiber of its own and leaves one still busy to that fiber
(`QuackFrontDoor.apart`). A statement read to its end leaves the registry at once
(`Routed.retire`), so a kill of its connection no longer counts it as running, and a gateway
evaluation (`QuackNodeLink.collect`'s `interrupt`) is interruptible too, a stopped one on a
transaction's link aborting the transaction. `FlightSqlRouter.stoppable` hands the answer to the
kill slot inside an uncancelable region, so a cancel never drops an open answer. Every Arrow answer
is a `StoppableReader`: a stop disarms a stamped COMMIT not yet run, interrupts the node and makes
the reader's next batch throw `StatementStopped(failure)` (Flight `TIMED_OUT` / `UNAUTHORIZED`, data
edge 504, MCP the reason), so an answer cut mid-read never reads as complete, while an end the
reader reached first stands (`committedAtEnd`); one nobody reads is closed after `UnreadGrace`
(30 s). A FlightSQL lone read (`FlightSqlRouter.isLoneRead`) whose client goes away (the stream
cancelled, the connection closed or its deadline passed, seen as `io.grpc.Context` cancellation by
`ClientGoneWatch`, as Flight's `setOnCancelHandler` runs only after the handler returns) is
cancelled in `FlightProducerImpl` while the router works on it (a pool's wake hold, the node call,
which the cancel interrupts, a distributed run, which gets it as its kill) and stopped in place
once its answer is handed out, whether or not a first batch has come, on DoGet and on both DoPut
paths (an `EXPLAIN ANALYZE SELECT` sent as an update); a write is never stopped that way, as it may
have committed. A `SELECT` with side effects (`SELECT * FROM ducklake_merge_adjacent_files(...)`)
is a lone read and is stopped too. One left once the node answered keeps its `ok` row and gets a
`cancelled` one beside it (`Routed.left`, called by the thread that read it, before the close), in
the ring buffer only, as a kill's; an answer read to its end, one the node broke and one a kill took
first get none. The cancel action (`FlightProducerImpl.cancelFlightInfo`, which
Arrow's `CancelQuery` forwards to) takes the same path through `ClientGoneWatch.cancel`, and the
DoGet ends with `RouterFailure.Cancelled` (Flight `CANCELLED`). `RunningStatements` finds the DoGet
calls by session and ticket: a ticket names a statement, not one run, so two runs of one statement
in a session both stop, and another session's answers `NOT_FOUND` as one that is not running does. A
write, a batch or a metadata call is `NOT_CANCELLABLE`, and a read sent over DoPut is `NOT_FOUND`.
The action waits `DefaultCancelWait` (5 s) for the end
(`CANCELLED`), then answers `CANCELLING`. It is per replica, like the sessions. A `GetTables` with `include_schema` reads up to 50 tables
in one statement, each table's whole row as one STRUCT column, and at most 8 statements at once
(`TableSchemas`); the tables of a statement that is refused or fails are read one by one. None is
recorded, but for a table refused to the caller, and none starts once its client went away. The wake of a suspended pool runs on a fiber of its own
(`resumePool(...).start` then `joinWithNever`), so a statement cancelled while it waits stops
waiting and the wake goes on. gRPC learns of a cancel or a closed connection on its own server
executor (`FlightEdgeServer.grpcExecutor`, `GrpcThreads` threads, apart from the handler pool,
`edgeExecutors`), so a client that leaves is seen while every Flight thread is busy; both queues
count toward `ConnectionProbation`'s backlog. A statement cancelled before its end (its client
gone, a handler's timeout) is recorded once with status `cancelled`
(`FlightSqlRouter.CancelledStatus`, the time from its pick, or from its arrival when no node was
picked; a distributed run's tasks and compute time with it), unless a row of its own already gives
its outcome, and sends its `StatementExecuted` event with `ok = false`; usage counts it as an error.
A stop's `killed` or `timeout` row is a second one (`ActiveStatementHandlers.recordEnded`, in the
recent statements and the stored history): the statement's own row stands beside it (`ok` once its
node answered, else `permanent` with the reason) and alone counts in usage, whose rollups leave out
`StatementEvent.StopStatuses`.
**An error past the first rows** (GHSA-qqfh-fcq4-6fm9). A node runs a request's statements in order,
answers before it reached the last, and checks each one's grants only when it plans it, so a refusal
can come after the router wrote the `ok` row and handed the answer out. `Routed.failed`
(`FlightSqlRouter.failedLate`, wired at the three places an answer is handed out: a first try, a
retry, a distributed run) takes such an error and writes a second row through `maybeRecord`, so a
refusal is `denied` with its `sql.denied` event, any other error `permanent` or `transient`, the
node's own interrupt `cancelled`; the `ok` row stands. It takes the statement's registry entry first,
so it records once and never beside the row of a kill, a time limit or a client that left. The second
row's duration runs from the hand-out, and a distributed run's tasks stay on the first row, as usage
adds rows up; a run's final stage is recorded by a fixed text (`FinalStageFailed`). An Arrow answer
calls it from `StoppableReader`, which raises `StatementStopped` with the refusal (Flight
`UNAUTHORIZED`) and any other error as it came; `QuackFrontDoor.answerFailed` calls it for a FETCH the
node answered with an error, for a failed deferred COMMIT, for a FETCH lost in transport outside a
client transaction, and for a SEND_DATA only when its error reads as a refusal, as a client can cause
any other while its statement runs on. Whatever hands an answer out must wire it, and a door that
relays the node's messages must call it before `close`. The access log therefore lives until the
answer is closed. Residual: a client that stops reading before the error arrives leaves no row for
it, and has read nothing of it.
Each statement has one deadline, from its arrival (`execute`'s `arrivedAt`, stamped by
`RoutedExecutor` and the data edge before their own bounded waits): it bounds the resume and
first-check holds (`holdFor`; a hold it ends answers `TimedOut`), every send and the retry, and
nothing is sent past it (`registry.expireIfOverdue`).
The limit is `FlightSqlRouter.statementLimit`: the pool's `statement_timeout_sec` (Liquibase
`0070`, `Pool.statementTimeoutSec`, `0` none, NULL the manager's), else `QOD_STATEMENT_TIMEOUT_SEC`
(`quack-on-demand.statementTimeoutSec`, default 3600, `0` none, negative refuses boot), shortened by
the caller's (`ExecCaller.statementBound`: a token's `stmtTimeoutMs`, whose own bounded wait
answers `TimedOut` too, the data edge's `QOD_DATA_EDGE_STMT_TIMEOUT_SEC`); the system principal's
statements take neither. A pool limit a tenant admin set (`Pool.statementTimeoutBySuperuser` false,
Liquibase `0070`'s second column) never runs past the manager's limit as it stands at the
statement, nor means none. A statement past
it answers `RouterFailure.TimedOut` (Flight `TIMED_OUT`, data edge `504 statement_timeout`), history
`timeout` from the sweep, `killed` from a kill, and `permanent` with the reason on the statement's
own row. `POST /api/pool/setStatementTimeout` (`qod pool set-statement-timeout`, MCP
`set_pool_statement_timeout`, whose value must be an integer or null, `McpToolArgs.optInt`, the
pool page, manifest `statementTimeoutSec` and `statementTimeoutBySuperuser`,
`ManifestImporter.statementTimeoutBySuperuser`): a tenant admin sets 1 up to the manager's limit or
clears it, only a superuser sets more or `0`, whatever the manager's limit (`400
statement_timeout_above_ceiling`, `PoolHandlers.statementTimeoutRefusal`). A statement stopped
before it was sent (`NodeInterrupt.Unsent`) leaves its node's health alone
(`QuackHttpAdapter.health`). The column is not on the
policy-version trigger: it changes no verdict. Tests for the routing core ([RouterSpec.scala](src/test/scala/ai/starlake/quack/route/RouterSpec.scala), [StatementClassifierSpec.scala](src/test/scala/ai/starlake/quack/route/StatementClassifierSpec.scala), [FlightSqlRouterSpec.scala](src/test/scala/ai/starlake/quack/edge/FlightSqlRouterSpec.scala)) exercise this without the Flight wire.
