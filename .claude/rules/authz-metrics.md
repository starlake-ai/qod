---
paths:
  - "src/main/scala/ai/starlake/quack/observability/**"
  - "src/main/scala/ai/starlake/quack/edge/authz/{DecideRoute,MintedHandles,IssuedHandles}.scala"
  - "src/main/scala/ai/starlake/quack/edge/adapter/NodeAuthzStats.scala"
  - "native/qod-node/src/authz_stats*"
---

# Authorization metrics

**Authorization metrics (decision 26).** Per replica: `qod_authz_decisions_total{tenant, kind=plan|screen,
outcome=allow|refuse|unavailable, mode=qod|opa}` and the distribution
`qod_authz_decide_duration_ms{kind}` (milliseconds, buckets 0.5 to 5000; Prometheus exports its
`_bucket`, `_count`, `_sum` and `_max`), both recorded by `DecideRoute` (`AuthzInstruments`); dry runs,
and calls refused by authentication or as malformed, are not decisions. The bounded caches report
Micrometer's Caffeine meters (`cache_size`, `cache_gets_total{result=hit|miss}`,
`cache_evictions_total`, ...) under `cache` = `qod_minted_handles`, `qod_issued_handles`,
`qod_dry_run_results`, `qod_effective_sets` and `qod_opa_decisions` (the last only while
`QOD_OPA_CACHE_TTL_SEC` > 0), plus `qod_cache_capacity{cache}`, their configured bound
(`CacheMetrics`); these are per replica, so sum them across replicas. Each node answers
`system.main.qod_authz_stats()` (one row of BIGINT columns since node start: `plan_cache_hits`,
`plan_cache_misses`, `decide_calls`, `decide_unavailable`, `decide_refused`, `local_refusals`,
`screen_calls`, `verdict_cache_size`, `verdict_cache_evictions`, `credential_sets_size`,
`row_policy_refusals`, then `exchange_runs` and `exchange_partitions`, the distributed runs and
exchange partitions the node's exchange store holds as of the read, 0 once every run it took part in
is closed or expired (`ExchangeStore::Holding`); system
principal only, a superuser gets `QoD: function qod_authz_stats is superuser-only` and a tenant user
the parse screen's `QoD: table function qod_authz_stats is not available to non-superusers`). Every
replica's health probe reads it after the canary (`NodeAuthzStats`; a failed read keeps the node
healthy and logs at DEBUG), but only each release's node leader exports `qod_node_authz_<counter>_total{tenant,
pool, node}` (the seven counters plus `verdict_cache_evictions`, from deltas, a lower value counting
as a node restart) and the gauges `qod_node_authz_verdict_cache_size`,
`qod_node_authz_credential_sets_size`, `qod_node_exchange_runs` and `qod_node_exchange_partitions`
(`NodeAuthzStats.SizeGauges`, `MetricsBindings`, `leadsNodes`; a single manager always
leads), on Prometheus scrapes only, after a node's first healthy probe tick. `screen_calls` includes
the manager's own statements (preludes, the probe's reads). `QOD_AUTHZ_HANDLE_CONTEXTS_MAX`
(`quack-on-demand.nodeAuthz.handleContextsMax`, default 200000, boot refuses below 1000) bounds the
session handle contexts and nonces a replica keeps, each for 360 s (`MintedHandles`,
`IssuedHandles`): about `QOD_AUTHZ_HANDLE_CONTEXTS_MAX / 360` tenant statements per second per
replica (about 555 at the default); past it statements fail with `QoD: authorization unavailable,
retry: authorization context expired; retry` (retryable), signalled by `cache_evictions_total{cache="qod_minted_handles"}`.
A distributed run ("Distributed queries" in .claude/rules/engine-planner.md) mints `4 + R + C + T` handles, R its receiving nodes,
C its claimed nodes and T its tasks, the final stage included: the caller's facts call (2, the pool's
USE prelude and the call) and its T tasks keep a context each, while the writer (2), the R opens and
the C closes are the system principal's, which keeps none. So one run counts as `2 + T` statements
against that rate (two producer stages on 3 nodes each, then the final stage: 2 + 7). A rising
`qod_node_authz_verdict_cache_evictions_total` means `QOD_AUTHZ_CACHE_ENTRIES` is too small.
