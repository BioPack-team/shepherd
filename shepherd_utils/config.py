import logging
import re
from typing import Literal, Optional

from pydantic_settings import BaseSettings, SettingsConfigDict

# Binary suffixes (Ki/Mi/...) are powers of 1024; decimal suffixes (K/M/...) are
# powers of 1000 -- matching Kubernetes resource-quantity semantics.
_SIZE_UNITS = {
    "": 1,
    "k": 10**3,
    "m": 10**6,
    "g": 10**9,
    "t": 10**12,
    "p": 10**15,
    "ki": 2**10,
    "mi": 2**20,
    "gi": 2**30,
    "ti": 2**40,
    "pi": 2**50,
}


_warned_sizes: set = set()


def _warn_unparseable_size(value) -> None:
    """Say so, once per value, when a size setting can't be read.

    An unparseable size reads as 0, which turns its limit off. A typo in a cap
    such as ``MAX_RESPONSE_SIZE`` (C2-4) silently removed the protection it
    was set for.
    """
    if value in _warned_sizes:
        return
    _warned_sizes.add(value)
    logging.getLogger("shepherd.config").warning(
        f"Size setting {value!r} is not a size Shepherd understands (e.g. "
        "'250M', '512Mi', or a byte count); it reads as 0, which disables "
        "the limit it sets."
    )


def parse_size_to_bytes(value: str) -> int:
    """Parse a size string into bytes.

    Accepts Kubernetes-style quantities (``"100Gi"``, ``"50G"``, ``"2Ti"``,
    ``"100GiB"``) and plain byte counts (``"107374182400"``). Returns 0 for
    empty or unparseable input, which callers treat as "capacity unknown /
    feature disabled".
    """
    if not value:
        return 0
    m = re.fullmatch(
        r"\s*(\d+(?:\.\d+)?)\s*([kmgtp]i?)?b?\s*", str(value), re.IGNORECASE
    )
    if not m:
        _warn_unparseable_size(value)
        return 0
    number, unit = m.group(1), (m.group(2) or "").lower()
    return int(float(number) * _SIZE_UNITS[unit])


class Settings(BaseSettings):
    # .env is shared with docker compose, so ignore compose-only keys like
    # COMPOSE_PROFILES instead of failing on them.
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    server_url: str = "http://localhost:5439"
    server_maturity: str = "development"
    server_location: str = "RENCI"

    log_level: str = "INFO"

    postgres_user: str = "postgres"
    postgres_host: str = "shepherd_db"
    postgres_port: int = 5432
    postgres_password: str = "supersecretpassw0rd"
    # How long (seconds) to wait to acquire a connection from the pool before
    # giving up. Kept short so callers fail fast when the DB is unreachable
    # instead of blocking; raise it if you hit pool timeouts under heavy load.
    postgres_pool_timeout: float = 5.0
    # A pooled connection idle at least this long (seconds) is pinged (an
    # empty query) before it is handed out, so one that died while pooled --
    # a Postgres restart or failover -- is replaced instead of failing the
    # caller's first statement. Busy connections skip the ping, which used to
    # be a quarter of every pooled use's round trips. 0 pings every checkout.
    postgres_pool_check_idle_sec: float = 30.0
    # Server-side cap (milliseconds) on any single Postgres statement; 0
    # disables it. Every request-path statement is a primary-key lookup or a
    # single-row write that takes ~1ms, so one that runs this long means
    # Postgres is stalled -- and without a cap it keeps its pooled connection
    # checked out the whole time, which is how a slow database turns into a
    # fully exhausted pool and a wall of 503s at intake. The unbounded
    # maintenance statements (schema upgrades, retention purges) lift the cap
    # for their own transaction, so this only has to fit the hot paths.
    postgres_statement_timeout_ms: int = 30000
    # Log a PG_SLOW warning when a request-path DB call waits longer than this
    # (milliseconds) for a pooled connection, or holds one longer than this.
    # 0 disables. Read together with EVENT_LOOP_LAG: a long hold with no loop
    # lag is Postgres being slow; a long hold during loop lag is this process
    # being too busy to hand the connection back.
    postgres_slow_ms: int = 250
    # Log an EVENT_LOOP_LAG warning when a process's asyncio loop wakes up
    # this many milliseconds later than it asked to. 0 disables.
    event_loop_lag_warn_ms: int = 250
    # Per-process Postgres pool bounds. Every container (server + each worker)
    # holds its own pool, so the fleet-wide ceiling is (number of containers x
    # max size) and must stay under Postgres's max_connections (400 in
    # compose.yml). The server fields all client HTTP traffic (sync-query
    # status polling, /callback lookups) and the lookup workers fan one query
    # out into many concurrent DB ops, so compose.yml/Helm give those
    # containers larger pools via these env vars while the remaining workers
    # keep the small default.
    #
    # min_size is a FLOOR, not a target: psycopg opens that many connections at
    # startup and never reaps below it (``max_idle`` only trims connections
    # above min_size), so the fleet holds (number of containers x min size)
    # backends open even while completely idle. Keep the default low -- most
    # workers are CPU-bound and touch the DB only between tasks, so they pay a
    # one-off connect latency at most. Containers that really need warm
    # connections raise it explicitly in compose.yml/Helm. Whenever the worker
    # count changes, redo this arithmetic against both max_connections and the
    # monitor's pg_connection_saturation threshold.
    postgres_pool_min_size: int = 2
    postgres_pool_max_size: int = 10
    # Fleet connection budget (#223 C11-3). Hand-set per-process max sizes
    # only add up while someone redoes the arithmetic above: scale a
    # deployment's replicas and the fleet's ceiling walks past
    # max_connections. With a budget set, each process instead takes
    #     max size = budget x pool_shares / fleet_shares
    # where ``postgres_pool_shares`` is this process's weight (the lookup
    # workers and each server process take more) and ``postgres_fleet_shares``
    # is the sum of every process's shares, replicas and server processes
    # included. The deployment recomputes fleet_shares when it scales, and
    # every pool shrinks to keep the fleet inside the budget. Keep the budget
    # below max_connections minus superuser_reserved_connections, with room
    # for the monitor, migrations and an operator's psql. 0 (the default)
    # keeps the explicit postgres_pool_max_size.
    postgres_connection_budget: int = 0
    postgres_fleet_shares: int = 0
    postgres_pool_shares: int = 1
    # Size of the Postgres data volume, set from the SAME Helm value that sizes
    # the PVC (e.g. "100Gi"). Lets the monitor compute how full the disk is and
    # alert before it fills. Empty disables the db-capacity alert.
    pg_volume_capacity: str = ""

    redis_host: str = "shepherd_broker"
    redis_port: int = 6379
    redis_password: str = "supersecretpassword"
    # Shepherd uses Redis for four jobs -- the broker (task streams,
    # heartbeats), data (payloads while hot), locks and logs -- which by
    # default all live on ``redis_host``, in databases 0-3. Each can be given
    # a Redis of its own (shepherd_utils/redis_clients.py), so the small,
    # latency-critical broker and locks stop sharing a command thread and a
    # ``maxmemory`` with multi-megabyte payload transfers. Unset, a role uses
    # ``redis_host``; with a host of its own, its port and password default to
    # ``redis_port`` / ``redis_password``. A role keeps its database number
    # wherever it lives. EVERY process must be given the same values.
    redis_broker_host: str = ""
    redis_broker_port: Optional[int] = None
    redis_broker_password: Optional[str] = None
    redis_data_host: str = ""
    redis_data_port: Optional[int] = None
    redis_data_password: Optional[str] = None
    redis_lock_host: str = ""
    redis_lock_port: Optional[int] = None
    redis_lock_password: Optional[str] = None
    redis_logs_host: str = ""
    redis_logs_port: Optional[int] = None
    redis_logs_password: Optional[str] = None
    # Redis Sentinel (#201). With both set, clients ask these Sentinels
    # ("host:26379,host2:26379"; the port defaults to 26379) for the current
    # primary of ``redis_sentinel_master`` instead of connecting to
    # ``redis_host``, and follow it across a failover. A role with a Redis of
    # its own names its master with ``redis_<role>_sentinel_master`` (watched
    # by the same Sentinels), which takes precedence over ``redis_<role>_host``.
    # ``redis_sentinel_password`` is for Sentinels that themselves require
    # auth; the Redis password is ``redis_password`` as usual.
    redis_sentinels: str = ""
    redis_sentinel_master: str = ""
    redis_sentinel_password: str = ""
    redis_broker_sentinel_master: str = ""
    redis_data_sentinel_master: str = ""
    redis_lock_sentinel_master: str = ""
    redis_logs_sentinel_master: str = ""

    lookup_timeout: int = 210
    callback_host: str = "http://host.docker.internal:5439"
    # Maximum accepted request body size for the ``/callback`` endpoint.
    # Subservices POST their TRAPI responses there; an oversized payload risks
    # OOMing the server buffering it and, once merged, the downstream CPU-bound
    # workers. Anything larger is rejected with 413 before it is read into
    # memory. Accepts Kubernetes-style sizes ("100MB", "512Mi", ...) or a plain
    # byte count; 0 (or unparseable) disables the limit. A zstd-encoded body
    # is checked against the same cap *decompressed*, since that is what has
    # to be held in memory. A rejected callback fails its whole query as
    # RESPONSE_TOO_LARGE (see shepherd_utils/response_limit.py): the query
    # ends with an empty response saying why rather than a partial one that
    # silently omits the rejected data.
    # 250M by default, as deployments run it (C2-4); off, a single oversized
    # callback could OOM the server and every worker after it.
    callback_max_request_size: str = "250M"
    # Maximum accepted request body for ``/{ara}/query`` and
    # ``/{ara}/asyncquery``. The body is buffered and parsed in the server
    # process, so an unbounded one ties up the event loop (and memory) for
    # every other caller; anything larger is rejected with 413 -- on the
    # declared Content-Length before a byte is read, or mid-stream once the
    # running total crosses it. Same size syntax as above; 0 disables. Queries
    # carrying a populated knowledge graph (score/filter workflows) run to
    # tens of MB, so leave plenty of headroom above the largest real one.
    query_max_request_size: str = "250MB"
    # How long (seconds) a request body may go without delivering a byte
    # before the server gives up on it (408), on the query and callback
    # endpoints. Without it a client that declares a large Content-Length and
    # then stops sending holds a worker open indefinitely (slowloris) -- a
    # size cap never trips on a stream that simply stalls. This is an idle
    # gap, not a total: a large body that keeps arriving is never cut off.
    # 0 disables.
    request_body_idle_timeout_sec: float = 30.0
    # Hosts an /asyncquery callback may point at even though they resolve to
    # a private, loopback or link-local address (see
    # shepherd_utils/callback_url.py). Comma-separated hostnames, IPs or CIDR
    # networks. Public addresses are always allowed and cloud metadata
    # addresses never are. Empty -- the default -- allows public addresses
    # only, which is what production wants; the local/Test flow calls back to
    # host.docker.internal or the docker bridge (scripts/run_query.py
    # --async), so compose.yml allowlists those.
    callback_allowed_hosts: str = ""
    kg_retrieval_url: str = "http://host.docker.internal:8080/asyncquery"
    # How long a lookup worker waits for the retrieval service to ACK an
    # /asyncquery submission. This bounds only the acknowledgement, the
    # results arrive later via callback.
    kg_retrieval_submit_timeout: float = 100.0
    sync_kg_retrieval_url: str = "http://host.docker.internal:8080/query"
    kg_rehydrate_url: str = "http://host.docker.internal:8080/rehydrate"
    default_data_tier: int = 0

    # ARAX configs
    # The server's ARAX API: fetch the autocomplete database at startup and
    # refresh the meta-KG hourly (off in tests)
    arax_background_tasks: bool = True
    # The remote ARAX service the arax_lookup worker sends queries to on the legacy
    # path. The other path runs ARAX in-process (DEC-14).
    arax_url: str = "https://arax.ncats.io/beta/api/arax/v2.0/query"
    # Which path an ARAX query takes when it doesn't set
    # parameters.arax_internal itself: false sends it to arax_url, true runs it
    # in-process.
    arax_internal_default: bool = False
    # Whether the ARAX port calls the Node Normalizer: "on" (as upstream does),
    # "off" (every CURIE is taken as already normalized, with the name and
    # categories Retriever gave it), "compare" (calls it, and logs where "off"
    # would have answered differently) or "query_nodes" ("off" for
    # knowledge-graph nodes, "on" for the query's own ids and names). A query's
    # parameters.arax_node_normalization overrides it; see
    # shepherd_utils/arax_normalization.py.
    arax_node_normalization: str = "on"
    # Where the ARAX port's BiolinkHelper caches the Biolink model and its
    # lookup map (must be writable; upstream writes next to its own source
    # file). Empty means {arax_dbs_dir}/biolink, on the mounted data volume, so
    # the cache survives restarts; see arax_biolink_cache_path().
    arax_biolink_cache_dir: str = ""
    # ARAX's KP response cache (DEC-18): Expand's KP queries and Connect's results,
    # kept in the data store and shared by every arax_lookup worker and the server. An
    # entry lives this long after its last request; arax_lookup re-queries
    # entries older than 6 h in the background, as ARAX does.
    arax_kp_cache_enabled: bool = True
    arax_kp_cache_ttl_sec: int = 259200  # 3 days
    # Seconds between KP-cache refresh passes (ARAX's background tasker runs one a
    # minute, each capped at 60 s); 0 turns the refresh off
    arax_kp_cache_refresh_interval_sec: int = 60
    arax_blocked_list_url: str = (
        "https://raw.githubusercontent.com/RTXteam/RTX/master/"
        "code/ARAX/KnowledgeSources/general_concepts.json"
    )

    arax_pathfinder_dbs_dir: str = "arax_pathfinder_dbs"
    arax_pathfinder_tier_version: str = "tier0-20260928"
    arax_pathfinder_curie_ngd_sqlite_filename: str = "curie_ngd_v1.0_{version}.sqlite"
    arax_pathfinder_tier0_overlay_sqlite_filename: str = (
        "tier0-info-for-overlay_v1.0_{version}.sqlite"
    )
    arax_pathfinder_sqlite_base_url: str = "https://kg2webhost.rtx.ai/tier0-20260928"
    # The graph with every edge scored beforehand, which
    # scripts/build_arax_pathfinder_graph.py writes. With it a query needs
    # neither database above. Without it the package scores each query's edges
    # as it runs. The url, when set, is a .tar.gz of its files.
    arax_pathfinder_search_graph_dir: str = "/app/arax_pathfinder_search_graph"
    arax_pathfinder_search_graph_url: str = ""

    # Data files for the ARAX port's other workers (Overlay, Infer, Expand, the
    # UI-facing API), set up the same way as the pathfinder DBs above: one
    # volume-mounted directory, downloaded on first startup by
    # shepherd_utils.data_download.ensure_arax_dbs. The two files pathfinder
    # already downloads (curie_ngd, tier0-info-for-overlay) are not repeated
    # here -- use arax_pathfinder_sqlite_paths() for those.
    # {version} in a filename template is filled from arax_tier_version.
    # Each *_url, when set, replaces the default {arax_dbs_base_url}/{filename}
    # for that one file (the defaults are placeholders until the real files are
    # published).
    arax_dbs_dir: str = "arax_dbs"
    # tier0-20260928 (DEC-30): curie_to_pmids is int32 PMID blobs, and the
    # ExplainableDTD mapping tables use the extra_attributes schema
    arax_tier_version: str = "tier0-20260928"
    arax_dbs_base_url: str = "https://kg2webhost.rtx.ai/tier0-20260928"
    arax_curie_to_pmids_sqlite_filename: str = "curie_to_pmids_v1.0_{version}.sqlite"
    arax_curie_to_pmids_url: str = ""
    arax_explainable_dtd_db_filename: str = (
        "ExplainableDTD_v1.0-{version}-all_with_paths.db"
    )
    arax_explainable_dtd_url: str = ""
    # xCRG's fixed TF edges (shepherd_utils/arax_xcrg_tf_store.py). Built from
    # one version of Retriever's graph, which it records; optional.
    arax_xcrg_tf_edges_sqlite_filename: str = "xcrg_tf_edges_v1.0_{version}.sqlite"
    arax_xcrg_tf_edges_url: str = ""
    arax_autocomplete_sqlite_filename: str = "autocomplete_v1.0_{version}.sqlite"
    arax_autocomplete_url: str = ""
    arax_fda_approved_drugs_filename: str = "fda_approved_drugs_v1.0.pickle"
    arax_fda_approved_drugs_url: str = ""
    # COHD stays on its KG2.8.0 build, as in ARAX (DEC-6).
    arax_cohd_db_filename: str = "COHDdatabase_v1.0_KG2.8.0.db"
    arax_cohd_url: str = ""
    # End of ARAX configs

    pathfinder_redis_host: str = "host.docker.internal"
    pathfinder_redis_port: int = 6383
    pathfinder_redis_password: str = "supersecretpassword"
    pathfinder_pmid_db: int = 1
    pathfinder_curies_db: int = 2

    omnicorp_curies_lmdb_path: str = "/app/omnicorp_lmdb/curies.lmdb"
    omnicorp_shared_counts_lmdb_path: str = "/app/omnicorp_lmdb/shared_counts.lmdb"
    # The shared counts as a flat CSR file (shepherd_utils/omnicorp_csr.py;
    # build it from the LMDB with scripts/convert_omnicorp_shared_counts.py).
    # About a third of the LMDB's size and far fewer disk reads per query.
    omnicorp_shared_counts_csr_path: str = "/app/omnicorp_lmdb/shared_counts.csr"
    # Which shared-counts store aragorn.omnicorp reads: "csr", "lmdb", or
    # "auto" -- the CSR file when it exists, otherwise the LMDB. "shadow"
    # reads both for every query: the LMDB's counts are the ones used, and the
    # CSR file's are compared with them and both lookups timed.
    omnicorp_shared_counts_backend: str = "auto"
    # Shadow mode appends one JSON line per query here (timings, and whether
    # the two stores agreed); empty to only log. Summarise the file with
    # scripts/omnicorp_shadow_report.py.
    omnicorp_shadow_log_path: str = "/app/logs/omnicorp_shadow.jsonl"
    # Read the CSR file through once at worker startup (in the background) so
    # the first queries don't pay for a cold page cache. Turn off where the
    # file is larger than the memory the pod can spare for page cache.
    omnicorp_shared_counts_warm: bool = True

    # aragorn.graphenrich (graph enrichment): the read-only DuckDB
    # graph, volume-mounted like the omnicorp LMDBs (build one with
    # workers/aragorn_graphenrich/build_duckdb.py). The limits apply per
    # pool child, so the worker's memory is about pool size x memory_limit.
    graphenrich_duckdb_path: str = "/app/graphenrich/graphenrich.duckdb"
    graphenrich_duckdb_memory_limit: str = "1GB"
    graphenrich_duckdb_max_temp_directory_size: str = "8GB"
    graphenrich_duckdb_threads: int = 2
    # Where DuckDB spills; empty uses /tmp/graphenrich-duckdb-<pid>.
    graphenrich_duckdb_temp_directory: str = ""
    # Where the worker fetches the database on startup when it is missing: a
    # .tar.gz holding graphenrich.duckdb (the basename of
    # graphenrich_duckdb_path) at its top level, extracted into that
    # file's directory. Empty skips the download.
    graphenrich_duckdb_url: str = (
        "https://stars.renci.org/var/translator/ac/answer-coalesce-hierarchy-pruned-2026-9-14.duckdb"
    )

    pathfinder_embeddings_dir: str = "/app/pathfinder_embeddings"
    pathfinder_search_graph_dir: str = "/app/pathfinder_search_graph"

    # First-run data downloads for local docker compose development. When set,
    # the worker fetches a ``.tar.gz`` from this URL on startup (if the LMDB
    # files aren't already present) and extracts it into the volume-mounted data
    # directory, so a new developer doesn't have to source the large datasets by
    # hand. Empty by default: production mounts the data out of band, so the
    # download is skipped there. See shepherd_utils/data_download.py.
    omnicorp_lmdb_url: str = ""
    pathfinder_embeddings_url: str = ""
    pathfinder_search_graph_url: str = ""

    # Socket timeout (seconds) for those startup dataset downloads. This bounds
    # each individual blocking socket operation -- the connect and every
    # subsequent read -- not the transfer as a whole, so a genuinely large file
    # still downloads for as long as it needs provided it keeps making progress.
    # Without it, urllib inherits Python's default of no timeout: a connection
    # that opens and then stalls (an egress proxy that swallows the request, a
    # server that accepts and never responds) hangs the worker's startup
    # forever, before it ever reaches the poll loop. That is silent -- the
    # worker never registers a heartbeat and never picks up a task, but it also
    # never crashes. With a timeout the download fails loudly instead. Set to 0
    # to restore the unbounded behavior.
    dataset_download_timeout_sec: float = 60.0

    otel_enabled: bool = True
    jaeger_host: str = "http://jaeger"
    jaeger_port: int = 4317

    # TTL (seconds) for every payload we stash in Redis: the query/response
    # blobs, each per-callback blob, the ready-callback set, and the logs.
    # It only has to outlast the longest query (minutes): finished work is
    # read from the cold store (see ``redis_hot_ttl`` below), so what this
    # governs is how long something that never finished -- a query that was
    # abandoned, a response whose archive write failed -- stays in Redis for
    # someone to look at. The default suits a local stack, where Redis shares
    # a laptop's memory; a deployment sets its own. Without a cold store
    # configured this is also how long a finished response stays readable at
    # all, so such a deployment wants it much longer (it used to be 3 days).
    # The broker's ``volatile-ttl`` eviction policy drops the oldest
    # (nearest-expiry) blobs first if the cap is still reached.
    redis_ttl: int = 14400  # 4 hours
    # zstd settings for every blob Shepherd stores (shepherd_utils.db
    # compress_blob). Level 1 with worker threads compresses a 12-24 MB
    # response about 3x faster than the library default (level 3, one
    # thread), for about the same ratio on TRAPI JSON (10.7x vs 11.8x on a
    # real ARAX response, 23x vs 21x on a synthetic creative one). The frame
    # still carries its content size, which the response size guard reads.
    # ZSTD_THREADS: -1 = this container's CPU quota (cgroup aware), 0 = no
    # worker threads, n = n threads. zstd only splits inputs of a few MB or
    # more across threads, so small blobs are unaffected.
    zstd_level: int = 1
    zstd_threads: int = -1
    # With a cold store configured (ars_payload_dir / payload_s3_bucket),
    # Redis only has to hold a payload while it is hot: finished ARA
    # responses are archived there and finished ARS trees keep their final
    # merged result there. Once that copy exists, the Redis copies -- a
    # finished query's query, response and logs; every payload of a finished
    # ARS tree -- are given this TTL (seconds) instead of the rest of
    # ``redis_ttl``. It only has to cover the ARS picking a finished response
    # up, a redelivery of that hand-off, and clients still polling a tree
    # that has just completed; reads after it come from the cold store, and
    # re-warm Redis for this long. ``redis_ttl`` stays the TTL of everything
    # still in flight, and of everything when no cold store is configured.
    redis_hot_ttl: int = 1800  # 30 minutes

    # Cap on the number of log entries kept per query. Each query's logs are a
    # Redis list that every stage appends to, and every reader -- finish_query
    # when it delivers, the sync /query and /response endpoints, and the
    # /asyncquery_status endpoint the ARS polls -- loads the whole list and
    # parses every entry. Nothing bounded it: a retry loop that logged a
    # traceback per iteration for hours left one query with 781k entries and a
    # 1GB log list, which every one of those readers then loaded into several
    # GB of memory. Appends now trim the list to the newest N entries in the
    # same round trip, so the most recent entries (including the CRITICAL line
    # a failed query ends with) always survive. 0 disables the cap.
    query_max_log_entries: int = 10000

    # Retention for the durable query-state table (``shepherd_brain``). Postgres
    # has no native row TTL, so the monitor janitor purges terminal queries
    # (COMPLETED/ABANDONED) -- and any leftover callbacks -- this many days after
    # they finished. This is the durable-table analog of ``redis_ttl``, which
    # already expires the query payloads in Redis. In-flight queries are never
    # touched regardless of age. Set to 0 to disable purging.
    query_retention_days: int = 30

    # Reclaim of orphaned Redis Streams messages from dead consumers.
    # Per-stream overrides live in shepherd_utils/reclaim.PER_STREAM_MIN_IDLE_SEC;
    # this default applies to streams not listed there (fast workers). The
    # whole query has a ~5-minute upstream budget, so reclaim needs to fire
    # quickly enough that a retry has time to finish.
    reclaim_min_idle_sec: int = 30
    reclaim_interval_sec: int = 10
    reclaim_max_batch: int = 50

    # Whole-query wall-clock budget, in seconds. The ARS and the other external
    # callers stop waiting for a Shepherd query after ~5 minutes, and the
    # synchronous /query endpoint gives up around the same point, so work done
    # past this is work nobody receives -- it only takes worker slots (and
    # process-pool children) away from queries that can still be answered. Each
    # query is stamped with an absolute deadline at intake and it travels with
    # the task; a worker that picks up a task whose query is past it skips the
    # operation and routes the query straight to finish_query, which settles
    # its state in Postgres, reaps its callbacks, saves its logs and delivers
    # whatever was gathered. A client asking to wait longer (TRAPI
    # parameters.timeout) is not cut short -- the larger of the two wins. Set to
    # 0 to disable the deadline entirely (the previous behavior: tasks run
    # however old they are, and only the monitor's abandoned-query reaper --
    # monitor_abandoned_query_sec -- eventually settles the row).
    query_timeout_sec: float = 300.0

    # Poison-pill circuit breaker. A task that keeps killing its worker before it
    # can ack (e.g. a payload so large that decoding/sorting it trips the cgroup
    # OOM killer -- an uncatchable SIGKILL that no in-process try/except can turn
    # into a clean finish_query) is re-delivered forever: the worker dies, the
    # message stays pending, reclaim hands it to the next worker, which also dies.
    # Redis Streams increments a per-message delivery counter on every (re)claim;
    # once a reclaimed message has been delivered at least this many times without
    # completing, we stop retrying and dead-letter it (ack + route to finish_query
    # with an ERROR status) so one bad task can no longer crash-loop the whole
    # queue for hours. Kept above 1 so a genuine transient (a one-off broker blip
    # or a rollout that interrupts a task mid-flight) still gets retried. 0
    # disables the breaker (unbounded retries -- the old behavior).
    #
    # The same number bounds the merge_message worker's per-query crash
    # counter (shepherd_utils/db.py, bump_merge_crashes): each merge pass is
    # counted in Redis before it starts and cleared when it returns, so a pass
    # that took the process down with it -- child or whole container -- is
    # still counted on the next pod. Once a response's merge has crashed this
    # many times without completing, the query is failed RESPONSE_TOO_LARGE
    # instead of being retried again. This is what actually stops a merge OOM
    # crash loop: the stream-message delivery count above can't, because a
    # query has one wake message per callback and every one re-drains the
    # same ready set.
    max_task_deliveries: int = 3

    # Pre-flight response-size guard for the message-processing workers. Loading a
    # stored TRAPI response decompresses it and JSON-parses it into a Python
    # object tree that is ~5-6x the uncompressed JSON for TRAPI-shaped data; that
    # tree also briefly coexists with the decompressed bytes, so peak memory while
    # decoding is roughly (uncompressed size) x 6-7 plus the process baseline. A
    # large enough response blows past the container memory limit for a fraction
    # of a second and is OOM-killed (invisible to a coarse memory dashboard). A
    # worker can cheaply read the response's *uncompressed* size from the zstd
    # frame header (GETRANGE of a few bytes, no load, no decompress) before
    # fetching it and fail the task gracefully instead of OOMing. This is the
    # uncompressed size (what you'd see from the /response endpoint), so size it
    # off the memory limit and the ~6-7x peak multiplier: for a 2Gi pod, keeping
    # the decode peak under ~1.8Gi means capping uncompressed size around 200-250M
    # (tune from the size of a known-bad response). Accepts Kubernetes-style sizes
    # ("250MB", "256Mi", ...) or a plain byte count; 0 (or unparseable) disables
    # the guard -- the delivery-count breaker above is the always-on backstop.
    #
    # Enforced in two places. Every standard worker checks the response before
    # loading it (run_task_lifecycle), and finish_query checks it before
    # delivering. The merge_message worker treats it as the budget for the
    # accumulated response: a single callback over it, an accumulator already
    # over it, or an accumulator that ends a merge pass over it all fail the
    # query. Merge passes are sized so the accumulator plus the callbacks
    # folded in one pass stay within the cap (one callback is always folded, so
    # the overshoot within a pass is at most one callback, itself under the
    # cap): budget peak memory for the merge pod at roughly 2 x this x 6-7.
    # A breach never produces a partial answer -- the whole response is
    # discarded and the query finishes RESPONSE_TOO_LARGE with an empty
    # message saying so (shepherd_utils/response_limit.py).
    # 250M by default, as deployments run it (C2-4).
    max_response_size: str = "250M"
    # How many *uncompressed* response bytes finish_query works on at once.
    # Each task holds its response, plus a transient second copy while the
    # delivery payload is built, for up to the whole callback retry ladder, so
    # admitting tasks by count let a few large responses OOM the pod. A
    # response larger than this budget still runs, alone. Accepts the same
    # sizes as above; 0 admits by count only (TASK_LIMIT).
    finish_query_inflight_bytes: str = "1G"

    # Graceful shutdown. On SIGTERM/SIGINT (Kubernetes sends SIGTERM on every
    # rollout, scale-down and node drain) a worker stops pulling new tasks and
    # waits up to this long for in-flight tasks to finish before exiting, so the
    # recycling the orchestrator already does is clean instead of lossy. Tasks
    # that don't finish in the window are left in the stream for Redis reclaim.
    # Keep this comfortably below the deployment's terminationGracePeriodSeconds.
    worker_drain_timeout_sec: float = 30.0

    # Broker liveness self-heal. Each task-processing worker tracks how long it
    # has gone without a successful broker read. If that exceeds this many
    # seconds the worker exits non-zero so Kubernetes reschedules it with a fresh
    # connection -- this recovers a single worker whose connection has wedged
    # (half-open socket, stale conntrack entry) while its peers stay healthy.
    #
    # Deliberately generous: a brief broker blip self-heals via reconnect long
    # before this trips, and during a real fleet-wide broker outage every worker
    # runs this full window before exiting, so Kubernetes recycles the fleet
    # slowly (one restart per window per pod) instead of a tight crash loop. The
    # health clock also starts fresh on boot, so a pod that starts during an
    # outage gets a full window before exiting. A single wedged worker's in-flight
    # tasks are reclaimed by its peers meanwhile, so a long window is cheap. Set
    # to 0 to disable the self-exit entirely.
    broker_unhealthy_exit_sec: float = 300.0

    # Per-task ceiling for the CPU-bound workers' process pool. Each overlay /
    # merge / ranking runs in a pool child; if one exceeds this, the child is
    # killed and the task fails to finish_query rather than holding a pool slot
    # (and, with a small pool, stalling the whole worker) indefinitely. Without
    # a cap a pathological query can run for hours. Per-Deployment override via
    # POOL_TASK_TIMEOUT_SEC; 0 disables the timeout.
    pool_task_timeout_sec: float = 300.0

    # score_paths gets a tighter ceiling than the shared default: scoring runs
    # at the tail of a query whose lookups were already bounded by
    # lookup_timeout, so a scoring that outlives that budget is past the point
    # of being useful to the client. Matching the two keeps the worst case for
    # a single query's scoring stage predictable. Per-Deployment override via
    # SCORE_PATHS_TASK_TIMEOUT_SEC; 0 disables the timeout.
    score_paths_task_timeout_sec: float = 210.0

    # Which scorer the aragorn.score worker runs (ARAGORN_SCORER):
    #   rust    the Rust port (the aragorn_score_rs module built into the
    #           worker image), falling back to python for a task it can't
    #           score, or if the module isn't installed (the default);
    #   python  the Ranker in workers/aragorn_score/worker.py;
    #   shadow  python scores and saves as usual; then rust scores the same
    #           input, and the worker log says how far apart the two are and
    #           how long each took. The response is python's.
    # An unknown value logs a warning and runs python.
    aragorn_scorer: str = "rust"
    # The Rust scorer's effective-resistance solve (ARAGORN_SCORER_SOLVER):
    # "cholesky" (fast; falls back to svd where it wouldn't match numpy's
    # lstsq) or "svd" (lstsq's method throughout).
    aragorn_scorer_solver: str = "cholesky"
    # In shadow mode, save the input of every query the two scorers disagree
    # on to this directory, as <response_id>.json.zst, for reproducing it
    # (benchmarks/aragorn_score/run.sh takes the file). Empty: don't save.
    # At most aragorn_shadow_dump_max files are written per worker process.
    aragorn_shadow_dump_dir: str = ""
    aragorn_shadow_dump_max: int = 20

    # Recycle each process-pool child after this many tasks. A child that once
    # processed a very large message keeps that peak RSS for its whole life
    # (freed memory isn't fully returned to the OS), so long-lived children
    # ratchet a worker toward its cgroup limit over time. Recycling returns that
    # memory; the spawn cost is amortized over the interval. Per-Deployment
    # override via POOL_MAX_TASKS_PER_CHILD; 0 disables recycling.
    pool_max_tasks_per_child: int = 100

    # Spawn every process-pool child when the pool is created (and again when
    # it is rebuilt) instead of on first use, and run the pool's warmup hook
    # in each child as it starts. A spawned child re-imports its worker module
    # before it can run anything (~0.7-1.5s), which otherwise lands on the
    # first task each child runs: in benchmarks/e2e, the first few queries
    # after a start took up to ~4s longer than warm ones. Costs each child's
    # idle memory from startup, and a burst of CPU while they all import.
    # Every pool reads it (shepherd_utils.process_pool.prewarm).
    pool_prewarm: bool = True

    # Event-loop liveness watchdog. A daemon thread force-exits the process if
    # the asyncio loop stops ticking for this long, turning any loop wedge (an
    # unexpected blocking call, a deadlock) into a Kubernetes restart instead of
    # an indefinite hang with a silently-dead heartbeat. The heavy work is
    # offloaded to the process pool, so the loop should never block for more than
    # a fraction of a second; this window is far above any legitimate pause. Set
    # to 0 to disable.
    worker_loop_stall_exit_sec: float = 60.0

    # merge_message worker. Callbacks for one query are coalesced into a single
    # locked merge (one load/save of the growing response blob) and different
    # queries merge concurrently. A worker that loses the race for a query's
    # lock never waits -- it re-enqueues its wake task after this backoff and
    # goes to do other work, so the lock holder drains the query alone.
    merge_contention_backoff: float = 0.1
    # Cap on callbacks folded per lock-hold iteration to bound lock-hold time
    # under pathological bursts; leftover ready callbacks are swept by the next
    # drain iteration. 0 disables the cap (fold everything ready in one pass).
    merge_max_fold: int = 25
    # A merge that fails is retried by re-enqueueing its wake task. Space the
    # retries out (exponential from merge_retry_backoff, capped at
    # merge_retry_backoff_max) so a deterministic failure can't spin the worker,
    # and after merge_max_attempts consecutive failures give up on the batch --
    # discard those callbacks so the query merges the rest and finishes rather
    # than retrying an unmergeable payload until it times out. 0 attempts
    # disables the breaker (unbounded retries).
    merge_max_attempts: int = 3
    merge_retry_backoff: float = 1.0
    merge_retry_backoff_max: float = 10.0
    # Cap on how many log entries are lifted out of a single callback message.
    # Subservices report their retrieval work in the TRAPI ``logs`` list they
    # post back, and those entries are folded into the query's log list. A
    # chatty (or broken) one can return tens of thousands of them, which would
    # then be stored per query and echoed in the final response, so keep only
    # the first N. 0 disables the cap.
    merge_max_callback_logs: int = 1000

    # ------------------------------------------------------------------
    # Translator ARS (ported from NCATSTranslator/Relay). These mirror the
    # upstream env vars (TR_ENV, TR_NORMALIZER, ...) so a deployment can move
    # its existing configuration over unchanged.
    # ------------------------------------------------------------------
    # Which of the Shepherd-hosted ARAs (shepherd_utils/ars/aras.py) a
    # submitted query fans out to, as a comma-separated list of Shepherd
    # target names ("aragorn,arax"). Empty means every hosted ARA. A name
    # that is not a hosted ARA is logged and ignored.
    ars_enabled_aras: str = ""
    tr_normalizer: str = "https://nodenorm-es.ci.transltr.io/get_normalized_nodes"
    # Node annotation runs the biothings_annotator package in-process (as
    # upstream), in the ars_premerge or ars_merge worker's pool children (see
    # ars_annotation_mode below), which inherit the container's environment. The package's own env vars configure it, not
    # a Shepherd setting: SERVICE_PROVIDER_API_HOST (the BioThings host) and
    # ANNOTATOR_QUERY_BACKEND ("biothings", the package default, or
    # "elasticsearch" with ELASTICSEARCH_CONNECTION) -- the same variable
    # upstream Relay's deployment sets (Relay PR #888).
    # Where node annotation runs:
    #   "merge"    -- upstream's placement: in ars_merge's post-process, over
    #                 every merged version, under the parent's merge lock.
    #   "premerge" -- in ars_premerge, over each ARA response once it has
    #                 validated. Responses annotate in parallel and off the
    #                 merge lock, so a slow annotation no longer holds up
    #                 every later merge of the same query; the merge skips
    #                 the stage. An annotation failure is logged on the
    #                 response instead of marking the merged version E/444.
    #   "off"      -- never annotate (e.g. when the graph already carries
    #                 biothings_annotations attributes).
    # Nodes already carrying a biothings_annotations attribute are skipped in
    # every mode.
    ars_annotation_mode: Literal["merge", "premerge", "off"] = "premerge"
    # Whether ars_premerge validates an ARA's response against TRAPI 2.0 when
    # the query did not say. A query's own top-level ``validate`` flag on
    # /ars/api/submit always wins; this is only the default for queries that
    # send none. Off by default, as upstream Relay no longer validates (PRs
    # #922 / #925): a response is then merged as sent, and only a query sent
    # with ``"validate": true`` has an invalid response ended E/422. The
    # server reads it too (the response cache keys validated queries apart),
    # so give the server and ars_premerge the same value.
    ars_validate_responses: bool = False
    # Weighted RRF ranker fusion (upstream Relay PR #897) reorders each
    # merged version's results by the hosted ARAs' own rankings. Not a
    # Shepherd setting: shepherd_utils/ars/ranker_fusion.py reads upstream's
    # variables from the ars_merge container's environment on every merge,
    # with upstream's fall-backs -- ARS_RRF_ENABLED (default "true"),
    # ARS_RRF_ARAGORN_WEIGHT (default 0.9; ARAX gets 1 - weight) and
    # ARS_RRF_C (default 40).
    # AES key for decrypting stored notification-client secrets (upstream env
    # AES_MASTER_KEY). Empty disables signed notifications.
    aes_master_key: str = ""
    # Timeout sweep (upstream celery beat catch_timeout ran every 180s; the
    # watchdog loop runs more often -- parity is on the age thresholds, which
    # are per message kind and match upstream exactly).
    ars_watchdog_interval_sec: float = 60.0
    ars_timeout_standard_sec: float = 300.0  # 5 min
    # NOTE: upstream's log message says 10 minutes, but the code compares
    # against now-5min (tasks.py catch_timeout_async, max_time_pathfinder).
    # The code's behavior is what parity is measured against.
    ars_timeout_pathfinder_sec: float = 300.0  # 5 min
    ars_timeout_merge_sec: float = 480.0  # 8 min
    # Shepherd-native: upstream never times a parent out. A parent whose
    # children have all finished and whose tree has been quiet this long is
    # stalled -- the event that should have completed it was lost -- and the
    # watchdog moves it on (shepherd_utils.ars.lifecycle.settle_parent).
    ars_parent_stall_sec: float = 30.0
    # How old a stalled parent may get while responses still wait to be
    # merged. Past this it completes with what has been merged. With the sweep
    # interval on top it stays under the 10 minutes clients wait for a query.
    ars_timeout_parent_sec: float = 480.0  # 8 min
    # Upper bound on how far back the timeout sweep looks (by creation time).
    # 0 -- the default -- means no bound. Upstream capped this at 15 minutes,
    # which made a message unreapable forever once it aged past the window:
    # a sweep outage longer than (window - threshold) left it Running with no
    # path to a terminal status, and its parent never completed. The sweep is
    # bounded by ars_timeout_scan_limit instead.
    ars_timeout_scan_window_sec: float = 0.0
    # Most rows one sweep will examine, oldest first. Keeps a backlog from
    # turning a single pass into an unbounded scan.
    ars_timeout_scan_limit: int = 2000
    # Days after which non-retained message payload blobs are purged from
    # Postgres (row metadata is kept). Upstream has no purge job of its own --
    # only the retain flag honored by out-of-band cleanup -- so this is the
    # Shepherd-native equivalent. 0 disables. Trees that back a live
    # response-cache entry (see the cache block below) are exempt for as
    # long as their generation is current; after an invalidation they fall
    # under this window like any other tree.
    ars_data_retention_days: int = 30
    # Where durable payload copies go (shepherd_utils/ars/payload_store.py).
    # Set, each message's payload is a file under this directory instead of
    # ars_message.data, so payloads stop filling the Postgres volume; it must
    # be a volume shared by the server and every ars_* worker (ReadWriteMany
    # in Kubernetes). Empty keeps payloads in Postgres. Payloads already in
    # Postgres stay readable either way.
    ars_payload_dir: str = ""
    # The same store in an S3 bucket instead of a directory (and with both
    # set, the bucket is used). Objects keep the directory layout as their
    # keys, under payload_s3_prefix. Credentials and region come from the
    # standard AWS chain (the pod's IAM role). payload_s3_endpoint_url is for
    # an S3-compatible service such as MinIO. A bucket has no capacity, so the
    # disk-pressure eviction below never runs against it.
    payload_s3_bucket: str = ""
    payload_s3_prefix: str = ""
    payload_s3_endpoint_url: str = ""
    # The store also archives every ARA response as its pipeline finished it
    # (shepherd_utils/response_archive.py): finish_query writes it, with the
    # query and its logs in the same object, for direct and ARS-originated
    # queries alike, and GET /response/{id} falls back to it once the Redis
    # copy has expired. Days the archive of a directly submitted query is
    # kept; the ARS watchdog purges older ones hourly. The archive of a query
    # the ARS dispatched belongs to its ARS tree instead and is kept and
    # dropped with it (ars_data_retention_days, the retain flag, the cache). 0 keeps them until disk pressure evicts them.
    # Nothing is archived unless a store is configured above.
    ara_response_retention_days: int = 30
    # Disk-pressure eviction on that volume (shepherd_utils/ars/retention.py).
    # Once it is this full, the watchdog evicts the payloads of whole finished
    # trees, oldest first, until it is back under the low mark. Trees backing
    # a response-cache entry go last (their entries are dropped with them);
    # retained trees are never evicted. A row's metadata stays, exactly as
    # after the age purge. Only applies when ars_payload_dir is set.
    ars_payload_evict_high_pct: float = 80.0
    ars_payload_evict_low_pct: float = 65.0
    # Days after which whole finished, non-retained ARS trees are deleted --
    # the rows themselves, not just their payloads -- so ars_message doesn't
    # grow forever. Counted from the newest update anywhere in the tree, and
    # should exceed ars_data_retention_days. Retained trees are kept. 0
    # disables.
    ars_row_retention_days: int = 90
    # ------------------------------------------------------------------
    # ARS response cache (docs/ARS_RESPONSE_CACHE_PLAN.md). A submit whose
    # canonical query graph matches a completed prior submit is answered by
    # copying that tree instead of fanning out; identical in-flight submits
    # coalesce onto one run. Entries never expire on their own -- they are
    # invalidated wholesale by bumping the cache generation (scripts/
    # ars_cache.py invalidate, or POST /ars/api/cache/invalidate).
    # ------------------------------------------------------------------
    # Master switch. Off, every submit behaves as if it carried bypass_cache.
    ars_cache_enabled: bool = True
    # Cache trees in which some ARA children ended in error / timed out. The
    # one case never cached regardless: an empty merged result where at
    # least one ARA errored ("nothing, because things failed").
    ars_cache_store_partial: bool = True
    # A pending entry whose leader has not completed after this long is
    # repaired by the watchdog: finished leaders are cached, anything else
    # hands leadership to the oldest waiter. Comfortably above the child
    # timeouts (5 min) plus merge (8 min).
    ars_cache_pending_max_sec: float = 1200.0
    # How long index rows of superseded generations linger before the
    # watchdog deletes them; only then do their source trees become
    # eligible for the ars_data_retention_days purge.
    ars_cache_stale_grace_sec: float = 86400.0
    # How long a ready entry keeps answering before it is retired and its
    # source tree becomes purgeable again. Nothing else retires a
    # current-generation entry, and a live entry exempts its whole tree from
    # the payload purge, so without a ceiling the cache pins every distinct
    # query it has ever seen. 0 disables expiry (unbounded growth).
    ars_cache_ready_max_age_sec: float = 7 * 86400.0
    # Bearer token for the cache admin routes (GET /ars/api/cache,
    # POST /ars/api/cache/invalidate). Empty disables the routes (403); the
    # upstream ARS has no admin auth, so nothing else on the surface uses it.
    # ars_notify delivers each client callback detached from the stream task
    # it came off, so one unreachable callback cannot pin a task slot. These
    # bound that: how many deliveries may be in flight per worker process,
    # and how long any single one may keep retrying.
    ars_notify_max_inflight: int = 50
    ars_notify_max_delivery_sec: float = 600.0
    # how long a shutting-down ars_notify waits for in-flight deliveries
    ars_notify_drain_sec: float = 15.0

    ars_admin_token: str = ""

    # Monitor (dashboard) worker
    # Bearer token for the monitor's POST /api/admin/* routes (one of which
    # ACKs and deletes queued work). Empty disables the routes (403), as for
    # ars_admin_token; the dashboard's read-only routes are unaffected.
    monitor_admin_token: str = ""
    monitor_port: int = 5440
    monitor_poll_interval_sec: float = 3.0
    # History samples are persisted on a slower cadence than the live UI tick.
    # Default 30s keeps a few days of trend data without ballooning Redis.
    monitor_history_interval_sec: float = 30.0
    monitor_history_days: int = 3
    # On monitor startup we suppress worker-down alerts for this long so the
    # whole stack coming up at once doesn't spam Slack before workers have
    # had a chance to register their heartbeats.
    monitor_startup_grace_sec: int = 90
    # When several workers go down close together (e.g. a laptop going to
    # sleep), buffer their down-alerts for this long and send ONE combined
    # Slack/email message listing every downed worker instead of one message
    # per worker. The poll loop ticks faster than this, so the buffer flushes
    # on a normal tick without a dedicated timer.
    monitor_down_debounce_sec: float = 5.0
    # Broker (Redis) availability alerting. The poller pings the broker each
    # tick. The broker must stay unreachable for this long before we fire the
    # single ``broker_down`` alert, so a one-off slow/blip probe doesn't trip
    # it. Sized above the broker socket_timeout (7s) for that reason.
    monitor_broker_down_grace_sec: float = 15.0
    # After the broker recovers, worker-down alerts are suppressed for this long.
    # A broker restart wipes/staleness the heartbeat keys, so every worker type
    # momentarily reads as zero-alive until it re-registers (heartbeat interval
    # 5s, TTL 15s). Suppressing for this window turns the "all workers down"
    # flood into just the ``broker_down``/``broker_recovered`` pair; a worker
    # that is *genuinely* still down once the window elapses alerts as normal.
    monitor_broker_recovery_grace_sec: int = 30
    # When the Redis broker hits its maxmemory cap and starts evicting keys, the
    # short-TTL worker heartbeat keys are prime eviction targets (the deployment
    # uses volatile-ttl, which sheds nearest-expiry keys first). Evicting a live
    # worker's heartbeat makes it momentarily read as zero-alive even though it
    # never disconnected -- key eviction doesn't close client connections. To
    # stop that from firing a flood of bogus worker-down/crash alerts, worker-down
    # alerts are suppressed while eviction is active and for this long after the
    # last observed eviction, giving heartbeats (interval 5s, TTL 15s) time to be
    # re-registered. A worker that is genuinely still down once the window
    # elapses alerts as normal.
    monitor_redis_eviction_grace_sec: int = 30
    # Redis broker memory-pressure alerting. Modeled on the broker/postgres
    # health alerts (an automatic engine state machine, not a YAML rule): a
    # single alert when usage crosses a threshold, at most one re-notify per
    # cooldown while it stays elevated, and a recovery alert when it falls back
    # below the warning threshold. The critical alert supersedes the warning
    # one, so crossing the critical line never also sends the warning alert.
    # All no-ops when the broker runs uncapped (maxmemory 0).
    monitor_redis_memory_warning_pct: float = 85.0
    monitor_redis_memory_critical_pct: float = 95.0
    # An elevated level must hold this long before it alerts (and a drop must
    # hold this long before it clears), so a brief spike/dip doesn't trip it.
    monitor_redis_memory_grace_sec: float = 120.0
    # Re-notify backoff while memory stays elevated -- a full day by default, so
    # a sustained condition reminds once a day rather than every few minutes.
    monitor_redis_memory_cooldown_sec: float = 86400.0
    # Above this, the critical alert fires on the first tick, skipping the
    # grace window: a broker that goes from fine to OOM-killed in under the
    # grace (a burst of concurrent large queries) otherwise never alerts.
    monitor_redis_memory_immediate_pct: float = 98.0
    # The broker container's memory limit, set from the SAME Helm value as the
    # pod's ``resources.limits.memory`` (e.g. "25Gi"). ``used_memory`` against
    # ``maxmemory`` only sees the data: the kernel OOM-kills on the container's
    # whole footprint -- RSS (data + fragmentation) plus the pages a snapshot or
    # AOF-rewrite fork has copied. With this set, the memory alert also tracks
    # that footprint against the limit and fires on whichever is higher. Empty
    # disables the footprint check.
    redis_memory_limit: str = ""
    # ``redis_memory_limit`` describes the Redis that serves the broker role.
    # A role given a Redis of its own (``redis_<role>_host`` /
    # ``_sentinel_master``) runs in another container with another limit; set
    # that container's limit here to get the same footprint check for it.
    # Empty skips the footprint check for that instance (its data-vs-maxmemory
    # check still runs). Ignored for a role that shares the broker's Redis.
    redis_data_memory_limit: str = ""
    redis_lock_memory_limit: str = ""
    redis_logs_memory_limit: str = ""
    # Replication alerting (#201), per Redis instance. A no-op for an instance
    # that has never reported a connected replica (the single-server default).
    # An instance with fewer connected replicas than it has had, a replica
    # still syncing, or one lagging past either threshold below, must stay
    # that way this long before the monitor alerts (and be healthy this long
    # before it reports recovery), so a replica reconnecting after a blip is
    # silent.
    monitor_redis_replica_grace_sec: float = 60.0
    # A replica lags when the primary last heard from it more than this many
    # seconds ago (INFO ``slaveN`` ``lag``; healthy is 0-1) ...
    monitor_redis_replica_lag_sec: float = 30.0
    # ... or when it is this many bytes of replication stream behind the
    # primary: what a failover right now would lose. Sized above a burst of
    # multi-megabyte payloads in transit. 0 disables the byte check.
    monitor_redis_replica_lag_bytes: int = 268435456  # 256 MiB
    # Each instance's write rate is the growth of INFO ``total_net_input_bytes``
    # per second, smoothed over about this long (an exponential moving
    # average) so one burst between two polls doesn't swing it.
    monitor_redis_write_rate_window_sec: float = 60.0
    # Eviction window (#201): maxmemory / write rate, i.e. how long a newly
    # written key survives once the instance is at its cap and evicting
    # oldest-first. The monitor alerts when an instance at or above
    # ``..._near_cap_pct`` percent of maxmemory has a window shorter than
    # ``..._min_sec``. 0 (the default) derives the minimum from the longest
    # query budget, ``ars_timeout_merge_sec`` x ``..._safety_factor``: below
    # that, eviction takes the payloads of queries that are still running.
    monitor_redis_eviction_window_min_sec: float = 0.0
    monitor_redis_eviction_window_safety_factor: float = 2.0
    monitor_redis_eviction_window_near_cap_pct: float = 90.0
    # Postgres availability alerting. Same debounce idea as the broker: Postgres
    # must stay unreachable this long before the single ``postgres_down`` alert
    # fires, so a transient query timeout doesn't trip it. No recovery-grace
    # counterpart is needed -- a Postgres outage doesn't zero out the worker
    # heartbeats (those live in Redis), so there's no derived alert flood to
    # suppress on the way back.
    monitor_postgres_down_grace_sec: float = 15.0
    # A query that never reaches COMPLETED this long after it started is treated
    # as abandoned (the worker driving it almost certainly crashed). The janitor
    # marks it ABANDONED and clears its pending callbacks. Must comfortably
    # exceed the whole-query upstream budget (~5 min) so genuinely in-flight
    # queries are never reaped; the default matches the callback-age alert.
    monitor_abandoned_query_sec: float = 600.0
    # After a broker Redis restart (spotted by its run_id changing), the
    # monitor waits for Redis to finish loading and then this long before
    # finishing, as errors, the queries that lost their data in it (see
    # workers/monitor/recovery.py). The wait lets the workers that were
    # holding those queries fail them on their own first, so none is
    # finished twice.
    monitor_redis_restart_grace_sec: float = 60.0
    monitor_alerts_config: str = "/app/monitor_alerts.yaml"
    slack_webhook_url: str = ""
    alert_email_to: str = ""
    alert_email_from: str = ""
    smtp_host: str = ""
    smtp_port: int = 587
    smtp_user: str = ""
    smtp_password: str = ""
    smtp_use_tls: bool = True

    @property
    def pg_volume_capacity_bytes(self) -> int:
        """Configured Postgres volume size in bytes (0 if unset)."""
        return parse_size_to_bytes(self.pg_volume_capacity)

    @property
    def redis_memory_limit_bytes(self) -> int:
        """Broker container memory limit in bytes (0 if unset)."""
        return parse_size_to_bytes(self.redis_memory_limit)

    @property
    def callback_max_request_size_bytes(self) -> int:
        """Max accepted ``/callback`` body in bytes (0 disables the limit)."""
        return parse_size_to_bytes(self.callback_max_request_size)

    @property
    def query_max_request_size_bytes(self) -> int:
        """Max accepted ``/query``/``/asyncquery`` body in bytes (0 disables)."""
        return parse_size_to_bytes(self.query_max_request_size)

    @property
    def finish_query_inflight_bytes_value(self) -> int:
        return parse_size_to_bytes(self.finish_query_inflight_bytes)

    @property
    def max_response_size_bytes(self) -> int:
        """Max uncompressed response size in bytes (0 disables the guard)."""
        return parse_size_to_bytes(self.max_response_size)


settings = Settings()
