#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import hashlib
import json
import logging
import os
import re
import time
import threading

from collections import defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from urllib.parse import urlparse, parse_qs

from psycopg2 import sql
from psycopg2.extensions import parse_dsn

import psycopg2
import psycopg2.extras
from prometheus_client import CollectorRegistry, Gauge, generate_latest, CONTENT_TYPE_LATEST


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s"
)

LOG = logging.getLogger("citus_exporter")

DSN = os.getenv(
    "CITUS_DSN",
    "postgresql://postgres@localhost:5432/postgres"
)

EXPORTER_ADDR = os.getenv("CITUS_EXPORTER_ADDR", "0.0.0.0")
EXPORTER_PORT = int(os.getenv("CITUS_EXPORTER_PORT", "9432"))

CONNECT_TIMEOUT = int(os.getenv("CITUS_CONNECT_TIMEOUT", "5"))
STATEMENT_TIMEOUT_MS = int(os.getenv("CITUS_STATEMENT_TIMEOUT_MS", "5000"))

TOP_QUERIES_LIMIT = int(os.getenv("TOP_QUERIES_LIMIT", "5"))


TABLE_SIZE_ENABLED = os.getenv("TABLE_SIZE_ENABLED", "1").lower() in (
    "1",
    "true",
    "yes",
    "on",
)

# Кэш результатов, чтобы не опрашивать все шарды при каждом scrape.
TABLE_SIZE_CACHE_TTL_SECONDS = int(
    os.getenv("TABLE_SIZE_CACHE_TTL_SECONDS", "60")
)

# Сколько шардов обрабатывать за один запрос к worker-узлу.
TABLE_SIZE_BATCH_SIZE = int(
    os.getenv("TABLE_SIZE_BATCH_SIZE", "500")
)

# Если 1, брать только worker-узлы: pg_dist_node.groupid > 0.
# Если координатор тоже участвует в размещениях, поставьте 0.
TABLE_SIZE_WORKERS_ONLY = os.getenv("TABLE_SIZE_WORKERS_ONLY", "1").lower() in (
    "1",
    "true",
    "yes",
    "on",
)

# Какую функцию размера использовать:
# pg_relation_size         -- только основная таблица
# pg_total_relation_size   -- таблица + индексы + TOAST
# pg_table_size            -- таблица + TOAST, без индексов
TABLE_SIZE_FUNCTION = os.getenv(
    "TABLE_SIZE_FUNCTION",
    "pg_total_relation_size"
).lower()

ALLOWED_TABLE_SIZE_FUNCTIONS = {
    "pg_relation_size",
    "pg_total_relation_size",
    "pg_table_size",
}

if TABLE_SIZE_FUNCTION not in ALLOWED_TABLE_SIZE_FUNCTIONS:
    TABLE_SIZE_FUNCTION = "pg_total_relation_size"

# Если 1, в топ медленных запросов не попадают запросы с пустым query.
# По умолчанию включено, потому что у citus_run_command query часто пустой.
TOP_SKIP_EMPTY_QUERY = os.getenv("TOP_SKIP_EMPTY_QUERY", "1").lower() in (
    "1",
    "true",
    "yes",
    "on",
)

# Если 1, в топ попадают только active-запросы.
TOP_ONLY_ACTIVE = os.getenv("TOP_ONLY_ACTIVE", "0").lower() in (
    "1",
    "true",
    "yes",
    "on",
)

GPID_RE = re.compile(r"gpid=(\d+)")


SQL = """
SELECT
    datname,
    client_addr::text AS client_addr,
    usename,
    application_name,
    state,
    wait_event_type,
    wait_event,
    backend_type,
    nodeid::text AS nodeid,
    substring(application_name FROM 'gpid=([0-9]+)') AS gpid,
    backend_xid::text AS backend_xid,

    COALESCE(
        EXTRACT(EPOCH FROM (query_start - xact_start )),
        0
    )::float AS xact_query_diff_seconds,

    -- Более практичная длительность запроса для поиска самых медленных.
    COALESCE(
        EXTRACT(EPOCH FROM (clock_timestamp() - query_start)),
        0
    )::float AS execute_time_seconds,

    query
FROM citus_stat_activity
WHERE backend_type = 'client backend'
"""

_table_size_cache = {
    "timestamp": 0.0,
    "data": None,
}

_table_size_cache_lock = threading.Lock()
_table_size_collect_lock = threading.Lock()




def is_citus_internal(application_name):
    """
    Определяет internal-сессию Citus.

    В разных версиях/сценариях application_name может быть:
      - citus_internal
      - citus_run_command gpid=...
      - что-то содержащее gpid=...

    Если у вас internal строго равен 'citus_internal',
    эту функцию можно упростить.
    """
    app = (application_name or "").strip().lower()

    if not app:
        return False

    if app == "citus_internal":
        return True

    if app.startswith("citus_run_command"):
        return True

    if "gpid=" in app:
        return True

    return False


def normalize_application_name(application_name):
    """
    Нормализуем application_name для Prometheus.

    Важно: нельзя оставлять сырой application_name с gpid в Prometheus labels,
    потому что gpid уникален и приведет к высокой cardinality.
    """
    if is_citus_internal(application_name):
        return "citus_internal"

    app = (application_name or "").strip()
    return app or "unknown"


def extract_gpid(application_name, sql_gpid=None):
    """
    Достаем gpid:
    1) из SQL-поля substring(application_name FROM 'gpid=([0-9]+)')
    2) fallback: регуляркой из application_name
    """
    if sql_gpid is not None:
        gpid = str(sql_gpid).strip()
        if gpid:
            return gpid

    match = GPID_RE.search(application_name or "")
    if match:
        return match.group(1)

    return None

def query(text):
    return text

def query_hash(text):
    if not text:
        return ""
    return hashlib.sha256(text.encode("utf-8", "ignore")).hexdigest()[:16]


def fetch_rows():
    conn = psycopg2.connect(
        DSN,
        connect_timeout=CONNECT_TIMEOUT,
        application_name="citus_exporter",
        options=f"-c statement_timeout={STATEMENT_TIMEOUT_MS}",
    )

    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(SQL)
            return cur.fetchall()
    finally:
        conn.close()


def normalize_node(nodeid):
    if nodeid is None:
        return "unknown"
    return str(nodeid)


def compute_stats(rows):
    nodes = set()

    total_by_node = defaultdict(int)
    simple_by_node = defaultdict(int)
    interconnect_by_node = defaultdict(int)
    blocked_by_node = defaultdict(int)

    distributed_gpids_global = set()
    distributed_gpids_by_node = defaultdict(set)

    top_candidates = []

    for row in rows:
        node = normalize_node(row.get("nodeid"))
        nodes.add(node)

        total_by_node[node] += 1

        application_name = row.get("application_name") or ""
        gpid = extract_gpid(application_name, row.get("gpid"))
        internal = is_citus_internal(application_name)

        if internal:
            # interconnect / citus internal sessions
            interconnect_by_node[node] += 1

            # распределенные сессии считаем по уникальным gpid
            if gpid:
                distributed_gpids_global.add(gpid)
                distributed_gpids_by_node[node].add(gpid)
        else:
            # простые сессии
            simple_by_node[node] += 1

        # заблокированные процессы
        wait_event_type = (row.get("wait_event_type") or "").strip().lower()
        wait_event = (row.get("wait_event") or "").strip().lower()

        if wait_event_type == "lock" and wait_event == "transactionid":
            blocked_by_node[node] += 1

        # топ медленных запросов
        state = (row.get("state") or "").strip().lower()
        query_text = row.get("query") or ""

        if TOP_ONLY_ACTIVE and state != "active":
            continue

        if TOP_SKIP_EMPTY_QUERY and not query_text.strip():
            continue

        try:
            execute_time_seconds = float(row.get("execute_time_seconds") or 0.0)
        except Exception:
            execute_time_seconds = 0.0

        top_candidates.append(
            {
                "nodeid": node,
                "datname": row.get("datname"),
                "client_addr": row.get("client_addr"),
                "usename": row.get("usename"),
                "application_name": application_name,
                "application_name_normalized": normalize_application_name(application_name),
                "internal": internal,
                "gpid": gpid,
                "state": row.get("state"),
                "wait_event_type": row.get("wait_event_type"),
                "wait_event": row.get("wait_event"),
                "backend_type": row.get("backend_type"),
                "backend_xid": row.get("backend_xid"),
                "xact_query_diff_seconds": row.get("xact_query_diff_seconds"),
                "execute_time_seconds": execute_time_seconds,
                "query": query_text,
            }
        )

    top_candidates.sort(
        key=lambda item: item.get("execute_time_seconds", 0.0),
        reverse=True,
    )

    top_queries = []

    for rank, item in enumerate(top_candidates[:TOP_QUERIES_LIMIT], start=1):
        item = dict(item)
        item["rank"] = rank
        # item["query_hash"] = query_hash(item.get("query") or "")
        item["query"] = item.get("query") or ""
        top_queries.append(item)

    return {
        "nodes": nodes,
        "total_by_node": total_by_node,
        "simple_by_node": simple_by_node,
        "interconnect_by_node": interconnect_by_node,
        "blocked_by_node": blocked_by_node,
        "distributed_sessions_total": len(distributed_gpids_global),
        "distributed_sessions_by_node": {
            node: len(gpids)
            for node, gpids in distributed_gpids_by_node.items()
        },
        "top_queries": top_queries,
    }


def build_prometheus_registry(stats, table_stats=None):
    registry = CollectorRegistry()

    Gauge(
        "citus_up",
        "1 if citus_stat_activity was queried successfully",
        registry=registry,
    ).set(1)

    sessions_total = Gauge(
        "citus_sessions",
        "Total client backend sessions by Citus node",
        ["nodeid"],
        registry=registry,
    )

    sessions_simple = Gauge(
        "citus_sessions_simple",
        "Simple sessions, not Citus internal, by Citus node",
        ["nodeid"],
        registry=registry,
    )

    sessions_interconnect = Gauge(
        "citus_sessions_interconnect",
        "Citus internal sessions by Citus node",
        ["nodeid"],
        registry=registry,
    )

    blocked_by_node = Gauge(
        "citus_processes_blocked_transactionid",
        "Processes waiting on Lock/transactionid by Citus node",
        ["nodeid"],
        registry=registry,
    )

    distributed_total = Gauge(
        "citus_distributed_sessions",
        "Unique gpid values extracted from Citus internal application_name",
        registry=registry,
    )

    distributed_by_node = Gauge(
        "citus_distributed_sessions_by_node",
        "Unique gpid values extracted from Citus internal application_name by Citus node",
        ["nodeid"],
        registry=registry,
    )

    slow_query = Gauge(
        "citus_query_slow_seconds",
        "Top slowest queries by execute_time_seconds",
        [
            "rank",
            "nodeid",
            "datname",
            "usename",
            "application_name_normalized",
            "query",
            # "query_hash",
        ],
        registry=registry,
    )

    Gauge(
        "citus_sessions_all",
        "Total client backend sessions in cluster",
        registry=registry,
    ).set(sum(stats["total_by_node"].values()))

    Gauge(
        "citus_sessions_simple_all",
        "Total simple sessions in cluster",
        registry=registry,
    ).set(sum(stats["simple_by_node"].values()))

    Gauge(
        "citus_sessions_interconnect_all",
        "Total Citus internal sessions in cluster",
        registry=registry,
    ).set(sum(stats["interconnect_by_node"].values()))

    Gauge(
        "citus_processes_blocked_transactionid_all",
        "Total processes blocked on Lock/transactionid in cluster",
        registry=registry,
    ).set(sum(stats["blocked_by_node"].values()))

    distributed_total.set(stats["distributed_sessions_total"])

    nodes = sorted(stats["nodes"])

    for node in nodes:
        sessions_total.labels(node).set(
            stats["total_by_node"].get(node, 0)
        )

        sessions_simple.labels(node).set(
            stats["simple_by_node"].get(node, 0)
        )

        sessions_interconnect.labels(node).set(
            stats["interconnect_by_node"].get(node, 0)
        )

        blocked_by_node.labels(node).set(
            stats["blocked_by_node"].get(node, 0)
        )

        distributed_by_node.labels(node).set(
            stats["distributed_sessions_by_node"].get(node, 0)
        )

    for item in stats["top_queries"]:
        slow_query.labels(
            str(item.get("rank", "")),
            item.get("nodeid", "unknown"),
            item.get("datname") or "",
            item.get("usename") or "",
            item.get("application_name_normalized") or "",
            # item.get("query_hash") or "",
            item.get("query") or "",
        ).set(float(item.get("execute_time_seconds", 0.0)))

    add_table_size_metrics(registry, table_stats)

    return registry

class SafeDict(dict):
    def __missing__(self, key):
        return ""


def get_base_conn_params():
    """
    Разбирает CITUS_DSN, чтобы потом подключаться к worker-узлам
    с теми же dbname/user/password/sslmode и т.д.
    """
    try:
        return parse_dsn(DSN)
    except Exception:
        LOG.warning("Failed to parse CITUS_DSN with parse_dsn")
        return {}


def add_statement_timeout(existing_options=""):
    """
    Добавляет statement_timeout к options для libpq.
    """
    statement_timeout = f"-c statement_timeout={STATEMENT_TIMEOUT_MS}"
    existing_options = (existing_options or "").strip()

    if existing_options:
        return f"{existing_options} {statement_timeout}"

    return statement_timeout


def connect_worker(nodename, nodeport):
    """
    Создает подключение к рабочему узлу Citus.

    По умолчанию использует параметры из CITUS_DSN, заменяя host/port.

    Если нужно подключаться к worker-узлам с отдельным DSN,
    задайте CITUS_WORKER_DSN_TEMPLATE, например:

      postgresql://user:password@{host}:{port}/{dbname}

    или:

      host={host} port={port} dbname={dbname} user={user} password={password}
    """
    template = os.getenv("CITUS_WORKER_DSN_TEMPLATE", "").strip()

    if template:
        base = get_base_conn_params()

        dsn = template.format_map(
            SafeDict(
                host=nodename,
                port=nodeport,
                dbname=base.get("dbname", ""),
                user=base.get("user", ""),
                password=base.get("password", ""),
            )
        )

        return psycopg2.connect(
            dsn,
            connect_timeout=CONNECT_TIMEOUT,
            options=add_statement_timeout(""),
        )

    params = dict(get_base_conn_params())

    params.pop("host", None)
    params.pop("port", None)
    params.pop("connect_timeout", None)

    existing_options = params.pop("options", "")

    params["host"] = nodename
    params["port"] = str(nodeport)
    params["connect_timeout"] = CONNECT_TIMEOUT
    params["options"] = add_statement_timeout(existing_options)

    return psycopg2.connect(**params)


def fetch_placement_rows():
    """
    Возвращает список размещений шардов по узлам Citus.
    """
    worker_filter = ""

    if TABLE_SIZE_WORKERS_ONLY:
        worker_filter = "AND n.groupid > 0"

    query = f"""
    SELECT
        n.nodeid::text AS nodeid,
        n.nodename,
        n.nodeport,
        s.logicalrelid::text AS logicalrelid,
        ns.nspname AS schema_name,
        c.relname AS table_name,
        s.shardid,
        format(
            '%I.%I',
            ns.nspname,
            c.relname || '_' || s.shardid
        ) AS shard_relation_quoted
    FROM pg_dist_node n
    JOIN pg_dist_placement p
        ON n.groupid = p.groupid
    JOIN pg_dist_shard s
        ON p.shardid = s.shardid
    JOIN pg_class c
        ON c.oid = s.logicalrelid
    JOIN pg_namespace ns
        ON ns.oid = c.relnamespace
    WHERE n.noderole = 'primary'
    {worker_filter}
    ORDER BY
        n.nodeid,
        s.logicalrelid,
        s.shardid
    """

    base_options = get_base_conn_params().get("options", "")

    conn = psycopg2.connect(
        DSN,
        connect_timeout=CONNECT_TIMEOUT,
        application_name="citus_exporter_table_size",
        options=add_statement_timeout(base_options),
    )

    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(query)
            return cur.fetchall()
    finally:
        conn.close()


def build_worker_union_query(batch, size_func_sql):
    """
    Строит запрос вида:

    SELECT 0 AS idx,
           COALESCE(pg_total_relation_size(to_regclass('schema.table_123')), 0) AS size_bytes
    UNION ALL
    SELECT 1 AS idx,
           COALESCE(pg_total_relation_size(to_regclass('schema.table_124')), 0) AS size_bytes
    ...

    idx нужен, чтобы потом сопоставить результат с table_name.
    """
    parts = []

    for idx, item in enumerate(batch):
        parts.append(
            sql.SQL(
                """
                SELECT
                    {idx} AS idx,
                    COALESCE({size_func}(to_regclass({shard_relation})), 0) AS size_bytes
                """
            ).format(
                idx=sql.Literal(idx),
                size_func=size_func_sql,
                shard_relation=sql.Literal(item["shard_relation"]),
            )
        )

    return sql.SQL(" UNION ALL ").join(parts)


def human_size(size_bytes):
    """
    Форматирует размер в человекочитаемый вид с 2 знаками после запятой.
    """
    size = float(size_bytes or 0)

    units = (
        "bytes",
        "kB",
        "MB",
        "GB",
        "TB",
        "PB",
    )

    unit_index = 0

    while abs(size) >= 1024.0 and unit_index < len(units) - 1:
        size /= 1024.0
        unit_index += 1

    return f"{size:.2f} {units[unit_index]}"

def collect_table_sizes():
    """
    Собирает размеры шардов с рабочих узлов Citus.

    Возвращает:
      - размеры по каждому узлу и таблице;
      - глобальный размер по каждой таблице;
      - ошибки по узлам.
    """
    placement_rows = fetch_placement_rows()

    nodes = {}

    for row in placement_rows:
        node_key = (
            str(row["nodeid"]),
            row["nodename"],
            int(row["nodeport"]),
        )

        table_label = f'{row["schema_name"]}.{row["table_name"]}'

        nodes.setdefault(node_key, []).append(
            {
                "table": table_label,
                "shard_relation": row["shard_relation_quoted"],
            }
        )

    per_node = []
    global_sizes = defaultdict(int)
    global_shard_counts = defaultdict(int)
    errors = []

    size_func_sql = sql.SQL(TABLE_SIZE_FUNCTION)

    for (nodeid, nodename, nodeport), items in nodes.items():
        table_sizes = defaultdict(int)
        table_shard_counts = defaultdict(int)

        try:
            conn = connect_worker(nodename, nodeport)

            try:
                for start in range(
                    0,
                    len(items),
                    TABLE_SIZE_BATCH_SIZE,
                ):
                    batch = items[start:start + TABLE_SIZE_BATCH_SIZE]

                    if not batch:
                        continue

                    query = build_worker_union_query(batch, size_func_sql)

                    with conn.cursor() as cur:
                        cur.execute(query)

                        for idx, size_bytes in cur.fetchall():
                            idx = int(idx)
                            size_bytes = int(size_bytes or 0)

                            item = batch[idx]
                            table_label = item["table"]

                            table_sizes[table_label] += size_bytes
                            table_shard_counts[table_label] += 1

            finally:
                conn.close()

            for table_label, size_bytes in table_sizes.items():
                shard_count = table_shard_counts[table_label]

                per_node.append(
                    {
                        "nodeid": nodeid,
                        "nodename": nodename,
                        "nodeport": nodeport,
                        "table": table_label,
                        "size_bytes": size_bytes,
                        "size_pretty": human_size(size_bytes),
                        "shard_count": shard_count,
                    }
                )

                global_sizes[table_label] += size_bytes
                global_shard_counts[table_label] += shard_count

        except Exception as exc:
            LOG.exception(
                "Failed to collect table sizes from node %s:%s",
                nodename,
                nodeport,
            )

            errors.append(
                {
                    "nodeid": nodeid,
                    "nodename": nodename,
                    "nodeport": nodeport,
                    "error": str(exc),
                }
            )

    global_list = []

    for table_label, size_bytes in global_sizes.items():
        global_list.append(
            {
                "table": table_label,
                "size_bytes": size_bytes,
                "size_pretty": human_size(size_bytes),
                "shard_count": global_shard_counts[table_label],
            }
        )

    return {
        "enabled": True,
        "success": len(errors) == 0,
        "size_function": TABLE_SIZE_FUNCTION,
        "per_node": per_node,
        "global": global_list,
        "errors": errors,
    }


def get_table_size_stats(force=False):
    """
    Возвращает размеры таблиц с кэшированием.

    Если force=True, кэш игнорируется.
    """
    if not TABLE_SIZE_ENABLED:
        return {
            "enabled": False,
            "success": False,
            "per_node": [],
            "global": [],
            "errors": [],
            "timestamp": 0.0,
            "cached": False,
        }

    now = time.time()

    with _table_size_cache_lock:
        cached_data = _table_size_cache["data"]
        cached_timestamp = _table_size_cache["timestamp"]

        if (
            not force
            and cached_data is not None
            and now - cached_timestamp < TABLE_SIZE_CACHE_TTL_SECONDS
        ):
            result = dict(cached_data)
            result["cached"] = True
            return result

    with _table_size_collect_lock:
        now = time.time()

        with _table_size_cache_lock:
            cached_data = _table_size_cache["data"]
            cached_timestamp = _table_size_cache["timestamp"]

            if (
                not force
                and cached_data is not None
                and now - cached_timestamp < TABLE_SIZE_CACHE_TTL_SECONDS
            ):
                result = dict(cached_data)
                result["cached"] = True
                return result

        try:
            stats = collect_table_sizes()

            stats["timestamp"] = time.time()
            stats["cached"] = False

            with _table_size_cache_lock:
                _table_size_cache["data"] = stats
                _table_size_cache["timestamp"] = stats["timestamp"]

            return stats

        except Exception as exc:
            LOG.exception("Failed to collect Citus table sizes")

            with _table_size_cache_lock:
                cached_data = _table_size_cache["data"]

            if cached_data is not None:
                result = dict(cached_data)
                result["cached"] = True
                result["stale_error"] = str(exc)
                return result

            return {
                "enabled": True,
                "success": False,
                "size_function": TABLE_SIZE_FUNCTION,
                "per_node": [],
                "global": [],
                "errors": [
                    {
                        "error": str(exc),
                    }
                ],
                "timestamp": time.time(),
                "cached": False,
            }

def add_table_size_metrics(registry, table_stats):
    """
    Добавляет метрики размеров таблиц в Prometheus registry.
    """
    if not table_stats:
        return

    if not table_stats.get("enabled", True):
        return

    table_size_up = Gauge(
        "citus_table_size_up",
        "1 if Citus table size collection was successful",
        registry=registry,
    )

    table_size_up.set(1 if table_stats.get("success") else 0)

    if table_stats.get("timestamp"):
        Gauge(
            "citus_table_size_last_success_timestamp_seconds",
            "Unix timestamp of last Citus table size collection",
            registry=registry,
        ).set(table_stats["timestamp"])

    Gauge(
        "citus_table_size_node_errors",
        "Number of worker nodes with table size collection errors",
        registry=registry,
    ).set(len(table_stats.get("errors", [])))

    table_size_bytes = Gauge(
        "citus_table_size_bytes",
        "Citus distributed table size in bytes by node and table",
        ["nodeid", "table"],
        registry=registry,
    )

    table_shard_count = Gauge(
        "citus_table_shard_count",
        "Number of shards used for table size aggregation by node and table",
        ["nodeid", "table"],
        registry=registry,
    )

    for row in table_stats.get("per_node", []):
        table_size_bytes.labels(
            row.get("nodeid", "unknown"),
            row.get("table", "unknown"),
        ).set(row.get("size_bytes", 0))

        table_shard_count.labels(
            row.get("nodeid", "unknown"),
            row.get("table", "unknown"),
        ).set(row.get("shard_count", 0))

    table_size_all_bytes = Gauge(
        "citus_table_size_all_bytes",
        "Global Citus distributed table size in bytes across all nodes",
        ["table"],
        registry=registry,
    )

    table_shard_count_all = Gauge(
        "citus_table_shard_count_all",
        "Number of shards used for global table size aggregation",
        ["table"],
        registry=registry,
    )

    for row in table_stats.get("global", []):
        table_size_all_bytes.labels(
            row.get("table", "unknown"),
        ).set(row.get("size_bytes", 0))

        table_shard_count_all.labels(
            row.get("table", "unknown"),
        ).set(row.get("shard_count", 0))

class ExporterHandler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        LOG.debug(fmt, *args)

    def _send(self, code, body, content_type):
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        query_params = parse_qs(parsed.query)

        force = query_params.get("force", ["0"])[0].lower() in (
            "1",
            "true",
            "yes",
            "on",
        )

        if path == "/metrics":
            self.handle_metrics()

        elif path == "/slow-queries":
            self.handle_slow_queries()

        elif path == "/table-sizes":
            self.handle_table_sizes(force=force)

        elif path == "/health":
            self._send(200, b"ok", "text/plain; charset=utf-8")

        else:
            self._send(404, b"not found", "text/plain; charset=utf-8")

    def handle_metrics(self):
        try:
            rows = fetch_rows()
            stats = compute_stats(rows)

            table_stats = None

            if TABLE_SIZE_ENABLED:
                table_stats = get_table_size_stats()

            registry = build_prometheus_registry(stats, table_stats)

        except Exception:
            LOG.exception("Failed to collect citus_stat_activity metrics")

            registry = CollectorRegistry()

            Gauge(
                "citus_up",
                "1 if citus_stat_activity was queried successfully",
                registry=registry,
            ).set(0)

            Gauge(
                "citus_exporter_last_error_timestamp_seconds",
                "Unix timestamp of last collection error",
                registry=registry,
            ).set(time.time())

        payload = generate_latest(registry)

        self._send(
            200,
            payload,
            CONTENT_TYPE_LATEST,
        )
    def handle_slow_queries(self):
        try:
            rows = fetch_rows()
            stats = compute_stats(rows)

            payload = {
                "limit": TOP_QUERIES_LIMIT,
                "top_only_active": TOP_ONLY_ACTIVE,
                "top_skip_empty_query": TOP_SKIP_EMPTY_QUERY,
                "top_queries": stats["top_queries"],
            }

            body = json.dumps(
                payload,
                ensure_ascii=False,
                default=str,
                indent=2,
            ).encode("utf-8")

            self._send(
                200,
                body,
                "application/json; charset=utf-8",
            )

        except Exception as exc:
            LOG.exception("Failed to collect slow queries")

            body = json.dumps(
                {
                    "error": str(exc),
                },
                ensure_ascii=False,
            ).encode("utf-8")

            self._send(
                500,
                body,
                "application/json; charset=utf-8",
            )

    def handle_table_sizes(self, force=False):
        try:
            stats = get_table_size_stats(force=force)

            body = json.dumps(
                stats,
                ensure_ascii=False,
                default=str,
                indent=2,
            ).encode("utf-8")

            self._send(
                200,
                body,
                "application/json; charset=utf-8",
            )

        except Exception as exc:
            LOG.exception("Failed to return table sizes")

            body = json.dumps(
                {
                    "error": str(exc),
                },
                ensure_ascii=False,
            ).encode("utf-8")

            self._send(
                500,
                body,
                "application/json; charset=utf-8",
            )

def main():
    server = ThreadingHTTPServer(
        (EXPORTER_ADDR, EXPORTER_PORT),
        ExporterHandler,
    )

    LOG.info(
        "Starting citus_exporter on %s:%s",
        EXPORTER_ADDR,
        EXPORTER_PORT,
    )

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()