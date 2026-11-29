#!/usr/bin/env python3
"""
pmcounter.py

Query sdltelemetrykeyspace.pmrawsensordata inside a Kubernetes Cassandra
pod with one CLI option per table column, and choose the right output
based on sensortype.

Required:
    -n/--namespace   k8s namespace, e.g. ncp0005
    --start / --end  collectiontime window (exclusive both ends)
    -s/--sensorid    int  (or -c/--counterid to auto-resolve it)

Shortcuts (auto-fill other required filters):
    -c/--counterid   Counter name from the SDL .xls (e.g. SuccessfulLDAPBinds)
                     -> fills --motype + --sensorid from counters.json
    --pod            workload pod short name -> fills --sdn from topology
    --podtype        workload type (e.g. dbaccess, ntf) -> every matching pod
    --measurementid  measurement name (e.g. BasicResourceUtilization) ->
                     every counterid in counters.json for that measurement

Optional filters (each becomes an additional WHERE clause):
    Partition key   : -m/--motype, --sdn, -t/--sensortype
                      --pod <podname>  (auto-derives --sdn from the topology;
                                        needs --motype to disambiguate)
                      --podtype <type> (expands to all topology pods matching
                                        -<type>- in the pod name)
                      --measurementid <meas> (expands to all counterids with
                                        that measurement; use with --podtype in
                                        --file mode to avoid per-counter lines)
    Clustering key  : --attributestring
    Text columns    : --failurereason, --tsaipaddress, --uuid
    Boolean columns : --isabnormal, --isdatanotreported, --isdatasentforsync,
                      --isdelta, --isrecovered, --isusedforpm   (true|false)
    Insertion time  : --insertiontime-start, --insertiontime-end

Topology cache for --pod lookup:
    Fetched via `opsUtility topology` from the OES pod and cached at
    ~/.cache/pmcounter/<ns>[_<cnftype>]_topology.json (TTL 24h). Override
    with --topology-file <path> or force re-fetch with --refresh-topology.

CNF product type:
    --cnftype SDL  (default)  -> SDL motype rules + LSDL/SDL/... SDN shape
    --cnftype SDLA            -> SDLA motype rules + SDLA-A/... SDN shape
    The cache file and rule table both switch based on --cnftype.

Output modes (decided by --sensortype):
    Count (default) -> sum the 'count' field (or --key foo) across rows
    anything else   -> pretty-print rows as a table
                        (default cols: collectiontime,attributestring,valuemap)
                        switches: --columns / --all-columns / --max-col-width /
                                  --json / --limit

Useful misc:
    --dry-run        Print the generated CQL and exit (no cluster contact).
    --raw            Print raw cqlsh output and exit (no parsing).
    --show-rows      Count mode: list every parsed valuemap before the total.

Auto-discovered (override with --pod / --host / --password):
    pod      via label app.kubernetes.io/component=cassandra
    host/svc via label app.kubernetes.io/component=cassandra
    password via secret casdb-secrets key cassandra_superpass

Examples:

    # Count sensors - sum the 'count' field
    ./pmcounter.py -n ncp0005 -m DB -s 157 \
        --start "2026-06-11 08:30:00.000000+0000" \
        --end   "2026-06-11 09:00:00.000000+0000"

    # Resource sensors - dump rows as an aligned table
    ./pmcounter.py -n ncp0005 -m VNFC -s 1 -t Resource \
        --sdn "LSDL-.../VNFC-fm-processor-..." \
        --start "2026-06-11 12:00:00.000000+0000" \
        --end   "2026-06-11 12:01:00.000000+0000"

    # Same query, but let the script find the SDN from the pod name
    ./pmcounter.py -n ncp0005 -m VNFC -s 1 -t Resource \
        --pod sdlnpiblr01-oes-0 \
        --start "..." --end "..."

    # Pure-shortcut form: --counterid resolves motype+sensorid,
    # --pod resolves SDN. No need to know any IDs.
    ./pmcounter.py -n ncp0005 \
        --pod sdlnpiblr01-dbaccess-0-0 \
        --counterid SuccessfulLDAPBinds \
        --start "2026-06-12 02:30:00.000000+0000" \
        --end   "2026-06-12 02:38:00.000000+0000"

    # Show only abnormal rows for any sensortype, one JSON object per row
    ./pmcounter.py -n ncp0005 -s 1 -t '' --isabnormal true --json \
        --start "..." --end "..."
"""

import argparse
import ast
import atexit
import base64
import io
import datetime as _dt
import decimal as _dec
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import tempfile
import sys
import threading
import traceback
import time
import zipfile
import xml.dom.minidom as _minidom
import xml.etree.ElementTree as _ET
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Dict, Iterable, Iterator, List, Optional, Sequence, Tuple


# Bumped when diagnosing deployments (printed once at Job start).
PMCOUNTER_BUILD_ID = "v4-2026-10-22-inprocess-threadio"

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

class PmCounterError(RuntimeError):
    """Raised for any expected failure (kubectl/cqlsh/parsing)."""


class _ThreadLocalStream:
    """Route sys.stdout/stderr per worker thread (periodic in-process mode)."""

    def __init__(self, fallback: Any) -> None:
        self._fallback = fallback

    def _target(self) -> Any:
        buf = getattr(_PeriodicThreadIO.tls, "buf", None)
        return buf if buf is not None else self._fallback

    def write(self, s: str) -> int:
        return self._target().write(s)

    def flush(self) -> None:
        self._target().flush()

    def isatty(self) -> bool:
        try:
            return self._target().isatty()
        except Exception:
            return False

    def fileno(self) -> int:
        try:
            return self._target().fileno()
        except (AttributeError, OSError, io.UnsupportedOperation):
            return self._fallback.fileno()


class _CaptureBuffer(io.StringIO):
    """Per-thread capture buffer; fileno() delegates to real stderr for libraries."""

    def __init__(self, fileno_fallback: Any) -> None:
        super().__init__()
        self._fileno_fallback = fileno_fallback

    def fileno(self) -> int:
        return self._fileno_fallback.fileno()


class _PeriodicThreadIO:
    """Install thread-local stdout/stderr while periodic workers run queries."""

    tls = threading.local()
    _real_stdout: Any = None
    _real_stderr: Any = None
    _proxy_stdout: Optional[_ThreadLocalStream] = None
    _proxy_stderr: Optional[_ThreadLocalStream] = None
    _depth = 0

    @classmethod
    def install(cls) -> None:
        cls._depth += 1
        if cls._depth > 1:
            return
        cls._real_stdout = sys.stdout
        cls._real_stderr = sys.stderr
        cls._proxy_stdout = _ThreadLocalStream(cls._real_stdout)
        cls._proxy_stderr = _ThreadLocalStream(cls._real_stderr)
        sys.stdout = cls._proxy_stdout
        sys.stderr = cls._proxy_stderr

    @classmethod
    def uninstall(cls) -> None:
        if cls._depth <= 0:
            return
        cls._depth -= 1
        if cls._depth > 0:
            return
        if cls._real_stdout is not None:
            sys.stdout = cls._real_stdout
        if cls._real_stderr is not None:
            sys.stderr = cls._real_stderr
        cls._real_stdout = None
        cls._real_stderr = None
        cls._proxy_stdout = None
        cls._proxy_stderr = None


def run(cmd: List[str], *, input_text: Optional[str] = None) -> str:
    """Run a command and return stdout (raises PmCounterError on failure)."""
    try:
        result = subprocess.run(
            cmd,
            input=input_text,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            universal_newlines=True,  # 3.6-compatible alias for text=True
            check=False,
        )
    except FileNotFoundError as exc:
        raise PmCounterError(f"Executable not found: {cmd[0]}") from exc

    if result.returncode != 0:
        raise PmCounterError(
            f"Command failed (exit={result.returncode}): {' '.join(cmd)}\n"
            f"stderr: {result.stderr.strip()}"
        )
    return result.stdout


def build_kubectl_cmd(context: Optional[str] = None) -> List[str]:
    """Prefer kubectl, fall back to oc (OpenShift), append --context if given."""
    for binary in ("kubectl", "oc"):
        if shutil.which(binary):
            cmd = [binary]
            if context:
                cmd.extend(["--context", context])
            return cmd
    raise PmCounterError("Neither 'kubectl' nor 'oc' was found in PATH.")


# ---------------------------------------------------------------------------
# Auto-discovery of pod/service/password
# ---------------------------------------------------------------------------

class ClusterInfo:
    """Container for cluster connection details (3.6-compatible, no dataclass)."""

    def __init__(
        self,
        kubectl: List[str],
        namespace: str,
        pod_name: str,
        cassandra_host: str,
        cassandra_user: str,
        cassandra_password: str,
    ) -> None:
        self.kubectl = kubectl
        self.namespace = namespace
        self.pod_name = pod_name
        self.cassandra_host = cassandra_host
        self.cassandra_user = cassandra_user
        self.cassandra_password = cassandra_password  # kept out of __repr__

    def __repr__(self) -> str:
        return (
            "ClusterInfo(kubectl={k!r}, namespace={n!r}, pod_name={p!r}, "
            "cassandra_host={h!r}, cassandra_user={u!r})"
        ).format(
            k=" ".join(self.kubectl),
            n=self.namespace,
            p=self.pod_name,
            h=self.cassandra_host,
            u=self.cassandra_user,
        )


def discover_cluster_info(
    namespace: str,
    *,
    user: str = "suadmincass",
    secret_name: str = "casdb-secrets",
    secret_key: str = "cassandra_superpass",
    cassandra_label: str = "app.kubernetes.io/component=cassandra",
    pod_override: Optional[str] = None,
    host_override: Optional[str] = None,
    password_override: Optional[str] = None,
    kubectl_context: Optional[str] = None,
) -> ClusterInfo:
    kubectl = build_kubectl_cmd(kubectl_context)

    if pod_override:
        pod = pod_override
    elif host_override and password_override:
        # Driver / local cqlsh: no kubectl exec into the Cassandra pod.
        pod = host_override
    else:
        pod = run(kubectl + [
            "get", "pods",
            "-n", namespace,
            "-l", cassandra_label,
            "-o", "jsonpath={.items[0].metadata.name}",
        ]).strip()
        if not pod:
            raise PmCounterError(
                f"No pod found in namespace '{namespace}' with label "
                f"'{cassandra_label}'."
            )

    if host_override:
        host = host_override
    else:
        host = run(kubectl + [
            "get", "svc",
            "-n", namespace,
            "-l", cassandra_label,
            "-o", "jsonpath={.items[0].metadata.name}",
        ]).strip()
        if not host:
            raise PmCounterError(
                f"No service found in namespace '{namespace}' with label "
                f"'{cassandra_label}'."
            )

    if password_override:
        password = password_override
    else:
        encoded = run(kubectl + [
            "get", "secret", secret_name,
            "-n", namespace,
            "-o", f"jsonpath={{.data.{secret_key}}}",
        ]).strip()
        if not encoded:
            raise PmCounterError(
                f"Secret '{secret_name}' key '{secret_key}' not found in "
                f"namespace '{namespace}'."
            )
        try:
            password = base64.b64decode(encoded).decode("utf-8").strip()
        except Exception as exc:
            raise PmCounterError(f"Failed to base64-decode secret: {exc}") from exc

    return ClusterInfo(
        kubectl=kubectl,
        namespace=namespace,
        pod_name=pod,
        cassandra_host=host,
        cassandra_user=user,
        cassandra_password=password,
    )


# ---------------------------------------------------------------------------
# Cassandra query
# ---------------------------------------------------------------------------

# Columns in sdltelemetrykeyspace.pmrawsensordata and their CQL types.
# Used to: (1) drive WHERE clause formatting (quote text/timestamp, bare int/bool),
#          (2) validate --columns arguments, (3) document the CLI.
TABLE_COLUMNS: "Dict[str, str]" = {
    "sensorid":           "int",        # partition key
    "motype":             "text",       # partition key
    "sdn":                "text",       # partition key
    "sensortype":         "text",       # partition key
    "collectiontime":     "timestamp",  # clustering key (DESC)
    "attributestring":    "text",       # clustering key (ASC)
    "failurereason":      "text",
    "insertiontime":      "timestamp",
    "isabnormal":         "boolean",
    "isdatanotreported":  "boolean",
    "isdatasentforsync":  "boolean",
    "isdelta":            "boolean",
    "isrecovered":        "boolean",
    "isusedforpm":        "boolean",
    "tsaipaddress":       "text",
    "uuid":               "text",
    "attributemap":       "map<text,text>",
    "valuemap":           "map<text,text>",
}


def cql_quote(value: str) -> str:
    """Quote a CQL string literal (single-quote delimited, '' escapes)."""
    return "'" + str(value).replace("'", "''") + "'"


def _format_cql_value(column: str, value) -> str:
    """Render a Python value as a CQL literal based on the column's type."""
    ctype = TABLE_COLUMNS.get(column, "text")
    if ctype == "int":
        return str(int(value))
    if ctype == "boolean":
        return "true" if bool(value) else "false"
    # text + timestamp + map all use string literals
    return cql_quote(value)


def build_cql(
    *,
    eq_filters: "Dict[str, object]",
    start: Optional[str] = None,
    end: Optional[str] = None,
    insertion_start: Optional[str] = None,
    insertion_end: Optional[str] = None,
    columns: Sequence[str] = ("valuemap",),
    keyspace: str = "sdltelemetrykeyspace",
    table: str = "pmrawsensordata",
    limit: Optional[int] = None,
) -> str:
    """Build a SELECT against pmrawsensordata.

    `eq_filters` maps column name -> value for `col = literal` clauses.
    `start`/`end` add `collectiontime >`/`<` clauses (exclusive on both sides,
    matching the original script).
    `insertion_start`/`insertion_end` do the same for `insertiontime`.
    """
    where: List[str] = []
    # Stable, schema-defined ordering for readability of the generated CQL.
    for col in TABLE_COLUMNS:
        if col in eq_filters and eq_filters[col] is not None:
            where.append(f"{col} = {_format_cql_value(col, eq_filters[col])}")
    if start is not None:
        where.append(f"collectiontime > {cql_quote(start)}")
    if end is not None:
        where.append(f"collectiontime < {cql_quote(end)}")
    if insertion_start is not None:
        where.append(f"insertiontime > {cql_quote(insertion_start)}")
    if insertion_end is not None:
        where.append(f"insertiontime < {cql_quote(insertion_end)}")

    select_cols = ", ".join(columns) if columns else "*"
    cql = f"select {select_cols} from {keyspace}.{table}"
    if where:
        cql += " where " + " AND ".join(where)
    # CQL grammar requires LIMIT to come before ALLOW FILTERING.
    if limit is not None:
        cql += f" LIMIT {int(limit)}"
    cql += " ALLOW FILTERING"
    return cql + ";"


def _format_driver_result(rs) -> str:
    columns = rs.column_names or []
    rows = list(rs)

    out = []
    if not rows:
        out.append("")
        out.append("(0 rows)")
        return "\n".join(out)

    str_rows = []
    for row in rows:
        str_row = []
        for idx, col in enumerate(columns):
            val = row[idx]
            if val is None:
                str_row.append("null")
            elif isinstance(val, dict):
                str_row.append(repr(val))
            elif hasattr(val, "strftime"):
                str_row.append(val.strftime("%Y-%m-%d %H:%M:%S.000000+0000"))
            elif isinstance(val, bool):
                str_row.append("True" if val else "False")
            else:
                str_row.append(str(val))
        str_rows.append(str_row)

    col_widths = [len(c) for c in columns]
    for r in str_rows:
        for i, cell in enumerate(r):
            col_widths[i] = max(col_widths[i], len(cell))

    header_str = " | ".join(c.ljust(w) for c, w in zip(columns, col_widths))
    out.append(" " + header_str)

    sep_str = "-+-".join("-" * w for w in col_widths)
    out.append("-" + sep_str + "-")

    for r in str_rows:
        row_str = " | ".join(cell.ljust(w) for cell, w in zip(r, col_widths))
        out.append(" " + row_str)

    out.append("")
    out.append(f"({len(rows)} rows)")
    out.append("")
    return "\n".join(out)


class CassandraDriverPool:
    """Reusable cassandra-driver session (thread-safe execute)."""

    def __init__(self, info: ClusterInfo, *, port: int = 9042) -> None:
        self._info = info
        self._port = port
        self._cluster = None
        self._session = None
        self._lock = threading.Lock()

    def execute(self, cql: str):
        with self._lock:
            if self._session is None:
                try:
                    from cassandra.cluster import Cluster
                    from cassandra.auth import PlainTextAuthProvider
                except ImportError:
                    raise PmCounterError(
                        "cassandra-driver is not installed. "
                        "Please run: pip install cassandra-driver"
                    )
                auth = PlainTextAuthProvider(
                    username=self._info.cassandra_user,
                    password=self._info.cassandra_password,
                )
                self._cluster = Cluster(
                    [self._info.cassandra_host],
                    port=self._port,
                    auth_provider=auth,
                )
                self._session = self._cluster.connect()
                self._session.default_timeout = 60.0
            return self._session.execute(cql)

    def shutdown(self) -> None:
        with self._lock:
            if self._cluster is not None:
                self._cluster.shutdown()
            self._cluster = None
            self._session = None


def run_cqlsh_native(
    info: ClusterInfo,
    cql: str,
    *,
    port: int = 9042,
    driver_pool: Optional[CassandraDriverPool] = None,
) -> str:
    try:
        if driver_pool is not None:
            rs = driver_pool.execute(cql)
            return _format_driver_result(rs)

        from cassandra.cluster import Cluster
        from cassandra.auth import PlainTextAuthProvider
    except ImportError:
        raise PmCounterError("cassandra-driver is not installed. Please run: pip install cassandra-driver")

    auth = PlainTextAuthProvider(username=info.cassandra_user, password=info.cassandra_password)
    cluster = Cluster([info.cassandra_host], port=port, auth_provider=auth)
    try:
        session = cluster.connect()
        session.default_timeout = 60.0
        rs = session.execute(cql)
        return _format_driver_result(rs)
    finally:
        cluster.shutdown()


def run_cqlsh(
    info: ClusterInfo,
    cql: str,
    *,
    port: int = 9042,
    local: bool = False,
    use_driver: bool = False,
    driver_pool: Optional[CassandraDriverPool] = None,
) -> str:
    """Run the cqlsh command inside the Cassandra pod, locally, or via native driver, return raw stdout."""
    if use_driver:
        return run_cqlsh_native(info, cql, port=port, driver_pool=driver_pool)

    if local:
        cmd = [
            "cqlsh",
            f"--username={info.cassandra_user}",
            f"--password={info.cassandra_password}",
            info.cassandra_host,
            str(port),
            "-e", cql
        ]
        return run(cmd)

    inner_cmd = (
        f"/opt/cassandra/bin/cqlsh "
        f"--username={info.cassandra_user} "
        f"--password='{info.cassandra_password}' "
        f"{info.cassandra_host} {port} "
        f'-e "{cql}"'
    )
    return run(info.kubectl + [
        "exec", "-i", info.pod_name,
        "-n", info.namespace,
        "--", "bash", "-c", "-l", inner_cmd,
    ])


# ---------------------------------------------------------------------------
# Output parsing
# ---------------------------------------------------------------------------

_SEP_CHARS = set("-+")
_ROWS_FOOTER = re.compile(r"^\(\d+\s+rows?\)\s*$")


def parse_cqlsh_table(cqlsh_output: str) -> Tuple[List[str], List[List[str]]]:
    """
    Parse a cqlsh ASCII table such as:

         col1 | col2 | col3
        ------+------+------
         v1   | v2   | v3
         v4   | v5   | v6

        (2 rows)

    Or a single-column result:

         valuemap
        ----------------
         {'count': '0'}
         {'count': '0'}

        (2 rows)

    Returns (headers, rows). Each cell is stripped of surrounding whitespace.

    We anchor on the cqlsh ``(N rows)`` footer and walk backwards to the
    header separator; that way decorative ``-----`` banners in pmcounter's
    own status output (e.g. the divider around ``CQL:``) are never mistaken
    for a real cqlsh table boundary, while genuine single-column separators
    (which contain no ``+``) still match.
    """
    lines = cqlsh_output.splitlines()

    footer_idx = -1
    for i in range(len(lines) - 1, -1, -1):
        if _ROWS_FOOTER.match(lines[i].strip()):
            footer_idx = i
            break
    if footer_idx <= 0:
        return [], []

    sep_idx = -1
    for i in range(footer_idx - 1, 0, -1):
        stripped = lines[i].strip()
        if stripped and set(stripped) <= _SEP_CHARS:
            sep_idx = i
            break
    if sep_idx <= 0:
        return [], []

    headers = [c.strip() for c in lines[sep_idx - 1].split("|")]
    ncols = len(headers)

    rows: List[List[str]] = []
    for line in lines[sep_idx + 1:footer_idx]:
        stripped = line.strip()
        if not stripped:
            continue
        # Limit splits so trailing pipes inside values (rare) don't over-split.
        cells = [c.strip() for c in line.split("|", ncols - 1)]
        if len(cells) == ncols:
            rows.append(cells)
    return headers, rows


def _round_half_up(value: _dec.Decimal, places: int = 2) -> _dec.Decimal:
    """Round to ``places`` decimals using half-away-from-zero (the everyday
    Chinese 四舍五入 convention).  Python's built-in ``round`` uses banker's
    rounding (half-to-even) which gives different answers for .5 cases."""
    q = _dec.Decimal(10) ** -places
    return value.quantize(q, rounding=_dec.ROUND_HALF_UP)


def compute_percent_groups(
    value_rows: List[Dict[str, Any]],
    *,
    numer_key: str = "resourceUsed",
    denom_key: str = "totalResourceAvailable",
    places: int = 2,
) -> List[Dict[str, Any]]:
    """For Percent* / Average resource counters, group ``value_rows`` by
    ``attributestring`` and, for each group, take the latest row by
    ``collectiontime`` then compute ``numer/denom * 100`` rounded half-up.

    Returns a list of dicts with keys: attributestring, collectiontime,
    numer (str), denom (str), percent (str like "1.57").  Rows missing
    either numeric key, or with denom == 0, are skipped.
    """
    by_attr: "defaultdict[str, List[Dict[str, Any]]]" = defaultdict(list)
    for vr in value_rows:
        by_attr[vr.get("attributestring", "")].append(vr)

    out: List[Dict[str, Any]] = []
    for attr, rows in by_attr.items():
        latest = max(rows, key=lambda r: r.get("collectiontime", ""))
        vm = latest.get("valuemap") or {}
        n_raw = vm.get(numer_key)
        d_raw = vm.get(denom_key)
        if n_raw is None or d_raw is None:
            continue
        try:
            n = _dec.Decimal(str(n_raw))
            d = _dec.Decimal(str(d_raw))
        except (_dec.InvalidOperation, ValueError):
            continue
        if d == 0:
            continue
        pct = _round_half_up(n / d * _dec.Decimal(100), places)
        out.append({
            "attributestring": attr,
            "collectiontime":  latest.get("collectiontime", ""),
            "numer":           str(n_raw),
            "denom":           str(d_raw),
            "percent":         format(pct, "f"),
        })
    return out


def is_percent_counter(counter_id: Optional[str]) -> bool:
    """Counters whose ``counter_id`` starts with ``Percent`` and whose
    valuemap carries ``resourceUsed``/``totalResourceAvailable`` need the
    "Average resource utilization" treatment (see compute_percent_groups).
    """
    return bool(counter_id) and str(counter_id).startswith("Percent")


def extract_value_rows(cqlsh_output: str) -> List[Dict[str, Any]]:
    """Pull (collectiontime, attributestring, valuemap-as-dict) triples from
    a cqlsh ASCII table.  Returns [] when the result has no rows or no
    ``valuemap`` column."""
    try:
        headers, rows = parse_cqlsh_table(cqlsh_output)
    except Exception:
        return []
    if not headers or not rows or "valuemap" not in headers:
        return []
    vm_idx = headers.index("valuemap")
    ct_idx = headers.index("collectiontime") if "collectiontime" in headers else None
    as_idx = headers.index("attributestring") if "attributestring" in headers else None
    out: List[Dict[str, Any]] = []
    for row in rows:
        cell = row[vm_idx] if vm_idx < len(row) else ""
        try:
            vm = ast.literal_eval(cell) if cell else {}
        except (ValueError, SyntaxError):
            vm = {}
        out.append({
            "collectiontime":  row[ct_idx] if ct_idx is not None and ct_idx < len(row) else "",
            "attributestring": row[as_idx] if as_idx is not None and as_idx < len(row) else "",
            "valuemap":        vm if isinstance(vm, dict) else {},
        })
    return out


def print_percent_block(groups: List[Dict[str, Any]]) -> None:
    """Print a parseable ``percent :`` block (consumed by the periodic XML
    parser).  One indented line per attributestring group."""
    if not groups:
        return
    print("percent    :")
    for g in groups:
        attr = g["attributestring"] or "(no-attr)"
        print(
            f"  {attr:<28s} = {g['percent']}   "
            f"(resourceUsed={g['numer']} / totalResourceAvailable={g['denom']} "
            f"@ {g['collectiontime']})"
        )


def parse_valuemaps(cqlsh_output: str) -> List[Dict[str, str]]:
    """Extract every valuemap dict from a single-column or multi-column result."""
    headers, rows = parse_cqlsh_table(cqlsh_output)
    if not headers:
        return []
    try:
        col = headers.index("valuemap")
    except ValueError:
        return []

    out: List[Dict[str, str]] = []
    for row in rows:
        cell = row[col]
        try:
            value = ast.literal_eval(cell)
        except (ValueError, SyntaxError):
            continue
        if isinstance(value, dict):
            out.append({str(k): str(v) for k, v in value.items()})
    return out


def format_cqlsh_table(headers: Sequence[str], rows: Sequence[Sequence[str]]) -> str:
    """Render headers/rows as an aligned ASCII table similar to cqlsh."""
    if not headers:
        return ""
    widths = [len(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            if i < len(widths):
                widths[i] = max(widths[i], len(cell))

    def render(cells: Sequence[str]) -> str:
        return " | ".join(str(c).ljust(widths[i]) for i, c in enumerate(cells))

    out_lines = [
        " " + render(headers),
        "-+-".join("-" * (w + 1) for w in widths) + "-",
    ]
    for row in rows:
        out_lines.append(" " + render(row))
    return "\n".join(out_lines)


# ---------------------------------------------------------------------------
# Topology / SDN resolution
# ---------------------------------------------------------------------------

# Maps motype (as stored in pmrawsensordata.motype) to a (kind, parent_kind)
# pair describing the canonical SDN shape for that motype in `opsUtility
# topology`. `kind` is the last path-segment prefix (e.g. 'DBN' in
# `.../DBSRV-1/DBN-<pod>`); `parent_kind` is the second-to-last segment
# prefix and is what disambiguates canonical entries (e.g. `.../DBSRV-1/DBN-`)
# from nested back-references (e.g. `.../VNFC-<pod>/DBN-`).
# Per-product motype -> (kind, parent_kind) rule tables. Dotted motypes
# (e.g. 'OPS.CAS', 'NTF.NTFSYNC', 'TLM.FM') fall back to the rule of their
# prefix, so only base prefixes need an entry here.
_SDL_MOTYPE_SDN_RULES: Dict[str, Tuple[str, str]] = {
    "VNFC":         ("VNFC",       "AZ"),
    "DB":           ("DBN",        "DBSRV"),
    "NTF":          ("NTFN",       "NTFSRV"),
    "OPS":          ("OPSN",       "OPSSRV"),
    "TLM":          ("TLMN",       "TLMSRV"),
    "SYNC":         ("SYNCN",      "SYNCSRV"),
    "DBLOOKUP":     ("DBLOOKUPN",  "DBLOOKUPSRV"),
    "DIAG":         ("DIAGN",      "DIAGSRV"),
    "DSC":          ("DSCN",       "DSCSRV"),
    # TSA lives nested under VNFC and is not enumerated by `opsUtility
    # topology`; resolve_sdn_for_pod synthesizes it from the VNFC entry.
    "TSA":          ("TSA",        "VNFC"),
}

# SDLA topology kinds are derived from `sdla_topology.json` (each <SVC>SRV
# contains an <SVC>N node, plus nested VNFC copies). The motype name in
# Cassandra is the kind with the trailing 'N' stripped, e.g. ALFIN -> ALFI.
_SDLA_MOTYPE_SDN_RULES: Dict[str, Tuple[str, str]] = {
    "VNFC":                ("VNFC",                "AZ"),
    "ALFI":                ("ALFIN",               "ALFISRV"),
    "AUDIT":               ("AUDITN",              "AUDITSRV"),
    "BULKQUERY":           ("BULKQUERYN",          "BULKQUERYSRV"),
    "EXPORT":              ("EXPORTN",             "EXPORTSRV"),
    "HCS":                 ("HCSN",                "HCSRV"),
    "LIST":                ("LISTN",               "LISTSRV"),
    "LISTREADER":          ("LISTREADERN",         "LISTREADERSRV"),
    "LOCALDATAQUERY":      ("LOCALDATAQUERYN",     "LOCALDATAQUERYSRV"),
    "MIGRATION":           ("MIGRATIONN",          "MIGRATIONSRV"),
    "MSFWEVENTSERVICE":    ("MSFWEVENTSERVICEN",   "MSFWEVENTSRV"),
    "MSFWJOBMANAGER":      ("MSFWJOBMANAGERN",     "MSFWJOBMANAGERSRV"),
    "MSFWMANAGERDEV":      ("MSFWMANAGERDEVN",     "MSFWMANAGERDEVSRV"),
    "MSFWMETRICS":         ("MSFWMETRICSN",        "MSFWMETRICSSRV"),
    "MSFWSCHEDULER":       ("MSFWSCHEDULERN",      "MSFWSCHEDULERSRV"),
    "MSFWSYSLOGSERVICE":   ("MSFWSYSLOGSERVICEN",  "MSFWSYSLOGSRV"),
    "OPS":                 ("OPSN",                "OPSSRV"),
    "TLM":                 ("TLMN",                "TLMSRV"),
    "TSA":                 ("TSA",                 "VNFC"),
}

# Indexed by --cnftype value.
MOTYPE_SDN_RULES_BY_CNFTYPE: Dict[str, Dict[str, Tuple[str, str]]] = {
    "SDL":  _SDL_MOTYPE_SDN_RULES,
    "SDLA": _SDLA_MOTYPE_SDN_RULES,
}
CNFTYPES = tuple(MOTYPE_SDN_RULES_BY_CNFTYPE.keys())

# Default kubectl label selector that finds the pod hosting `opsUtility
# topology` for each product.
DEFAULT_OES_LABEL_BY_CNFTYPE: Dict[str, str] = {
    "SDL":  "app.kubernetes.io/component=oes",
    "SDLA": "app.kubernetes.io/component=sdlaoes",
}

# Backwards-compat alias used by old call sites that don't pass a rules dict.
MOTYPE_SDN_RULES = _SDL_MOTYPE_SDN_RULES

# JSON keys whose 'sdn' values are back-references, not the canonical
# definition of a node. They must be skipped when resolving pod -> SDN.
_TOPOLOGY_REF_KEYS = frozenset({"infra_ref", "srv_ref"})

# Default cache lifetime for fetched topology JSON (1 day).
_TOPOLOGY_TTL_SECONDS = 24 * 3600


def _walk_canonical_sdns(obj: Any, parent_key: Optional[str] = None
                         ) -> Iterator[Tuple[str, str]]:
    """Yield (parent_key, sdn) for every canonical SDN in the topology.

    SDNs found inside `infra_ref` / `srv_ref` arrays are skipped because
    they're cross-references to a node defined elsewhere in the tree.
    """
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k == "sdn" and isinstance(v, str):
                if parent_key not in _TOPOLOGY_REF_KEYS:
                    yield (parent_key or ""), v
            else:
                yield from _walk_canonical_sdns(v, k)
    elif isinstance(obj, list):
        for item in obj:
            yield from _walk_canonical_sdns(item, parent_key)


def resolve_sdn_for_pod(
    topology: Any,
    pod: str,
    motype: str,
    *,
    rules: Optional[Dict[str, Tuple[str, str]]] = None,
    cnftype: str = "SDL",
) -> str:
    """Find the canonical SDN for (pod, motype) in the topology.

    `rules` selects the product-specific motype -> (kind, parent_kind)
    table; if omitted, looked up by `cnftype`. Raises PmCounterError with
    a helpful message if the lookup is ambiguous or unresolved.
    """
    if rules is None:
        rules = MOTYPE_SDN_RULES_BY_CNFTYPE.get(cnftype, _SDL_MOTYPE_SDN_RULES)
    rule = rules.get(motype)
    # Dotted motypes (NTF.DEFAULT, OPS.CAS, TLM.FM, ...) inherit the rule
    # of their prefix.
    if rule is None and "." in motype:
        rule = rules.get(motype.split(".", 1)[0])
    if rule is None:
        known = ", ".join(sorted(rules))
        raise PmCounterError(
            f"Don't know how to resolve --pod for motype={motype!r} "
            f"(cnftype={cnftype}). Known motypes: {known}. "
            f"Pass --sdn directly, or add a mapping to "
            f"MOTYPE_SDN_RULES_BY_CNFTYPE[{cnftype!r}]."
        )
    kind, parent_kind = rule
    suffix = f"/{kind}-{pod}"

    matches: List[str] = []
    seen: set = set()
    for parent_key, sdn in _walk_canonical_sdns(topology):
        if parent_key != kind:
            continue
        if not sdn.endswith(suffix):
            continue
        segments = sdn.split("/")
        # Need at least <parent>/<kind>-pod to verify the parent kind.
        if len(segments) < 2 or not segments[-2].startswith(f"{parent_kind}-"):
            continue
        if sdn in seen:
            continue
        seen.add(sdn)
        matches.append(sdn)

    if len(matches) == 1:
        return matches[0]

    # Derivation fallback: some motypes (e.g. TSA) are nested under VNFC but
    # not enumerated by `opsUtility topology`. Synthesize the SDN by
    # appending '/<kind>-<pod>' to the canonical VNFC SDN.
    if not matches and parent_kind == "VNFC" and kind != "VNFC":
        derived: List[str] = []
        for parent_key, sdn in _walk_canonical_sdns(topology):
            if parent_key == "VNFC" and sdn.endswith(f"/VNFC-{pod}"):
                derived.append(f"{sdn}/{kind}-{pod}")
        derived = sorted(set(derived))
        if len(derived) == 1:
            return derived[0]
        if len(derived) > 1:
            raise PmCounterError(
                f"Multiple VNFC SDNs match pod={pod!r}; cannot derive "
                f"{kind} SDN unambiguously. Candidates:\n  "
                + "\n  ".join(derived)
            )

    if not matches:
        # Build a friendly hint listing every SDN that even mentions the pod.
        related = sorted({sdn for _, sdn in _walk_canonical_sdns(topology)
                          if pod in sdn})
        hint = ""
        if related:
            hint = (
                "\n  Canonical SDNs containing pod name:\n    "
                + "\n    ".join(related)
            )
        raise PmCounterError(
            f"No canonical SDN found for pod={pod!r} motype={motype!r} "
            f"(looking for {parent_kind!r}/{kind!r}-{pod}).{hint}"
        )

    raise PmCounterError(
        f"Ambiguous SDN for pod={pod!r} motype={motype!r} - "
        f"{len(matches)} candidates:\n  " + "\n  ".join(matches)
    )


def _pod_matches_type(pod: str, podtype: str) -> bool:
    """True if `podtype` is a hyphen-bounded token of the pod name."""
    token = (podtype or "").strip().strip("-").lower()
    if not token:
        return False
    padded = "-{}-".format((pod or "").strip().strip("-").lower())
    return "-{}-".format(token) in padded


def _pod_names_in_topology(topology: Any) -> List[str]:
    """Unique workload pod names from canonical topology SDN leaf segments."""
    seen: set = set()
    out: List[str] = []
    for _parent, sdn in _walk_canonical_sdns(topology):
        last = (sdn or "").rstrip("/").split("/")[-1]
        if "-" not in last:
            continue
        pod = last.partition("-")[2]
        if not pod or pod in seen:
            continue
        seen.add(pod)
        out.append(pod)
    out.sort()
    return out


def list_pods_for_podtype(topology: Any, podtype: str) -> List[str]:
    """Pods whose names match any comma-separated token in `podtype`."""
    types = [t.strip() for t in (podtype or "").split(",") if t.strip()]
    if not types:
        return []
    return [
        pod for pod in _pod_names_in_topology(topology)
        if any(_pod_matches_type(pod, t) for t in types)
    ]


def resolve_pods_for_podtype(
    namespace: str,
    podtype: str,
    *,
    kubectl: Optional[List[str]] = None,
    topology_file: Optional[str] = None,
    force_refresh: bool = False,
    max_age_seconds: int = _TOPOLOGY_TTL_SECONDS,
    cnftype: str = "SDL",
    oes_label: Optional[str] = None,
) -> List[str]:
    """Load topology and return matching pod names, or raise PmCounterError."""
    topology = load_topology(
        namespace,
        kubectl=kubectl,
        topology_file=topology_file,
        force_refresh=force_refresh,
        max_age_seconds=max_age_seconds,
        cnftype=cnftype,
        oes_label=oes_label,
    )
    pods = list_pods_for_podtype(topology, podtype)
    if pods:
        return pods
    known = _pod_names_in_topology(topology)
    hint = ""
    if known:
        hint = "\n  Pods in topology:\n    " + "\n    ".join(known)
    raise PmCounterError(
        f"No topology pods match --podtype={podtype!r} (hyphen-bounded "
        f"name match, e.g. ntf matches rm17sdl2-ntf-66d89c64bc-abc).{hint}"
    )


def _topology_cache_path(namespace: str, cnftype: str = "SDL") -> str:
    # Use a writable temporary directory if HOME is read-only (like in some containers)
    base = os.environ.get("PMCOUNTER_CACHE_DIR")
    if not base:
        try:
            home_cache = os.path.join(os.path.expanduser("~"), ".cache", "pmcounter")
            os.makedirs(home_cache, exist_ok=True)
            base = home_cache
        except OSError:
            base = os.path.join(tempfile.gettempdir(), "pmcounter_cache")
    
    # SDL keeps the legacy filename (no suffix) so existing caches are reused.
    suffix = "" if cnftype == "SDL" else f"_{cnftype.lower()}"
    return os.path.join(base, f"{namespace}{suffix}_topology.json")


def load_topology(
    namespace: str,
    *,
    kubectl: Optional[List[str]] = None,
    topology_file: Optional[str] = None,
    force_refresh: bool = False,
    max_age_seconds: int = _TOPOLOGY_TTL_SECONDS,
    cnftype: str = "SDL",
    oes_label: Optional[str] = None,
) -> Any:
    """Return the topology JSON for `namespace`.

    Resolution order:
      1. --topology-file <path>            (explicit, never refreshed)
      2. cache file, if fresh enough        (~/.cache/pmcounter/<ns>[_<cnftype>]_topology.json)
      3. fetch from the OES pod via kubectl (and update cache)
    """
    if topology_file:
        with open(topology_file) as f:
            return json.load(f)

    cache_path = _topology_cache_path(namespace, cnftype)
    if not force_refresh and os.path.exists(cache_path):
        age = time.time() - os.path.getmtime(cache_path)
        if age < max_age_seconds:
            with open(cache_path) as f:
                return json.load(f)

    if kubectl is None:
        raise PmCounterError(
            f"Need to fetch topology for namespace={namespace!r} but no "
            f"kubectl context is available (likely --dry-run). "
            f"Pass --topology-file <path> instead."
        )

    label = oes_label or DEFAULT_OES_LABEL_BY_CNFTYPE.get(
        cnftype, "app.kubernetes.io/component=oes"
    )
    oes_pod = run(kubectl + [
        "get", "pods", "-n", namespace,
        "-l", label,
        "-o", "jsonpath={.items[0].metadata.name}",
    ]).strip()
    if not oes_pod:
        raise PmCounterError(
            f"No OES pod found in namespace {namespace!r} "
            f"(label {label}). Pass --topology-file <path> or "
            f"override the label with --oes-label."
        )

    raw = run(kubectl + [
        "exec", "-i", oes_pod, "-n", namespace,
        "--", "bash", "-c", "-l", "opsUtility topology",
    ])
    try:
        topology = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise PmCounterError(
            f"opsUtility topology did not return valid JSON: {exc}\n"
            f"First 500 chars of output:\n{raw[:500]}"
        ) from exc

    try:
        os.makedirs(os.path.dirname(cache_path), exist_ok=True)
        with open(cache_path, "w") as f:
            json.dump(topology, f)
    except OSError as exc:
        # Cache failure is non-fatal; warn and carry on.
        print(f"[warn] could not write topology cache "
              f"{cache_path}: {exc}", file=sys.stderr)

    return topology


# ---------------------------------------------------------------------------
# Counter-ID resolution (counters.json built by gen_counters_json.py)
# ---------------------------------------------------------------------------

def _default_counters_path() -> str:
    return os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "counters.json"
    )


def load_counter_map(path: Optional[str] = None) -> Dict[str, Any]:
    """Load counters.json. The file ships next to this script."""
    path = path or _default_counters_path()
    try:
        with open(path) as f:
            return json.load(f)
    except FileNotFoundError as exc:
        raise PmCounterError(
            f"counters.json not found at {path}. "
            f"Generate it by running gen_counters_json.py "
            f"(needs xlrd; see that script for proxy install hints)."
        ) from exc
    except (OSError, json.JSONDecodeError) as exc:
        raise PmCounterError(f"failed to read {path}: {exc}") from exc


_CAMEL_SPLIT = re.compile(r"[A-Z][a-z0-9]*|[a-z0-9]+|\.[a-zA-Z0-9]+")


def _tokenize_counter(name: str) -> List[str]:
    """Break 'SuccessfulLDAPBinds' -> ['successful', 'ldap', 'binds']."""
    return [m.group(0).lower() for m in _CAMEL_SPLIT.finditer(name)]


def resolve_counter(counters_map: Dict[str, Any],
                    counter_id: str) -> Dict[str, Any]:
    """Look up `counter_id`, with case-insensitive + fuzzy-hint fallbacks."""
    counters = counters_map.get("counters", {})
    if counter_id in counters:
        return counters[counter_id]

    # Case-insensitive exact match
    lower_to_real = {k.lower(): k for k in counters}
    canonical = lower_to_real.get(counter_id.lower())
    if canonical is not None:
        return counters[canonical]

    # Fuzzy hint: rank candidates by (a) substring overlap and
    # (b) shared tokens (handles transposed names like 'LDAPSuccessfulBinds'
    # vs the real 'SuccessfulLDAPBinds').
    user_tokens = set(_tokenize_counter(counter_id))
    user_lower = counter_id.lower()
    scored: List[Tuple[int, str]] = []
    for name in counters:
        name_lower = name.lower()
        score = 0
        if user_lower in name_lower or name_lower in user_lower:
            score += 5
        if user_tokens:
            shared = user_tokens & set(_tokenize_counter(name))
            score += len(shared)
        if score:
            scored.append((score, name))
    scored.sort(key=lambda kv: (-kv[0], kv[1].lower()))
    hits = [name for _, name in scored[:5]]
    hint = f"\n  Did you mean: {hits}" if hits else ""
    raise PmCounterError(
        f"counterid {counter_id!r} not found in counters.json.{hint}"
    )


def list_counter_ids_for_measurement(
    counters_map: Dict[str, Any],
    measurement_id: str,
) -> List[str]:
    """Return sorted counterids whose ``measurement`` matches (case-insensitive).

    Comma-separated ``measurement_id`` values are OR'd.
    """
    targets = [m.strip() for m in (measurement_id or "").split(",") if m.strip()]
    if not targets:
        return []
    target_lower = {m.lower() for m in targets}
    counters = counters_map.get("counters", {})
    matches = sorted({
        cid for cid, info in counters.items()
        if (info.get("measurement") or "").strip().lower() in target_lower
    })
    if matches:
        return matches
    known = sorted({
        (info.get("measurement") or "").strip()
        for info in counters.values()
        if (info.get("measurement") or "").strip()
    })
    hint = ""
    if known:
        near = [m for m in known if any(t in m.lower() for t in target_lower)]
        show = near[:8] if near else known[:8]
        hint = "\n  Known measurements (sample): " + ", ".join(show)
    raise PmCounterError(
        f"No counters in counters.json for --measurementid={measurement_id!r}."
        f"{hint}"
    )


def sum_values(rows: List[Dict[str, str]], key: Optional[str]) -> Dict[str, float]:
    """
    Sum numeric values across rows.
      * If `key` is given, only sum that key (returns {key: total}).
      * Otherwise sum every key encountered.
    Non-numeric values are silently skipped (but reported via stderr count).
    """
    totals: Dict[str, float] = defaultdict(float)
    for row in rows:
        items = ((key, row[key]),) if key else tuple(row.items())
        for k, v in items:
            if v is None:
                continue
            try:
                totals[k] += float(v)
            except (TypeError, ValueError):
                continue
    return dict(totals)


def format_total(value: float) -> str:
    """Render 5.0 as '5' but 5.25 as '5.25'."""
    return str(int(value)) if value.is_integer() else f"{value:g}"


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

_BOOL_TRUE = {"true", "t", "yes", "y", "1"}
_BOOL_FALSE = {"false", "f", "no", "n", "0"}


def _bool_arg(s: str) -> bool:
    s_low = s.strip().lower()
    if s_low in _BOOL_TRUE:
        return True
    if s_low in _BOOL_FALSE:
        return False
    raise argparse.ArgumentTypeError(
        f"expected true/false (got {s!r})"
    )


# Default SELECT lists for the two output modes.
_DEFAULT_COUNT_COLUMNS = ("valuemap",)
_DEFAULT_TABLE_COLUMNS = ("collectiontime", "attributestring", "valuemap")


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="pmcounter.py",
        description=(
            "Query sdltelemetrykeyspace.pmrawsensordata inside a Kubernetes "
            "Cassandra pod and either sum 'count' values (Count sensors) or "
            "pretty-print rows (any other sensor type)."
        ),
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    # ---- cluster targeting --------------------------------------------------
    # (Required for single-shot runs; periodic mode --file reads --namespace
    # from each counters.txt line so it can be omitted on the outer command.)
    g_cluster = p.add_argument_group("cluster")
    g_cluster.add_argument(
        "-n", "--namespace",
        help="Kubernetes namespace, e.g. ncp0005",
    )

    # ---- time window --------------------------------------------------------
    g_time = p.add_argument_group(
        "time window",
        "collectiontime range applied to every query (exclusive on both ends). "
        "Required for single-shot runs; periodic mode (--file) derives them "
        "from --period.",
    )
    g_time.add_argument(
        "--start",
        help="Start time, e.g. '2026-06-11 12:00:00.000000+0000'",
    )
    g_time.add_argument(
        "--end",
        help="End time, same format as --start",
    )

    # ---- primary-key filters (sensorid is required; the others are optional
    #      since users often want a broader query) ----------------------------
    g_key = p.add_argument_group(
        "primary-key filters",
        "(sensorid, motype, sdn, sensortype) form the compound partition key; "
        "attributestring is part of the clustering key.",
    )
    g_key.add_argument(
        "-s", "--sensorid", type=int,
        help="Sensor id (integer). Required unless --counterid is given "
             "(in which case it's auto-resolved from counters.json).",
    )
    g_key.add_argument(
        "-c", "--counterid",
        help="Counter ID (e.g. 'SuccessfulLDAPBinds') from "
             "sdl_*_counters_cnf.xls. When given, --motype and --sensorid "
             "are auto-filled from counters.json (alongside the script).",
    )
    g_key.add_argument("-m", "--motype",
                       help="Managed-object type, e.g. DB or VNFC")
    g_key.add_argument("--sdn",
                       help="SDN distinguished name, e.g. LSDL-.../VNFC-... "
                            "(if both --sdn and --pod are given, --sdn wins)")
    g_key.add_argument("--pod",
                       help="Workload pod short name (e.g. "
                            "'sdlnpiblr01-dbaccess-0-0'). Looked up in the "
                            "topology JSON together with --motype to "
                            "auto-derive --sdn. Requires --motype (or "
                            "--counterid). Mutually exclusive with --podtype.")
    g_key.add_argument("--podtype",
                       help="Expand to every topology pod whose name contains "
                            "this type as a hyphen-bounded token (e.g. "
                            "'ntf' matches 'rm17sdl2-ntf-...'). "
                            "Comma-separated types are OR'd. In --file mode "
                            "the line is cloned once per matching pod. "
                            "Mutually exclusive with --pod and --sdn.")
    g_key.add_argument("--measurementid",
                       help="Expand to every counterid in counters.json whose "
                            "'measurement' field matches (e.g. "
                            "BasicResourceUtilization). Comma-separated names "
                            "are OR'd. Mutually exclusive with --counterid; "
                            "combine with --podtype in counters.txt to query "
                            "all counters on all pods of a type in one line.")
    g_key.add_argument("-t", "--sensortype", default=None,
                       help="Sensor type. 'Count' -> sum mode; anything else "
                            "-> table mode (e.g. Resource, Latency). "
                            "Passing --all-columns/--columns also forces "
                            "table mode. If --counterid is given the value is "
                            "auto-derived from counters.json; otherwise "
                            "defaults to 'Count'. Pass empty string to omit "
                            "the filter.")
    g_key.add_argument("--attributestring",
                       help="Filter by attributestring (e.g. "
                            "'ContainerName:fm-processor;')")

    # ---- regular column filters --------------------------------------------
    g_text = p.add_argument_group("text-column filters (optional)")
    g_text.add_argument("--failurereason")
    g_text.add_argument("--tsaipaddress")
    g_text.add_argument("--uuid")

    g_bool = p.add_argument_group(
        "boolean-column filters (optional)",
        "Each takes 'true' or 'false'.",
    )
    for col in (
        "isabnormal", "isdatanotreported", "isdatasentforsync",
        "isdelta", "isrecovered", "isusedforpm",
    ):
        g_bool.add_argument(f"--{col}", type=_bool_arg, metavar="true|false")

    g_ins = p.add_argument_group("insertiontime range (optional)")
    g_ins.add_argument("--insertiontime-start", dest="insertiontime_start",
                       help="insertiontime > <ts> (same format as --start)")
    g_ins.add_argument("--insertiontime-end", dest="insertiontime_end",
                       help="insertiontime < <ts>")

    # ---- output / mode ------------------------------------------------------
    g_out = p.add_argument_group("output")
    g_out.add_argument("--key", default="count",
                       help="Count mode: key inside valuemap to sum.")
    g_out.add_argument("--all-keys", action="store_true",
                       help="Count mode: sum every key inside valuemap "
                            "(overrides --key).")
    g_out.add_argument("--columns",
                       help="Table mode: comma-separated SELECT columns. "
                            f"Default: {','.join(_DEFAULT_TABLE_COLUMNS)}. "
                            "Use --all-columns to SELECT *.")
    g_out.add_argument("--all-columns", action="store_true",
                       help="Table mode: SELECT * (overrides --columns).")
    g_out.add_argument("--limit", type=int,
                       help="Append `LIMIT N` to the CQL query.")
    g_out.add_argument("--max-col-width", type=int, default=0,
                       dest="max_col_width",
                       help="Table mode: truncate cells wider than N chars. "
                            "Default 0 = no truncation (same as cqlsh). "
                            "Set e.g. 80 if your terminal is narrow.")
    g_out.add_argument("--json", action="store_true",
                       help="Table mode: emit one JSON object per row to "
                            "stdout instead of an ASCII table.")
    g_out.add_argument("--show-rows", action="store_true",
                       help="Count mode: print every parsed valuemap before "
                            "the total.")
    g_out.add_argument("--raw", action="store_true",
                       help="Print the raw cqlsh output and exit (no parsing).")
    g_out.add_argument("--dry-run", action="store_true", dest="dry_run",
                       help="Print the generated CQL and exit without "
                            "contacting the cluster.")

    # ---- periodic / batch mode (counters.txt driver) ------------------------
    g_loop = p.add_argument_group(
        "periodic mode",
        "Repeatedly run multiple pmcounter invocations on a fixed window. "
        "Each line of --file is parsed as extra options (shlex-quoted); "
        "--start/--end are auto-derived from --period and aligned to UTC "
        "period boundaries. The script sleeps until the window end, then "
        "runs every counter line and saves output to "
        "C<start>-<end>.log in --log-dir.")
    g_loop.add_argument("--file", dest="periodic_file",
                        help="Counters file: one set of options per line "
                             "(blank lines and lines starting with '#' "
                             "are skipped). Activates periodic mode.")
    g_loop.add_argument("--period", type=int,
                        help="Window length in seconds (e.g. 300 = 5 min). "
                             "Required with --file.")
    g_loop.add_argument("--iterations", type=int, default=0,
                        help="Stop after N cycles. 0 = run forever "
                             "(default).")
    g_loop.add_argument("--resource-tail", type=int, default=60,
                        dest="resource_tail",
                        help="For Resource sensortype counters, query only "
                             "the last N seconds of the window (default 60). "
                             "Set to 0 to use the full window.")
    g_loop.add_argument("--log-dir", default=".", dest="log_dir",
                        help="Directory to write per-cycle log and xml files into. "
                             "Inside this directory, 'logs' and 'xml' subdirectories will be created.")
    g_loop.add_argument("--retention-days", type=int, default=0,
                        dest="retention_days",
                        help="Number of days to keep old log and xml files. "
                             "Files older than this will be deleted automatically. 0 means disable rotation.")
    g_loop.add_argument("--workers", type=int, default=5,
                        help="Number of parallel workers per periodic cycle "
                             "(default 5). In-process by default.")
    g_loop.add_argument(
        "--periodic-subprocess", action="store_true",
        dest="periodic_subprocess",
        help="Legacy: spawn a Python subprocess per counters.txt line.",
    )
    g_loop.add_argument("--daemon", action="store_true",
                        help="Detach from the terminal and run in the "
                             "background.  Auto-creates --log-dir, redirects "
                             "stdout/stderr into <log-dir>/pmcounter.out, "
                             "and writes the pid to "
                             "<log-dir>/pmcounter.pid.  Stop with "
                             "`kill $(cat <log-dir>/pmcounter.pid)`.")

    # ---- connection internals (rarely overridden) ---------------------------
    g_conn = p.add_argument_group("connection internals")
    g_conn.add_argument("--local", action="store_true",
                        help="Run cqlsh locally instead of via kubectl exec "
                             "(useful when running inside a pod)")
    g_conn.add_argument("--use-driver", action="store_true",
                        help="Use native cassandra-driver instead of cqlsh binary (highest efficiency). "
                             "Requires 'pip install cassandra-driver'.")
    g_conn.add_argument("--tz-offset", type=int, default=0,
                        dest="tz_offset",
                        help="Timezone offset in hours from UTC (e.g. 8 for UTC+8, -5 for UTC-5). "
                             "When specified, translates local terminal/log times to UTC before "
                             "querying Cassandra, and shifts them back for XML reports.")
    g_conn.add_argument("--keyspace", default="sdltelemetrykeyspace")
    g_conn.add_argument("--table", default="pmrawsensordata")
    g_conn.add_argument("--port", type=int, default=9042)
    g_conn.add_argument("--context", dest="context", default=None,
                        help="Kubernetes context to use for all kubectl commands")
    g_conn.add_argument("--user", default="suadmincass",
                        help="Cassandra username")
    g_conn.add_argument("--secret-name", default="casdb-secrets")
    g_conn.add_argument("--secret-key", default="cassandra_superpass")
    g_conn.add_argument("--label",
                        default="app.kubernetes.io/component=cassandra",
                        help="Label selector for Cassandra pod & svc")
    g_conn.add_argument("--counters-file", dest="counters_file",
                        help="Path to counters.json (counter-id -> "
                             "motype/sensorid map). Defaults to counters.json "
                             "next to this script.")
    g_conn.add_argument("--cnftype", choices=CNFTYPES, default="SDL",
                        help="CNF product type. Selects which motype->SDN "
                             "rule table and topology cache file to use. "
                             "Default: SDL.")
    g_conn.add_argument("--topology-file", dest="topology_file",
                        help="Path to a topology JSON file (output of "
                             "`opsUtility topology`). Skips the cluster fetch.")
    g_conn.add_argument("--refresh-topology", dest="refresh_topology",
                        action="store_true",
                        help="Ignore the cached topology and re-fetch it "
                             "from the OES pod.")
    g_conn.add_argument("--topology-max-age", type=int, default=3600,
                        dest="topology_max_age",
                        help="Maximum age in seconds for the topology cache "
                             "before it is automatically refreshed. Default: 3600 (1 hour).")
    g_conn.add_argument("--oes-label", dest="oes_label", default=None,
                        help="Override the kubectl label selector used to "
                             "find the pod that runs `opsUtility topology`. "
                             "Defaults to "
                             f"{DEFAULT_OES_LABEL_BY_CNFTYPE['SDL']!r} (SDL) / "
                             f"{DEFAULT_OES_LABEL_BY_CNFTYPE['SDLA']!r} (SDLA).")
    g_conn.add_argument("--cassandra-pod", dest="cassandra_pod",
                        help="Override Cassandra pod auto-discovery")
    g_conn.add_argument("--host",
                        help="Override Cassandra host auto-discovery")
    g_conn.add_argument("--password",
                        help="Override Cassandra password "
                             "(otherwise read from secret)")
    return p


def _collect_eq_filters(args: argparse.Namespace) -> Dict[str, Any]:
    """Pull every `--<column>` value the user provided into a dict.

    sensorid is always present (required); the rest are included only when
    the user actually passed a value, so the WHERE clause stays minimal.
    """
    filters: Dict[str, Any] = {"sensorid": args.sensorid}
    optional_cols = [
        "motype", "sdn", "sensortype", "attributestring",
        "failurereason", "tsaipaddress", "uuid",
        "isabnormal", "isdatanotreported", "isdatasentforsync",
        "isdelta", "isrecovered", "isusedforpm",
    ]
    for col in optional_cols:
        value = getattr(args, col, None)
        if value is None:
            continue
        # Treat empty string for sensortype as "omit this filter" so users
        # can run --sensortype '' to drop the default 'Count' constraint.
        if isinstance(value, str) and value == "":
            continue
        filters[col] = value
    return filters


def _resolve_columns(args: argparse.Namespace, is_count_mode: bool) -> List[str]:
    if args.all_columns:
        return ["*"]
    if args.columns:
        cols = [c.strip() for c in args.columns.split(",") if c.strip()]
        unknown = [c for c in cols if c not in TABLE_COLUMNS]
        if unknown:
            print(
                f"[warn] Unknown column(s) in --columns: {unknown}. "
                f"Known: {sorted(TABLE_COLUMNS)}",
                file=sys.stderr,
            )
        return cols
    return list(_DEFAULT_COUNT_COLUMNS if is_count_mode else _DEFAULT_TABLE_COLUMNS)


def _print_query_header(args: argparse.Namespace,
                        info: Optional[ClusterInfo],
                        eq_filters: Dict[str, Any]) -> None:
    if info is not None:
        print(f"namespace  : {info.namespace}")
        print(f"pod        : {info.pod_name}")
        print(f"cassandra  : {info.cassandra_host}:{args.port}")
    else:
        print(f"namespace  : {args.namespace}  (dry-run, no discovery)")
    print(f"window     : {args.start}  ->  {args.end}")
    for col in TABLE_COLUMNS:
        if col in eq_filters:
            print(f"{col:<10} : {eq_filters[col]}")
    if args.insertiontime_start or args.insertiontime_end:
        print(f"insertiontime range: "
              f"{args.insertiontime_start or '*'} -> "
              f"{args.insertiontime_end or '*'}")
    if args.limit:
        print(f"limit      : {args.limit}")
    print("-" * 60)


# ---------------------------------------------------------------------------
# Periodic mode (--file + --period)
# ---------------------------------------------------------------------------

_PMCOUNTER_TS_FMT = "%Y-%m-%d %H:%M:%S.000000+0000"
_LOG_NAME_TS_FMT  = "%Y-%m-%dT%H:%M:%SZ"


def _parse_time_shifted(ts_str: Optional[str], offset_hours: int) -> Optional[str]:
    """Parse a user-provided timestamp string, subtract the tz_offset to convert
    it to UTC, and return the UTC string for Cassandra querying."""
    if not ts_str:
        return None
    # Parse format like "2026-09-12 01:56:00.000000+0800" or without timezone
    # Since we are shifting it explicitly, we parse just the Y-m-d H:M:S part
    match = re.match(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})", ts_str)
    if not match:
        return ts_str  # pass through if unrecognized
    try:
        dt = _dt.datetime.strptime(match.group(1), "%Y-%m-%d %H:%M:%S")
        if offset_hours != 0:
            # User gave local time, subtract offset to get UTC
            dt = dt - _dt.timedelta(hours=offset_hours)
        return dt.strftime(_PMCOUNTER_TS_FMT)
    except ValueError:
        return ts_str


def _fmt_pm_ts(ts: float, offset_hours: int = 0) -> str:
    """Format a UTC epoch as pmcounter --start/--end string, shifted by timezone offset."""
    dt = _dt.datetime.utcfromtimestamp(ts)
    if offset_hours != 0:
        dt = dt + _dt.timedelta(hours=offset_hours)
        # Format the timezone suffix correctly like '+0800' or '-0500'
        sign = "+" if offset_hours >= 0 else "-"
        tz_suffix = f"{sign}{abs(int(offset_hours)):02d}00"
        return dt.strftime("%Y-%m-%d %H:%M:%S.000000") + tz_suffix
    return dt.strftime(_PMCOUNTER_TS_FMT)


def _fmt_log_ts(ts: float, offset_hours: int = 0) -> str:
    """Format a log timestamp, shifted by timezone offset."""
    dt = _dt.datetime.utcfromtimestamp(ts)
    if offset_hours != 0:
        dt = dt + _dt.timedelta(hours=offset_hours)
        sign = "+" if offset_hours >= 0 else "-"
        tz_suffix = f"{sign}{abs(int(offset_hours)):02d}00"
        return dt.strftime("%Y-%m-%dT%H:%M:%S") + tz_suffix
    return dt.strftime(_LOG_NAME_TS_FMT)


def _rotate_reports(dirs: List[str], retention_days: int) -> None:
    """Delete files older than retention_days from the given directories."""
    if retention_days <= 0:
        return
    now = time.time()
    cutoff = now - (retention_days * 24 * 3600)
    for d in dirs:
        if not os.path.exists(d):
            continue
        for fname in os.listdir(d):
            fpath = os.path.join(d, fname)
            if not os.path.isfile(fpath):
                continue
            try:
                if os.path.getmtime(fpath) < cutoff:
                    os.unlink(fpath)
                    print(f"[periodic] Rotated (deleted) old report: {fpath}", file=sys.stderr)
            except OSError as e:
                print(f"[warn] Failed to rotate {fpath}: {e}", file=sys.stderr)


def _archive_old_reports(log_dir: str, tz_offset: int) -> None:
    """Compress logs and xmls from previous days into the archive directory, then delete originals."""
    log_dir_logs = os.path.join(log_dir, "logs")
    log_dir_xml = os.path.join(log_dir, "xml")
    archive_dir = os.path.join(log_dir, "archive")
    
    if not os.path.exists(log_dir_logs) and not os.path.exists(log_dir_xml):
        return
        
    os.makedirs(archive_dir, exist_ok=True)
    
    # Today's date string in the target timezone
    today_str = _dt.datetime.utcfromtimestamp(time.time() + tz_offset * 3600).strftime('%Y-%m-%d')
    
    files_by_date = defaultdict(list)
    for dpath in (log_dir_logs, log_dir_xml):
        if not os.path.exists(dpath):
            continue
        for fname in os.listdir(dpath):
            # Match format: C2026-09-12T...
            match = re.match(r"^C(\d{4}-\d{2}-\d{2})T", fname)
            if match:
                files_by_date[match.group(1)].append(os.path.join(dpath, fname))
                
    for date_str, file_paths in files_by_date.items():
        if date_str < today_str:
            zip_path = os.path.join(archive_dir, f"pmcounter_{date_str}.zip")
            try:
                with zipfile.ZipFile(zip_path, 'a', zipfile.ZIP_DEFLATED) as zf:
                    for fpath in file_paths:
                        arcname = os.path.join(os.path.basename(os.path.dirname(fpath)), os.path.basename(fpath))
                        zf.write(fpath, arcname)
                # Delete originals after successful zip
                for fpath in file_paths:
                    os.unlink(fpath)
                print(f"[periodic] Archived {len(file_paths)} files for {date_str} to {zip_path}", file=sys.stderr)
            except Exception as e:
                print(f"[warn] Failed to archive files for {date_str}: {e}", file=sys.stderr)


def _read_periodic_lines(path: str) -> List[Tuple[int, List[str]]]:
    """Read a counters.txt-style file. Returns list of (line_no, argv_list).
    Blank lines and '#' comments are skipped; each remaining line is parsed
    with shlex so quoted values (e.g. --attributestring 'Foo:bar;') survive.
    """
    out: List[Tuple[int, List[str]]] = []
    with open(path) as f:
        for n, raw in enumerate(f, 1):
            stripped = raw.strip()
            if not stripped or stripped.startswith("#"):
                continue
            try:
                parts = shlex.split(stripped, comments=True)
            except ValueError as exc:
                raise PmCounterError(
                    f"{path}:{n}: cannot parse line: {exc}"
                ) from exc
            if parts:
                out.append((n, parts))
    return out


def _argv_get(parts: Sequence[str], *flags: str) -> Optional[str]:
    """Return the value of the first matching flag in a tokenized argv."""
    i = 0
    n = len(parts)
    while i < n:
        tok = parts[i]
        for flag in flags:
            if tok == flag:
                if i + 1 < n and not str(parts[i + 1]).startswith("-"):
                    return parts[i + 1]
                return None
            if tok.startswith(flag + "="):
                return tok.split("=", 1)[1]
        i += 1
    return None


def _argv_has(parts: Sequence[str], *flags: str) -> bool:
    for tok in parts:
        for flag in flags:
            if tok == flag or tok.startswith(flag + "="):
                return True
    return False


def _argv_without(parts: Sequence[str], *flags: str) -> List[str]:
    """Drop flags (and their values, when the next token is not another flag)."""
    out: List[str] = []
    skip_next = False
    for tok in parts:
        if skip_next:
            skip_next = False
            continue
        matched = False
        for flag in flags:
            if tok == flag:
                skip_next = True
                matched = True
                break
            if tok.startswith(flag + "="):
                matched = True
                break
        if not matched:
            out.append(tok)
    return out


def _expand_podtype_parts(
    line_no: int,
    parts: List[str],
    args: argparse.Namespace,
) -> List[Dict[str, Any]]:
    """Expand --podtype on one argv list into one entry per matching pod."""
    podtype = _argv_get(parts, "--podtype")
    if not podtype and not _argv_get(parts, "--pod") and not _argv_get(parts, "--sdn"):
        podtype = getattr(args, "podtype", None)
    if not podtype:
        return [{"line_no": line_no, "parts": parts, "pod": None, "error": None}]

    if _argv_get(parts, "--pod"):
        return [{
            "line_no": line_no, "parts": parts, "pod": None,
            "error": "--podtype cannot be combined with --pod on the same line",
        }]
    if _argv_get(parts, "--sdn"):
        return [{
            "line_no": line_no, "parts": parts, "pod": None,
            "error": "--podtype cannot be combined with --sdn on the same line",
        }]

    namespace = _argv_get(parts, "--namespace", "-n") or args.namespace
    if not namespace:
        return [{
            "line_no": line_no, "parts": parts, "pod": None,
            "error": "--podtype requires --namespace on the line (or the "
                     "outer command)",
        }]

    cnftype = _argv_get(parts, "--cnftype") or getattr(args, "cnftype", None) or "SDL"
    topology_file = (
        _argv_get(parts, "--topology-file") or getattr(args, "topology_file", None)
    )
    force_refresh = (
        _argv_has(parts, "--refresh-topology")
        or bool(getattr(args, "refresh_topology", False))
    )
    oes_label = _argv_get(parts, "--oes-label") or getattr(args, "oes_label", None)
    context = _argv_get(parts, "--context") or getattr(args, "context", None)
    max_age = int(getattr(args, "topology_max_age", _TOPOLOGY_TTL_SECONDS))

    try:
        kubectl = None
        if not topology_file:
            try:
                kubectl = build_kubectl_cmd(context)
            except PmCounterError:
                kubectl = None
        pods = resolve_pods_for_podtype(
            namespace,
            podtype,
            kubectl=kubectl,
            topology_file=topology_file,
            force_refresh=force_refresh,
            max_age_seconds=max_age,
            cnftype=cnftype,
            oes_label=oes_label,
        )
    except PmCounterError as exc:
        return [{
            "line_no": line_no, "parts": parts, "pod": None,
            "error": str(exc),
        }]

    print(
        f"[podtype] line {line_no}: {podtype} -> {len(pods)} pod(s): "
        f"{', '.join(pods)}",
        file=sys.stderr,
    )
    expanded: List[Dict[str, Any]] = []
    for pod in pods:
        expanded.append({
            "line_no": line_no,
            "parts": _argv_without(parts, "--podtype") + ["--pod", pod],
            "pod": pod,
            "error": None,
        })
    return expanded


def _expand_periodic_line(
    line_no: int,
    parts: List[str],
    args: argparse.Namespace,
    counters_map: Optional[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Expand --measurementid and/or --podtype for one counters.txt line."""
    measurement_id = _argv_get(parts, "--measurementid")
    counter_id = _argv_get(parts, "--counterid", "-c")

    if measurement_id and counter_id:
        return [{
            "line_no": line_no, "parts": parts, "pod": None,
            "error": "--measurementid cannot be combined with --counterid "
                     "on the same line",
        }]

    variants: List[List[str]] = []
    if measurement_id:
        if counters_map is None:
            return [{
                "line_no": line_no, "parts": parts, "pod": None,
                "error": "--measurementid requires counters.json (could not load)",
            }]
        try:
            counter_ids = list_counter_ids_for_measurement(
                counters_map, measurement_id,
            )
        except PmCounterError as exc:
            return [{
                "line_no": line_no, "parts": parts, "pod": None,
                "error": str(exc),
            }]
        stripped = _argv_without(parts, "--measurementid")
        print(
            f"[measurementid] line {line_no}: {measurement_id} -> "
            f"{len(counter_ids)} counter(s): {', '.join(counter_ids)}",
            file=sys.stderr,
        )
        variants = [stripped + ["--counterid", cid] for cid in counter_ids]
    else:
        variants = [parts]

    expanded: List[Dict[str, Any]] = []
    for variant in variants:
        expanded.extend(_expand_podtype_parts(line_no, variant, args))
    return expanded


def _line_is_resource(parts: List[str],
                      counters_map: Optional[Dict[str, Any]]) -> bool:
    """Decide whether the counters.txt line targets a Resource sensortype.

    Order of evidence:
      1. explicit --sensortype <X> in the line wins.
      2. otherwise look up --counterid <X> in counters.json.
    """
    explicit_st = None
    counter_id  = None
    it = iter(parts)
    for tok in it:
        if tok in ("-t", "--sensortype"):
            explicit_st = next(it, None)
        elif tok.startswith("--sensortype="):
            explicit_st = tok.split("=", 1)[1]
        elif tok in ("-c", "--counterid"):
            counter_id = next(it, None)
        elif tok.startswith("--counterid="):
            counter_id = tok.split("=", 1)[1]
    if explicit_st is not None:
        return explicit_st.strip().lower() == "resource"
    if counter_id and counters_map:
        try:
            info = resolve_counter(counters_map, counter_id)
            return (info.get("sensortype") or "").lower() == "resource"
        except PmCounterError:
            return False
    return False


_RE_COUNTERID_LOG = re.compile(
    r"^\[counterid\]\s+(?P<counter_id>\S+)\s+->\s+"
    r"motype=(?P<motype>\S+?),\s+"
    r"sensorid=(?P<sensorid>\S+?),\s+"
    r"sensortype=(?P<sensortype>\S+?)\s+"
    r"\(netact=(?P<netact>[^,]+),\s+measurement=(?P<measurement>[^)]+)\)"
)
_RE_PODSDN_LOG = re.compile(
    r"^\[pod->sdn(?::(?P<cnftype>[^\]]+))?\]\s+(?P<pod>\S+)\s+"
    r"\((?P<motype>\S+)\)\s+->\s+(?P<sdn>\S+)"
)
_RE_COUNT_TOTAL = re.compile(r"^\s{2,}(?P<key>\S.*?)\s*=\s*(?P<value>\S.*?)\s*$")
_RE_HEADER_KV   = re.compile(r"^(?P<key>[A-Za-z_]+)\s+:\s+(?P<value>.*?)\s*$")
_RE_ROWS_LINE   = re.compile(r"^rows\s+:\s+(?P<rows>\d+)\s*$")
_RE_ROWCNT_TRAIL = re.compile(r"^\((?P<rows>\d+)\s+rows?\)\s*$")
_RE_ERR_LINE    = re.compile(r"^\[(?P<kind>[a-zA-Z_ ]+? error)\]\s+(?P<msg>.*)$")


def _parse_pmcounter_output(stdout: str,
                            exit_code: int) -> Dict[str, Any]:
    """Reduce a child pmcounter run's captured stdout/stderr to a dict
    that drives XML report generation."""
    res: Dict[str, Any] = {
        "exit_code":   exit_code,
        "errors":      [],
        "hints":       [],
        "header":      {},
        "counter":     {},        # filled from [counterid] line
        "pod_sdn":     {},        # filled from [pod->sdn:..] line
        "cql":         "",
        "mode":        "unknown", # "count" / "table" / "empty"
        "rows":        None,      # int row count, if parseable
        "totals":      [],        # [(key, value), ...] for count mode
        "table":       None,      # {"headers": [...], "rows": [[..]]}
        "value_rows":  [],        # parsed valuemap dicts (table mode)
        "percent":     [],        # [{attributestring,collectiontime,numer,denom,percent}, ...]
        "no_rows":     False,
    }
    lines = stdout.splitlines()
    i = 0
    in_totals = False
    in_cql    = False
    while i < len(lines):
        ln = lines[i]
        i += 1
        m = _RE_COUNTERID_LOG.match(ln)
        if m:
            res["counter"].update({k: v.strip() for k, v in m.groupdict().items()})
            continue
        m = _RE_PODSDN_LOG.match(ln)
        if m:
            res["pod_sdn"].update({k: (v or "").strip()
                                   for k, v in m.groupdict().items() if v is not None})
            continue
        m = _RE_ERR_LINE.match(ln)
        if m:
            res["errors"].append({"kind": m.group("kind").strip(),
                                  "message": m.group("msg").strip()})
            continue
        if ln.startswith("[hint]") or ln.startswith("       "):
            res["hints"].append(ln.strip())
            continue
        if ln.startswith("CQL:"):
            in_cql = True
            continue
        if in_cql:
            stripped = ln.strip()
            if stripped.startswith("select"):
                res["cql"] = stripped
            if set(stripped) == {"-"}:
                in_cql = False
            continue
        if ln == "No rows returned for the given filter.":
            res["no_rows"] = True
            res["mode"]    = "empty"
            res["rows"]    = 0
            continue
        m = _RE_ROWS_LINE.match(ln)
        if m:
            res["rows"] = int(m.group("rows"))
            res["mode"] = "count"
            continue
        if ln.startswith("totals"):
            in_totals = True
            continue
        if in_totals:
            m = _RE_COUNT_TOTAL.match(ln)
            if m:
                res["totals"].append((m.group("key").strip(),
                                      m.group("value").strip()))
                continue
            if ln.strip() == "":
                in_totals = False
                continue
        m = _RE_HEADER_KV.match(ln)
        if m and m.group("key") in {
            "namespace", "pod", "cassandra", "window", "sensorid",
            "motype", "sdn", "sensortype", "attributestring", "limit",
        }:
            res["header"][m.group("key")] = m.group("value").strip()
            continue
        m = _RE_ROWCNT_TRAIL.match(ln)
        if m and res["rows"] is None:
            res["rows"] = int(m.group("rows"))

    # Table mode: pull headers + rows out of the cqlsh ASCII table that
    # appears between the second separator line and the "(N rows)" line.
    try:
        headers, rows = parse_cqlsh_table(stdout)
    except Exception:
        headers, rows = [], []
    if headers and rows:
        res["mode"]  = "table"
        res["table"] = {"headers": headers, "rows": rows}
        if res["rows"] is None:
            res["rows"] = len(rows)
        res["value_rows"] = extract_value_rows(stdout)
        if is_percent_counter(res["counter"].get("counter_id")):
            res["percent"] = compute_percent_groups(res["value_rows"])

    if res["mode"] == "unknown":
        # Subprocess failed before the query layer (e.g. counterid lookup).
        if res["errors"] or exit_code != 0:
            res["mode"] = "error"
    return res


def _xml_set_text(elem: "_ET.Element", text: Any) -> None:
    if text is None:
        return
    s = str(text)
    if s:
        elem.text = s


def _parts_to_options(parts: List[str]) -> List[Tuple[str, Optional[str]]]:
    """Split a counters.txt line (already shlex-tokenized) into
    ``(name, value)`` pairs.  Boolean flags get ``value = None``.
    """
    opts: List[Tuple[str, Optional[str]]] = []
    i = 0
    while i < len(parts):
        tok = parts[i]
        if tok.startswith("-") and len(tok) > 1:
            name = tok.lstrip("-")
            if i + 1 < len(parts) and not parts[i + 1].startswith("-"):
                opts.append((name, parts[i + 1]))
                i += 2
            else:
                opts.append((name, None))
                i += 1
        else:
            i += 1
    return opts


# --------------------------------------------------------------------------
# 3GPP-style measCollecFile (TS 32.435) helpers + emitter
# --------------------------------------------------------------------------

# When a counters.txt line did NOT pass --attributestring, these measurement
# names still get a trailing "<key>=<pod>" component in measObjLdn.  Pod name
# is derived from the SDN's last segment (e.g. 'DBN-foo' -> 'foo').
_MEASUREMENT_LDN_SUFFIX_RULES: Dict[str, str] = {
    "LoadManagementStatistics": "NodeId",
}


def _iso_zulu(epoch: int, offset_hours: int = 0) -> str:
    """Epoch seconds -> ISO-8601 timestamp shifted by timezone offset."""
    dt = _dt.datetime.utcfromtimestamp(int(epoch))
    if offset_hours != 0:
        dt = dt + _dt.timedelta(hours=offset_hours)
        sign = "+" if offset_hours >= 0 else "-"
        tz_suffix = f"{sign}{abs(int(offset_hours)):02d}:00"
        return dt.strftime("%Y-%m-%dT%H:%M:%S") + tz_suffix
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _iso_duration(seconds: int) -> str:
    """Seconds -> ISO-8601 duration like 'PT1800S'."""
    return "PT{}S".format(int(seconds))


def _sdn_to_ldn_base(sdn: str) -> str:
    """Convert pmcounter SDN to a 3GPP LDN base.

    'LSDL-sdlcnf/SDL-bengaluru/DBSRV-1/DBN-pod'
        -> 'CSDL=bengaluru,DBSRV=1,DBN=pod'

    The leading ``LSDL-*`` wrapper is dropped; ``SDL-`` is renamed to ``CSDL=``;
    every other ``KIND-VALUE`` becomes ``KIND=VALUE``.
    """
    out: List[str] = []
    for seg in (sdn or "").split("/"):
        if not seg or "-" not in seg:
            continue
        kind, _, value = seg.partition("-")
        if kind == "LSDL":
            continue
        if kind == "SDL":
            kind = "CSDL"
        out.append("{}={}".format(kind, value))
    return ",".join(out)


def _sdn_last_value(sdn: str) -> str:
    """Value of an SDN's last segment, e.g. '.../DBN-pod' -> 'pod'."""
    last = (sdn or "").rstrip("/").split("/")[-1]
    return last.partition("-")[2] if "-" in last else last


def _parse_attribute_pairs(attributestring: str) -> List[Tuple[str, str]]:
    """'UserName:hlruser;ContainerName:tsa;'
            -> [('UserName','hlruser'), ('ContainerName','tsa')]"""
    out: List[Tuple[str, str]] = []
    if not attributestring:
        return out
    s = str(attributestring).strip()
    if not s or s == "NA":
        return out
    for piece in s.split(";"):
        piece = piece.strip()
        if not piece or ":" not in piece:
            continue
        k, _, v = piece.partition(":")
        out.append((k.strip(), v.strip()))
    return out


def _count_value_from_totals(totals: List[Tuple[str, str]]) -> Optional[str]:
    """Pick the headline numeric value from a count-mode 'totals :' block.
    Prefer the 'count' key when present, otherwise the first total."""
    if not totals:
        return None
    for k, v in totals:
        if k == "count":
            return v
    return totals[0][1]


def _meas_entry_ldn(entry: Dict[str, Any], meas: str) -> Optional[str]:
    """measObjLdn for a periodic log entry (count-mode layout)."""
    parsed = entry["parsed"]
    sdn = (parsed.get("pod_sdn", {}).get("sdn")
           or parsed.get("header", {}).get("sdn", "")) or ""
    ldn_base = _sdn_to_ldn_base(sdn)
    if not ldn_base:
        return None
    opts = dict(_parts_to_options(entry.get("parts", [])))
    line_attr = opts.get("attributestring") or ""
    attr_pairs = _parse_attribute_pairs(line_attr)
    if not attr_pairs:
        rule_key = _MEASUREMENT_LDN_SUFFIX_RULES.get(meas)
        if rule_key:
            attr_pairs = [(rule_key, _sdn_last_value(sdn))]
    suffix = "".join(",{}={}".format(k, v) for k, v in attr_pairs)
    return ldn_base + suffix


def _count_value_for_xml(parsed: Dict[str, Any]) -> str:
    """Numeric string for XML even when the cycle total is zero or absent."""
    val = _count_value_from_totals(parsed.get("totals", []))
    if val is not None:
        return str(val)
    mode = parsed.get("mode") or "unknown"
    if parsed.get("no_rows") or mode == "empty":
        return "0"
    if mode == "count":
        return "0"
    if parsed.get("counter", {}).get("counter_id"):
        return "0"
    return "0"


def _build_cycle_xml(*,
                     window_start: int,
                     window_end:   int,
                     period:       int,
                     resource_tail: int,
                     cycle:        int,
                     entries:      List[Dict[str, Any]],
                     tz_offset:    int = 0) -> bytes:
    """3GPP TS 32.435 ``measCollecFile`` for one cycle.

    Entries are grouped by ``measurement`` (one <measInfo> each); counters
    within a measurement are listed alphabetically and assigned p=1..N;
    each unique ``measObjLdn`` (derived from SDN + attributestring +
    per-measurement rule) gets one <measValue> with sparse <r p="X">
    children for the counters that returned data.

    Aggregation per counter:
      * count-mode counters -> the 'count' total of the cycle
      * percent counters    -> the per-attributestring percentage (latest
                               sample, half-up to 2 decimals)
    """
    root = _ET.Element(
        "measCollecFile",
        xmlns="http://www.3gpp.org/ftp/specs/archive/32_series/32.435#measCollec",
    )
    fh = _ET.SubElement(root, "fileHeader")
    fh.set("fileFormatVersion", "32.435 V10.0")
    fh.set("vendorName",        "Nokia")
    fh.set("dnPrefix",          "")
    fh.set("startTime",         _iso_zulu(window_start, tz_offset))

    md = _ET.SubElement(root, "measData")

    # ---- group entries by measurement ----
    by_meas: "defaultdict[str, List[Dict[str, Any]]]" = defaultdict(list)
    for entry in entries:
        ci   = entry["parsed"]["counter"]
        meas = (ci.get("measurement") or "").strip() or "UNKNOWN"
        by_meas[meas].append(entry)

    for meas in sorted(by_meas):
        meas_entries = by_meas[meas]

        # measType list = every counter_id seen for this measurement
        # (alphabetical, deduped); assign 1-based p indices.
        all_cids = sorted({
            (e["parsed"]["counter"].get("counter_id") or "")
            for e in meas_entries
            if e["parsed"]["counter"].get("counter_id")
        })
        if not all_cids:
            continue
        cid_to_p = {cid: i + 1 for i, cid in enumerate(all_cids)}

        # ldn -> {counter_id -> value-string}
        by_ldn: Dict[str, Dict[str, str]] = {}

        for e in meas_entries:
            parsed = e["parsed"]
            ci  = parsed["counter"]
            cid = ci.get("counter_id")
            if not cid:
                continue

            if parsed.get("percent"):
                # Percent counters: one measValue per per-row group, using the
                # row's own attributestring (typically ContainerName=...).
                sdn = (parsed.get("pod_sdn", {}).get("sdn")
                       or parsed.get("header", {}).get("sdn", "")) or ""
                ldn_base = _sdn_to_ldn_base(sdn)
                if not ldn_base:
                    continue
                groups = parsed.get("percent") or []
                if groups:
                    for g in groups:
                        suffix = "".join(
                            ",{}={}".format(k, v)
                            for k, v in _parse_attribute_pairs(
                                g.get("attributestring", ""),
                            )
                        )
                        ldn = ldn_base + suffix
                        by_ldn.setdefault(ldn, {})[cid] = g["percent"]
                else:
                    ldn = _meas_entry_ldn(e, meas)
                    if ldn:
                        by_ldn.setdefault(ldn, {})[cid] = "0.00"
            else:
                ldn = _meas_entry_ldn(e, meas)
                if not ldn:
                    continue
                by_ldn.setdefault(ldn, {})[cid] = _count_value_for_xml(parsed)

        # ---- emit <measInfo> ----
        mi = _ET.SubElement(md, "measInfo")
        mi.set("measInfoId", meas)
        gp = _ET.SubElement(mi, "granPeriod")
        gp.set("duration", _iso_duration(window_end - window_start))
        gp.set("endTime",  _iso_zulu(window_end, tz_offset))
        rp = _ET.SubElement(mi, "repPeriod")
        rp.set("duration", _iso_duration(period))

        for cid in all_cids:
            mt = _ET.SubElement(mi, "measType")
            mt.set("p", str(cid_to_p[cid]))
            _xml_set_text(mt, cid)

        for ldn in sorted(by_ldn):
            mv = _ET.SubElement(mi, "measValue")
            mv.set("measObjLdn", ldn)
            for cid, val in sorted(
                by_ldn[ldn].items(),
                key=lambda kv: cid_to_p[kv[0]],
            ):
                r = _ET.SubElement(mv, "r")
                r.set("p", str(cid_to_p[cid]))
                _xml_set_text(r, val)

    ff = _ET.SubElement(root, "fileFooter")
    ff.set("endTime", _iso_zulu(window_end, tz_offset))

    raw = _ET.tostring(root, encoding="utf-8")
    return _minidom.parseString(raw).toprettyxml(
        indent="  ", encoding="utf-8")


def _apply_env_connection_defaults(args: argparse.Namespace) -> None:
    """Optional env overrides (useful in Job manifests / single discovery)."""
    if not getattr(args, "host", None):
        env_host = os.environ.get("PMCOUNTER_HOST", "").strip()
        if env_host:
            args.host = env_host
    if not getattr(args, "password", None):
        env_pw = os.environ.get("PMCOUNTER_PASSWORD", "").strip()
        if env_pw:
            args.password = env_pw
    if not getattr(args, "cassandra_pod", None):
        env_pod = os.environ.get("PMCOUNTER_CASSANDRA_POD", "").strip()
        if env_pod:
            args.cassandra_pod = env_pod


_PERIODIC_PARENT_CONN_ATTRS = (
    "namespace", "cnftype", "host", "password", "cassandra_pod", "user",
    "secret_name", "secret_key", "label", "port", "keyspace", "table",
    "counters_file", "topology_file", "refresh_topology", "topology_max_age",
    "oes_label", "context",
)


def _merge_periodic_parent_defaults(
    child: argparse.Namespace,
    parent: argparse.Namespace,
) -> None:
    for attr in _PERIODIC_PARENT_CONN_ATTRS:
        if getattr(child, attr, None) in (None, ""):
            val = getattr(parent, attr, None)
            if val not in (None, ""):
                setattr(child, attr, val)


def _parse_periodic_task_args(
    task: Dict[str, Any],
    parent: argparse.Namespace,
) -> argparse.Namespace:
    argv: List[str] = list(task["parts"])
    if getattr(parent, "use_driver", False) and "--use-driver" not in argv:
        argv.append("--use-driver")
    elif getattr(parent, "local", False) and "--local" not in argv:
        argv.append("--local")
    if getattr(parent, "context", None):
        argv.extend(["--context", parent.context])
    tz = int(getattr(parent, "tz_offset", 0) or 0)
    if tz and "--tz-offset" not in argv and not any(
        t.startswith("--tz-offset=") for t in argv
    ):
        argv.extend(["--tz-offset", str(tz)])
    argv.extend([
        "--start", _fmt_pm_ts(task["eff_start"], tz),
        "--end", _fmt_pm_ts(task["eff_end"], tz),
    ])
    child = build_arg_parser().parse_args(argv)
    _merge_periodic_parent_defaults(child, parent)
    return child


def _discover_cluster_for_args(
    args: argparse.Namespace,
    cache: Dict[str, ClusterInfo],
) -> ClusterInfo:
    ns = args.namespace
    if not ns:
        raise PmCounterError("--namespace is required for Cassandra discovery")
    if ns in cache:
        return cache[ns]
    info = discover_cluster_info(
        ns,
        user=args.user,
        secret_name=args.secret_name,
        secret_key=args.secret_key,
        cassandra_label=args.label,
        pod_override=args.cassandra_pod,
        host_override=args.host,
        password_override=args.password,
        kubectl_context=args.context,
    )
    cache[ns] = info
    return info


class _PeriodicRunResources:
    """Cassandra discovery + driver pools for the lifetime of a periodic Job."""

    def __init__(self, parent: argparse.Namespace) -> None:
        self.parent = parent
        self._info_cache: Dict[str, ClusterInfo] = {}
        self._pools: Dict[str, CassandraDriverPool] = {}

    def cluster_info_for(self, args: argparse.Namespace) -> ClusterInfo:
        return _discover_cluster_for_args(args, self._info_cache)

    def driver_pool_for(self, args: argparse.Namespace) -> Optional[CassandraDriverPool]:
        if not getattr(args, "use_driver", False):
            return None
        ns = args.namespace
        if ns not in self._pools:
            info = self.cluster_info_for(args)
            self._pools[ns] = CassandraDriverPool(info, port=int(args.port))
        return self._pools[ns]

    def shutdown(self) -> None:
        for pool in self._pools.values():
            try:
                pool.shutdown()
            except Exception:
                pass
        self._pools.clear()


def _warm_periodic_discovery(
    parent: argparse.Namespace,
    lines: List[Tuple[int, List[str]]],
    resources: _PeriodicRunResources,
) -> None:
    """Resolve Cassandra host/credentials once when the Job starts."""
    namespaces: set = set()
    if parent.namespace:
        namespaces.add(parent.namespace)
    for _line_no, parts in lines:
        ns = _argv_get(parts, "--namespace", "-n")
        if ns:
            namespaces.add(ns)
    for ns in sorted(namespaces):
        probe = argparse.Namespace()
        for attr in _PERIODIC_PARENT_CONN_ATTRS:
            setattr(probe, attr, getattr(parent, attr, None))
        probe.namespace = ns
        try:
            info = resources.cluster_info_for(probe)
            print(
                f"[periodic] cassandra ready ns={ns} -> "
                f"{info.cassandra_host}:{parent.port} "
                f"(discovery once per Job"
                f"{', shared driver' if getattr(parent, 'use_driver', False) else ''})",
                file=sys.stderr,
            )
        except PmCounterError as exc:
            print(
                f"[periodic] [warn] cassandra discovery ns={ns}: {exc}",
                file=sys.stderr,
            )


def _run_cli_captured(
    args: argparse.Namespace,
    *,
    cluster_info: Optional[ClusterInfo] = None,
    driver_pool: Optional[CassandraDriverPool] = None,
) -> Tuple[int, str]:
    """Run ``run_cli``; capture merged stdout+stderr for this thread only."""
    fallback = _PeriodicThreadIO._real_stderr or sys.stderr
    buf = _CaptureBuffer(fallback)
    _PeriodicThreadIO.tls.buf = buf
    try:
        rc = run_cli(
            args,
            cluster_info=cluster_info,
            driver_pool=driver_pool,
        )
    finally:
        _PeriodicThreadIO.tls.buf = None
    return rc, buf.getvalue()


def _run_periodic_child_inprocess(
    task: Dict[str, Any],
    parent: argparse.Namespace,
    run_resources: _PeriodicRunResources,
) -> Dict[str, Any]:
    stdout = ""
    rc = 0
    try:
        child_args = _parse_periodic_task_args(task, parent)
        info = run_resources.cluster_info_for(child_args)
        pool = run_resources.driver_pool_for(child_args)
        rc, stdout = _run_cli_captured(
            child_args,
            cluster_info=info,
            driver_pool=pool,
        )
    except Exception as exc:  # pragma: no cover
        stdout = "[runner error] {}\n".format(exc)
        rc = -1
    parsed = _parse_pmcounter_output(stdout, rc)
    return {
        "line_no":     task["line_no"],
        "parts":       task["parts"],
        "command":     task["pretty"],
        "eff_start":   task["eff_start"],
        "eff_end":     task["eff_end"],
        "is_resource": task["is_resource"],
        "stdout":      stdout,
        "rc":          rc,
        "parsed":      parsed,
    }


def _run_periodic_child(task: Dict[str, Any]) -> Dict[str, Any]:
    """Legacy worker: separate Python subprocess per counters.txt line."""
    cmd: List[str] = task["cmd"]
    stdout = ""
    rc     = 0
    try:
        proc = subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            universal_newlines=True,  # 3.6-compatible alias for text=True
        )
        stdout = proc.stdout or ""
        rc     = proc.returncode
    except Exception as exc:  # pragma: no cover
        stdout = "[runner error] {}\n".format(exc)
        rc     = -1
    parsed = _parse_pmcounter_output(stdout, rc)
    return {
        "line_no":     task["line_no"],
        "parts":       task["parts"],
        "command":     task["pretty"],
        "eff_start":   task["eff_start"],
        "eff_end":     task["eff_end"],
        "is_resource": task["is_resource"],
        "stdout":      stdout,
        "rc":          rc,
        "parsed":      parsed,
    }


def _install_term_handler() -> None:
    """Translate SIGTERM into KeyboardInterrupt so the existing
    ``except KeyboardInterrupt`` branch in run_periodic also catches
    ``kill <pid>`` / ``kill -TERM <pid>`` and exits cleanly."""
    def _on_sigterm(signum: int, frame: Any) -> None:
        raise KeyboardInterrupt()
    try:
        signal.signal(signal.SIGTERM, _on_sigterm)
    except (ValueError, OSError):
        # Not in main thread, or platform doesn't allow it.  Best effort.
        pass


def _daemonize(log_dir: str) -> None:
    """Detach from the controlling terminal and run in the background.

    Linux/macOS only (uses ``os.fork``).  The original process prints how
    to follow / stop the daemon and exits; the forked child becomes the
    daemon and continues into ``run_periodic``.

    Side effects in the child:
      * stdin redirected from /dev/null
      * stdout + stderr redirected to ``<log_dir>/pmcounter.out`` (append)
      * pid written to ``<log_dir>/pmcounter.pid`` (auto-removed on exit)
      * SIGHUP ignored (terminal close won't kill us)
    """
    if not hasattr(os, "fork"):
        print("[daemon] --daemon is only supported on Unix-like systems.",
              file=sys.stderr)
        sys.exit(2)

    os.makedirs(log_dir, exist_ok=True)
    log_path = os.path.abspath(os.path.join(log_dir, "pmcounter.out"))
    pid_path = os.path.abspath(os.path.join(log_dir, "pmcounter.pid"))

    # Refuse to start a second copy that would race with the first.
    if os.path.exists(pid_path):
        try:
            old_pid = int(open(pid_path).read().strip())
        except (OSError, ValueError):
            old_pid = -1
        if old_pid > 0:
            try:
                os.kill(old_pid, 0)
                print(f"[daemon] already running as pid={old_pid} "
                      f"(see {pid_path}); refusing to start a second copy.",
                      file=sys.stderr)
                print(f"[daemon] stop it first: kill {old_pid}",
                      file=sys.stderr)
                sys.exit(1)
            except OSError:
                # Stale pid file (process not alive); remove and continue.
                try:
                    os.unlink(pid_path)
                except OSError:
                    pass

    # Pre-open the log file in the parent so any permission error surfaces
    # to the user's terminal (instead of disappearing into the void).
    try:
        log_fd = os.open(log_path,
                         os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    except OSError as exc:
        print(f"[daemon] cannot open log file {log_path}: {exc}",
              file=sys.stderr)
        sys.exit(2)

    pid = os.fork()
    if pid > 0:
        # Parent: tell the user how to follow + stop, then exit.
        os.close(log_fd)
        print(f"[daemon] pmcounter detached, pid={pid}")
        print(f"[daemon] log    : {log_path}")
        print(f"[daemon] pidfile: {pid_path}")
        print(f"[daemon] follow : tail -f {log_path}")
        print(f"[daemon] stop   : kill {pid}    "
              f"# or: kill $(cat {pid_path})")
        sys.exit(0)

    # ---- child ----
    os.setsid()                          # detach from controlling terminal
    try:
        signal.signal(signal.SIGHUP, signal.SIG_IGN)
    except (ValueError, OSError):
        pass

    # Redirect stdin -> /dev/null, stdout/stderr -> log file.
    devnull_fd = os.open(os.devnull, os.O_RDONLY)
    os.dup2(devnull_fd, 0)
    os.close(devnull_fd)
    os.dup2(log_fd, 1)
    os.dup2(log_fd, 2)
    os.close(log_fd)
    # Make sure python-level streams point at the new fds and stay unbuffered
    # enough for `tail -f` to be useful.
    sys.stdout = os.fdopen(1, "w", buffering=1)
    sys.stderr = os.fdopen(2, "w", buffering=1)

    # Write the pid file and arrange for cleanup on normal exit.
    try:
        with open(pid_path, "w") as f:
            f.write(f"{os.getpid()}\n")
    except OSError as exc:
        print(f"[daemon] [warn] could not write pidfile {pid_path}: {exc}",
              file=sys.stderr)

    def _remove_pid_file() -> None:
        try:
            if os.path.exists(pid_path):
                with open(pid_path) as f:
                    if int(f.read().strip() or "0") == os.getpid():
                        os.unlink(pid_path)
        except (OSError, ValueError):
            pass
    atexit.register(_remove_pid_file)

    # Friendly startup line so the log file is self-describing.
    print(f"[daemon] pmcounter started, pid={os.getpid()}, "
          f"started_at={_dt.datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ')}",
          file=sys.stderr)


def run_periodic(args: argparse.Namespace) -> int:
    print(
        f"[periodic] build={PMCOUNTER_BUILD_ID} python={sys.version.split()[0]}",
        file=sys.stderr,
    )
    if not args.period or args.period <= 0:
        print("[error] --file requires --period > 0", file=sys.stderr)
        return 2
    if not os.path.isfile(args.periodic_file):
        print(
            f"[error] counters file not found: {args.periodic_file!r} "
            f"(check ConfigMap mount at /config)",
            file=sys.stderr,
        )
        return 2
    try:
        lines = _read_periodic_lines(args.periodic_file)
    except (OSError, PmCounterError) as exc:
        print(f"[error] {exc}", file=sys.stderr)
        return 2
    if not lines:
        print(f"[error] no usable lines in {args.periodic_file!r}",
              file=sys.stderr)
        return 2

    try:
        counters_map = load_counter_map(args.counters_file)
    except PmCounterError as exc:
        print(f"[warn] {exc} (sensortype auto-detection disabled)",
              file=sys.stderr)
        counters_map = None

    log_dir_logs = os.path.join(args.log_dir, "logs")
    log_dir_xml = os.path.join(args.log_dir, "xml")
    log_dir_archive = os.path.join(args.log_dir, "archive")
    os.makedirs(log_dir_logs, exist_ok=True)
    os.makedirs(log_dir_xml, exist_ok=True)
    os.makedirs(log_dir_archive, exist_ok=True)

    period  = args.period
    tail    = max(0, args.resource_tail)
    script  = os.path.abspath(sys.argv[0])
    workers = max(1, int(getattr(args, "workers", 5) or 1))

    _install_term_handler()

    print(f"[periodic] file={args.periodic_file} lines={len(lines)} "
          f"period={period}s resource_tail={tail}s "
          f"iterations={'infinite' if args.iterations <= 0 else args.iterations} "
          f"workers={workers} pid={os.getpid()} "
          f"log_dir={os.path.abspath(args.log_dir)} "
          f"retention={args.retention_days}days tz_offset={args.tz_offset}h", file=sys.stderr)
    print(
        "[periodic] expand: --measurementid -> --counterid, "
        "--podtype -> --pod; in-process queries (use --periodic-subprocess "
        "for legacy subprocess mode)",
        file=sys.stderr,
    )

    use_subprocess = bool(getattr(args, "periodic_subprocess", False))
    run_resources: Optional[_PeriodicRunResources] = None
    thread_io_installed = False
    try:
        if not use_subprocess:
            _PeriodicThreadIO.install()
            thread_io_installed = True
            run_resources = _PeriodicRunResources(args)
            _warm_periodic_discovery(args, lines, run_resources)

        cycle = 0
        window_end: Optional[int] = None  # carries the previous cycle's end
        while args.iterations <= 0 or cycle < args.iterations:
            # Archive logs/xml from previous days (based on tz_offset)
            _archive_old_reports(args.log_dir, getattr(args, "tz_offset", 0))

            # Check and rotate old reports (targeting the archive directory)
            if args.retention_days > 0:
                _rotate_reports([log_dir_archive], args.retention_days)

            # First cycle aligns to the next period boundary; subsequent
            # cycles are contiguous (window_start = previous window_end),
            # so we never skip a window even if a cycle takes longer than
            # --period to complete.
            if window_end is None:
                now = time.time()
                window_start = ((int(now) // period) + 1) * period
            else:
                window_start = window_end
            window_end = window_start + period

            wait = window_end - time.time()
            tag = "sleeping" if wait > 0 else "already past, running now"
            print(f"[periodic] cycle={cycle + 1} "
                  f"window={_fmt_log_ts(window_start, args.tz_offset)} -> "
                  f"{_fmt_log_ts(window_end, args.tz_offset)}  "
                  f"({tag} {max(0, int(wait))}s)",
                  file=sys.stderr)
            if wait > 0:
                time.sleep(wait)

            base_name = (
                f"C{_fmt_log_ts(window_start, args.tz_offset)}-{_fmt_log_ts(window_end, args.tz_offset)}"
            )
            log_path = os.path.join(log_dir_logs, base_name + ".log")
            xml_path = os.path.join(log_dir_xml, base_name + ".xml")

            # ---- expand lines, then build the task list ----
            expanded: List[Dict[str, Any]] = []
            for line_no, parts in lines:
                expanded.extend(
                    _expand_periodic_line(line_no, parts, args, counters_map)
                )

            tasks: List[Dict[str, Any]] = []
            for task_id, item in enumerate(expanded, 1):
                parts = item["parts"]
                is_resource = _line_is_resource(parts, counters_map)
                if is_resource and tail > 0:
                    eff_start = window_end - tail
                else:
                    eff_start = window_start
                eff_end = window_end

                exec_args = []
                if getattr(args, "use_driver", False):
                    exec_args.append("--use-driver")
                elif getattr(args, "local", False):
                    exec_args.append("--local")
                if getattr(args, "context", None):
                    exec_args.extend(["--context", args.context])
                if getattr(args, "tz_offset", 0):
                    exec_args.extend(["--tz-offset", str(args.tz_offset)])
                if getattr(args, "host", None):
                    exec_args.extend(["--host", args.host])
                if getattr(args, "password", None):
                    exec_args.extend(["--password", args.password])
                if getattr(args, "cassandra_pod", None):
                    exec_args.extend(["--cassandra-pod", args.cassandra_pod])

                cmd = [sys.executable, script] + parts + exec_args + [
                    "--start", _fmt_pm_ts(eff_start, args.tz_offset),
                    "--end",   _fmt_pm_ts(eff_end, args.tz_offset),
                ]
                pretty = " ".join(shlex.quote(c) for c in cmd)
                tasks.append({
                    "task_id":     task_id,
                    "line_no":     item["line_no"],
                    "pod":         item.get("pod"),
                    "error":       item.get("error"),
                    "parts":       parts,
                    "cmd":         cmd,
                    "pretty":      pretty,
                    "eff_start":   eff_start,
                    "eff_end":     eff_end,
                    "is_resource": is_resource,
                })

            cycle_started = time.time()
            results: Dict[int, Dict[str, Any]] = {}
            done = 0
            runnable = [t for t in tasks if not t.get("error")]
            failed_expand = [t for t in tasks if t.get("error")]

            for t in failed_expand:
                err = "[expand error] {}\n".format(t["error"])
                results[t["task_id"]] = {
                    "line_no": t["line_no"], "parts": t["parts"],
                    "command": t["pretty"],
                    "eff_start": t["eff_start"], "eff_end": t["eff_end"],
                    "is_resource": t["is_resource"],
                    "stdout": err, "rc": 2,
                    "parsed": _parse_pmcounter_output(err, 2),
                }
                print(f"[periodic] cycle={cycle + 1} "
                      f"line={t['line_no']} expand failed: {t['error']}",
                      file=sys.stderr)

            worker_fn = (
                _run_periodic_child if use_subprocess
                else lambda t: _run_periodic_child_inprocess(
                    t, args, run_resources)
            )

            # ---- run them with a thread pool ----
            with ThreadPoolExecutor(max_workers=workers,
                                    thread_name_prefix="pmcw") as pool:
                future_to_id = {
                    pool.submit(worker_fn, t): t["task_id"]
                    for t in runnable
                }
                for fut in as_completed(future_to_id):
                    task_id = future_to_id[fut]
                    try:
                        results[task_id] = fut.result()
                    except Exception as exc:  # pragma: no cover
                        results[task_id] = {
                            "line_no": task_id, "parts": [], "command": "",
                            "eff_start": window_start,
                            "eff_end": window_end,
                            "is_resource": False,
                            "stdout": f"[future error] {exc}\n",
                            "rc": -1,
                            "parsed": _parse_pmcounter_output(
                                f"[runner error] {exc}\n", -1),
                        }
                    done += 1
                    res = results[task_id]
                    print(f"[periodic] cycle={cycle + 1} "
                          f"line={res.get('line_no', task_id)} "
                          f"done ({done}/{len(runnable)}, "
                          f"rc={res['rc']})",
                          file=sys.stderr)

            # ---- write the log in counters.txt line order ----
            entries: List[Dict[str, Any]] = []
            with open(log_path, "w") as log:
                log.write(
                    f"# pmcounter periodic cycle {cycle + 1}\n"
                    f"# window : {_fmt_log_ts(window_start, args.tz_offset)} -> "
                    f"{_fmt_log_ts(window_end, args.tz_offset)}\n"
                    f"# period : {period}s  resource_tail: {tail}s  "
                    f"workers: {workers}  tz_offset: {args.tz_offset}h\n"
                    f"# lines  : {len(lines)} from {args.periodic_file} "
                    f"({len(tasks)} task(s) after expand)\n"
                    f"{'=' * 72}\n"
                )
                for t in tasks:
                    res = results.get(t["task_id"])
                    if res is None:
                        continue
                    label = "Resource(last-min)" if t["is_resource"] else "full-window"
                    pod_bit = " pod={}".format(t["pod"]) if t.get("pod") else ""
                    log.write(
                        f"\n----- line {t['line_no']}{pod_bit} [{label}] -----\n"
                        f"$ {t['pretty']}\n"
                    )
                    log.write(res["stdout"])
                    if res["rc"] != 0:
                        log.write(f"\n[non-zero exit {res['rc']}]\n")
                    entries.append({
                        "line_no":     res["line_no"],
                        "parts":       t["parts"],
                        "command":     t["pretty"],
                        "eff_start":   t["eff_start"],
                        "eff_end":     t["eff_end"],
                        "is_resource": t["is_resource"],
                        "parsed":      res["parsed"],
                    })

            try:
                xml_bytes = _build_cycle_xml(
                    window_start=window_start,
                    window_end=window_end,
                    period=period,
                    resource_tail=tail,
                    cycle=cycle + 1,
                    entries=entries,
                    tz_offset=args.tz_offset,
                )
                with open(xml_path, "wb") as xf:
                    xf.write(xml_bytes)
            except Exception as exc:  # pragma: no cover
                print(f"[periodic] [warn] could not write XML report: {exc}",
                      file=sys.stderr)
                xml_path = "(not written)"

            elapsed = time.time() - cycle_started
            print(f"[periodic] cycle={cycle + 1} done in {elapsed:.1f}s "
                  f"-> {log_path} + {xml_path}",
                  file=sys.stderr)
            cycle += 1
    except KeyboardInterrupt:
        print("\n[periodic] received SIGINT/SIGTERM, exiting cleanly.",
              file=sys.stderr)
        return 130
    except Exception as exc:
        err_out = _PeriodicThreadIO._real_stderr or sys.stderr
        print(f"[periodic] fatal error: {exc}", file=err_out)
        traceback.print_exc(file=err_out)
        return 2
    finally:
        if run_resources is not None:
            run_resources.shutdown()
        if thread_io_installed:
            _PeriodicThreadIO.uninstall()
    return 0


def main(argv: Optional[List[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    _apply_env_connection_defaults(args)

    # Periodic mode short-circuits before the single-shot validation.
    if args.periodic_file:
        if getattr(args, "daemon", False):
            _daemonize(args.log_dir)
        return run_periodic(args)
    if getattr(args, "daemon", False):
        print("[error] --daemon requires --file (periodic mode).",
              file=sys.stderr)
        return 2

    # Single-shot mode: enforce the args we made optional for periodic mode.
    missing = [
        name for name, val in (
            ("--namespace", args.namespace),
            ("--start",     args.start),
            ("--end",       args.end),
        ) if not val
    ]
    if missing:
        print(
            f"[error] missing required argument(s) for single-shot mode: "
            f"{', '.join(missing)}.  (Use --file + --period for periodic mode.)",
            file=sys.stderr,
        )
        return 2

    return run_cli(args)


def run_cli(
    args: argparse.Namespace,
    *,
    cluster_info: Optional[ClusterInfo] = None,
    driver_pool: Optional[CassandraDriverPool] = None,
) -> int:
    # --measurementid expands to one --counterid per matching measurement.
    if getattr(args, "measurementid", None):
        if args.counterid:
            print(
                "[error] --measurementid cannot be combined with --counterid "
                "(use one or the other).",
                file=sys.stderr,
            )
            return 2
        try:
            counters_map = load_counter_map(args.counters_file)
            counter_ids = list_counter_ids_for_measurement(
                counters_map, args.measurementid,
            )
        except PmCounterError as exc:
            print(f"[measurementid error] {exc}", file=sys.stderr)
            return 2
        print(
            f"[measurementid] {args.measurementid} -> {len(counter_ids)} "
            f"counter(s): {', '.join(counter_ids)}",
            file=sys.stderr,
        )
        if len(counter_ids) > 1:
            orig = list(argv if argv is not None else sys.argv[1:])
            stripped = _argv_without(orig, "--measurementid")
            worst = 0
            for i, cid in enumerate(counter_ids, 1):
                print(
                    f"\n======== [measurementid] {i}/{len(counter_ids)} "
                    f"{cid} ========",
                    file=sys.stderr,
                )
                rc = main(stripped + ["--counterid", cid])
                if rc:
                    worst = rc
            return worst
        args.counterid = counter_ids[0]

    # --counterid auto-fills --motype and --sensorid from counters.json.
    # Explicit --motype / --sensorid still win; we just warn on mismatch.
    counter_info: Optional[Dict[str, Any]] = None
    if args.counterid:
        try:
            counters_map = load_counter_map(args.counters_file)
            counter_info = dict(resolve_counter(counters_map, args.counterid))
            counter_info["counter_id"] = args.counterid
        except PmCounterError as exc:
            print(f"[counterid error] {exc}", file=sys.stderr)
            return 2

        resolved_motype = counter_info["motype"]
        resolved_sensorid = int(counter_info["sensorid"])
        resolved_sensortype = counter_info.get("sensortype") or "Count"
        if args.motype is None:
            args.motype = resolved_motype
        elif args.motype != resolved_motype:
            print(f"[warn] --motype={args.motype} differs from counter's "
                  f"motype={resolved_motype}; using --motype.", file=sys.stderr)
        if args.sensorid is None:
            args.sensorid = resolved_sensorid
        elif args.sensorid != resolved_sensorid:
            print(f"[warn] --sensorid={args.sensorid} differs from counter's "
                  f"sensorid={resolved_sensorid}; using --sensorid.",
                  file=sys.stderr)
        if args.sensortype is None:
            args.sensortype = resolved_sensortype
        elif args.sensortype != resolved_sensortype:
            print(f"[warn] --sensortype={args.sensortype!r} differs from "
                  f"counter's sensortype={resolved_sensortype!r}; using "
                  f"--sensortype.", file=sys.stderr)

        m_alts = counter_info.get("motype_alternatives") or []
        s_alts = counter_info.get("sensortype_alternatives") or []
        alt_bits = []
        if m_alts:
            alt_bits.append(f"motype alt: {', '.join(m_alts)}")
        if s_alts:
            alt_bits.append(f"sensortype alt: {', '.join(s_alts)}")
        alt_blurb = "  (" + "; ".join(alt_bits) + ")" if alt_bits else ""
        print(
            f"[counterid] {args.counterid} -> motype={counter_info['motype']}, "
            f"sensorid={counter_info['sensorid']}, "
            f"sensortype={resolved_sensortype} "
            f"(netact={counter_info['netact']}, "
            f"measurement={counter_info.get('measurement', '')}){alt_blurb}",
            file=sys.stderr,
        )

    # Final default when neither --counterid nor explicit --sensortype was given.
    if args.sensortype is None:
        args.sensortype = "Count"

    # --sensorid is required (either directly or via --counterid).
    if args.sensorid is None:
        print("[error] --sensorid is required (or supply --counterid to "
              "auto-resolve it from counters.json).", file=sys.stderr)
        return 2

    # --podtype expands to one --pod per matching topology name.
    if getattr(args, "podtype", None):
        if args.pod:
            print("[error] --podtype cannot be combined with --pod "
                  "(pick one: a single pod, or every pod of a type).",
                  file=sys.stderr)
            return 2
        if args.sdn:
            print("[error] --podtype cannot be combined with --sdn "
                  "(--sdn already pins the query to one managed object).",
                  file=sys.stderr)
            return 2
        try:
            kubectl = (
                build_kubectl_cmd(args.context) if not args.dry_run else None
            )
            max_age = int(getattr(args, "topology_max_age", _TOPOLOGY_TTL_SECONDS))
            pods = resolve_pods_for_podtype(
                args.namespace,
                args.podtype,
                kubectl=kubectl,
                topology_file=args.topology_file,
                force_refresh=args.refresh_topology,
                max_age_seconds=max_age,
                cnftype=args.cnftype,
                oes_label=args.oes_label,
            )
        except PmCounterError as exc:
            print(f"[topology error] {exc}", file=sys.stderr)
            return 2
        print(
            f"[podtype] {args.podtype} -> {len(pods)} pod(s): "
            f"{', '.join(pods)}",
            file=sys.stderr,
        )
        if len(pods) > 1:
            orig = list(argv if argv is not None else sys.argv[1:])
            stripped = _argv_without(orig, "--podtype")
            worst = 0
            for i, pod in enumerate(pods, 1):
                print(
                    f"\n======== [podtype] {i}/{len(pods)} {pod} ========",
                    file=sys.stderr,
                )
                rc = main(stripped + ["--pod", pod])
                if rc:
                    worst = rc
            return worst
        args.pod = pods[0]

    # --pod auto-derives --sdn from the topology JSON (unless --sdn was
    # supplied explicitly, in which case --sdn always wins).
    if args.pod and not args.sdn:
        if not args.motype:
            print(
                "[error] --pod requires --motype to disambiguate the SDN "
                "(e.g. VNFC vs DB give different SDNs for the same pod).",
                file=sys.stderr,
            )
            return 2
        try:
            kubectl = build_kubectl_cmd(args.context) if not args.dry_run else None
            # Extract max_age safely (default to 3600 if not set)
            max_age = getattr(args, "topology_max_age", 3600)
            topology = load_topology(
                args.namespace,
                kubectl=kubectl,
                topology_file=args.topology_file,
                force_refresh=args.refresh_topology,
                max_age_seconds=max_age,
                cnftype=args.cnftype,
                oes_label=args.oes_label,
            )
            args.sdn = resolve_sdn_for_pod(
                topology, args.pod, args.motype, cnftype=args.cnftype,
            )
            print(f"[pod->sdn:{args.cnftype}] {args.pod} ({args.motype}) -> "
                  f"{args.sdn}",
                  file=sys.stderr)
        except PmCounterError as exc:
            print(f"[topology error] {exc}", file=sys.stderr)
            return 2

    eq_filters = _collect_eq_filters(args)
    sensortype_val = eq_filters.get("sensortype", "")
    is_count_mode = str(sensortype_val).strip().lower() == "count"
    # Explicit column overrides imply the user wants the raw table, not a sum.
    if args.all_columns or args.columns:
        is_count_mode = False

    columns = _resolve_columns(args, is_count_mode)
    cql = build_cql(
        eq_filters=eq_filters,
        start=_parse_time_shifted(args.start, getattr(args, "tz_offset", 0)),
        end=_parse_time_shifted(args.end, getattr(args, "tz_offset", 0)),
        insertion_start=_parse_time_shifted(args.insertiontime_start, getattr(args, "tz_offset", 0)),
        insertion_end=_parse_time_shifted(args.insertiontime_end, getattr(args, "tz_offset", 0)),
        columns=columns,
        keyspace=args.keyspace,
        table=args.table,
        limit=args.limit,
    )

    if args.dry_run:
        _print_query_header(args, None, eq_filters)
        print("CQL:")
        print(f"  {cql}")
        return 0

    try:
        if cluster_info is not None:
            info = cluster_info
        else:
            info = discover_cluster_info(
                args.namespace,
                user=args.user,
                secret_name=args.secret_name,
                secret_key=args.secret_key,
                cassandra_label=args.label,
                pod_override=args.cassandra_pod,
                host_override=args.host,
                password_override=args.password,
                kubectl_context=args.context,
            )
    except PmCounterError as exc:
        print(f"[discovery error] {exc}", file=sys.stderr)
        return 2

    _print_query_header(args, info, eq_filters)
    print("CQL:")
    print(f"  {cql}")
    print("-" * 60)

    try:
        raw = run_cqlsh(
            info,
            cql,
            port=args.port,
            local=args.local,
            use_driver=getattr(args, "use_driver", False),
            driver_pool=driver_pool,
        )
    except PmCounterError as exc:
        print(f"[cqlsh error] {exc}", file=sys.stderr)
        return 3

    if args.raw:
        print(raw)
        return 0

    if is_count_mode:
        return _handle_count_mode(
            raw,
            key=None if args.all_keys else args.key,
            show_rows=args.show_rows,
            counter_info=counter_info,
        )

    rc = _handle_table_mode(
        raw,
        max_col_width=args.max_col_width,
        as_json=args.json,
        counter_info=counter_info,
    )
    # Average / "percent" counters (PercentCPUUsage, PercentUsedMemory, ...)
    # store ``resourceUsed`` and ``totalResourceAvailable`` in valuemap; the
    # logical reading is the last sample of the window, expressed as a
    # percentage rounded half-up to 2 decimals (per attributestring group).
    if rc == 0 and counter_info and is_percent_counter(
            counter_info.get("counter_id")):
        groups = compute_percent_groups(extract_value_rows(raw))
        print_percent_block(groups)
    return rc


def _maybe_print_alt_motype_hint(counter_info: Optional[Dict[str, Any]]) -> None:
    """If the counter has motype/sensortype alternatives, suggest them when
    the query returned 0 rows."""
    if not counter_info:
        return
    m_alts = counter_info.get("motype_alternatives") or []
    s_alts = counter_info.get("sensortype_alternatives") or []
    if not m_alts and not s_alts:
        return
    sys.stdout.flush()  # keep hint after the "No rows" stdout line in tty order
    print(
        f"\n[hint] Counter {counter_info.get('counter_id', '')!r} was queried "
        f"with motype={counter_info['motype']!r}, "
        f"sensortype={counter_info.get('sensortype', 'Count')!r}.",
        file=sys.stderr,
    )
    print("       If you expected data, also try one of:", file=sys.stderr)
    for alt in m_alts:
        print(f"         --motype '{alt}'", file=sys.stderr)
    for alt in s_alts:
        print(f"         --sensortype '{alt}'", file=sys.stderr)


def _truncate(s: str, width: int) -> str:
    if width <= 0 or len(s) <= width:
        return s
    if width <= 1:
        return s[:width]
    return s[: width - 1] + "\u2026"  # ellipsis


def _handle_table_mode(raw: str, *, max_col_width: int, as_json: bool,
                       counter_info: Optional[Dict[str, Any]] = None) -> int:
    headers, rows = parse_cqlsh_table(raw)
    if not headers or not rows:
        print("No rows returned for the given filter.")
        _maybe_print_alt_motype_hint(counter_info)
        return 0

    if as_json:
        for row in rows:
            obj: Dict[str, Any] = {}
            for col, cell in zip(headers, row):
                # Try to upgrade map cells back to dicts so they round-trip
                # cleanly through JSON.
                if cell.startswith("{") and cell.endswith("}"):
                    try:
                        parsed = ast.literal_eval(cell)
                        if isinstance(parsed, dict):
                            obj[col] = parsed
                            continue
                    except (ValueError, SyntaxError):
                        pass
                obj[col] = cell
            print(json.dumps(obj, ensure_ascii=False))
        print(f"\n({len(rows)} rows)", file=sys.stderr)
        return 0

    display_rows = (
        [[_truncate(cell, max_col_width) for cell in row] for row in rows]
        if max_col_width and max_col_width > 0
        else rows
    )
    print(format_cqlsh_table(headers, display_rows))
    print()
    print(f"({len(rows)} rows)")
    return 0


def _handle_count_mode(raw: str, *, key: Optional[str], show_rows: bool,
                       counter_info: Optional[Dict[str, Any]] = None) -> int:
    rows = parse_valuemaps(raw)
    if not rows:
        print("No rows returned for the given filter.")
        _maybe_print_alt_motype_hint(counter_info)
        return 0

    if show_rows:
        for i, row in enumerate(rows, 1):
            print(f"  [{i:>4}] {row}")
        print("-" * 60)

    totals = sum_values(rows, key)

    print(f"rows       : {len(rows)}")
    if not totals:
        target = "any key" if key is None else f"'{key}'"
        print(f"No numeric values found for {target}.")
        return 0

    if key is not None and key not in totals:
        print(f"Key '{key}' not present in any row. "
              f"Keys seen: {sorted({k for r in rows for k in r})}")
        return 0

    print("totals     :")
    for k in sorted(totals):
        print(f"  {k:<20} = {format_total(totals[k])}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
