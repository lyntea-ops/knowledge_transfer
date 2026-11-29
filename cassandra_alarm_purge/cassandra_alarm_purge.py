#!/usr/bin/env python3
"""Backup / delete / restore TLM Cassandra alarm rows by alarmuuid.

Requires Python 3.6.8+ (stdlib only).

Tables
------
  sdltelemetrykeyspace.activealarms
      PRIMARY KEY (alarmuuid)
      DELETE needs: alarmuuid

  sdltelemetrykeyspace.activefaults
      PRIMARY KEY ((sdn, correlationkey), alarmuuid)
      DELETE needs: sdn + correlationkey + alarmuuid
      For a SyntheticAlarm the parent UUID is NOT stored here. Child faults
      are keyed by suppresseduuid from suppressedalarms.

  sdltelemetrykeyspace.suppressedalarms
      PRIMARY KEY (alarmcode, syntheticuuid, suppresseduuid)
      DELETE needs: alarmcode + syntheticuuid + suppresseduuid
      Fetched when the activealarms row is a SyntheticAlarm (see below).

SyntheticAlarm detection (any one is enough)
--------------------------------------------
  * ``parameters`` contains ``SyntheticAlarmUUID:<this-alarmuuid>``
  * ``suppressedalarmuuids`` holds one or more real UUIDs (not ``NA``)

When that is true, the tool also:

  * loads ``suppressedalarms`` where ``syntheticuuid = <alarmuuid>``
  * loads ``activefaults`` for each child ``suppresseduuid``
    (the synthetic parent UUID itself has no ``activefaults`` row)

Backup format (one directory per operation)
-------------------------------------------
  manifest.json             metadata, row counts, generated CQL
  activealarms.jsonl        one SELECT JSON object per line
  activefaults.jsonl        one SELECT JSON object per line
  suppressedalarms.jsonl    one SELECT JSON object per line (may be empty)

Restore uses Cassandra ``INSERT INTO <table> JSON '...'`` so column types,
lists, maps, timestamps and nulls survive a round-trip.

``SELECT JSON`` rows are ``json.loads`` plus **one** backslash-halving pass
(cqlsh adds an extra JSON escape layer; do not loop until flat). Some FM
rows (e.g. alarmcode 70041063) store ``parameters`` with bracketed quotes
(``["BACKUP_FAIL"]``); cqlsh then emits invalid JSON (``[\\"`` closes the
string early). Those lines are repaired before ``json.loads``. Backup
``.jsonl`` files are standard ``json.dumps`` and are read without that step.
``delete`` still emits several ``correlationkey`` variants for safety.

Connection::

    python cassandra_alarm_purge.py -n rm17sdl4-ns show   --uuid <UUID>
    python cassandra_alarm_purge.py -n rm17sdl4-ns delete --uuid <UUID>
    python cassandra_alarm_purge.py -n rm17sdl4-ns restore --from <backup-dir>

Each cqlsh session starts with ``CONSISTENCY LOCAL_QUORUM`` (override with
``--consistency QUORUM``) and is killed after ``--timeout`` seconds
(default 120) so a hung kubectl exec cannot block forever.

Writes are one statement per exec, not a BATCH. If a later DELETE/INSERT
fails, restore from the backup directory printed by the command.

FM still holds an in-memory copy. After delete, if the alarm reappears,
clear it on MantaRay or restart the active fm-processor.
"""

import argparse
import base64
import json
import os
import re
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

KEYSPACE = "sdltelemetrykeyspace"
ALARMS_TABLE = "activealarms"
FAULTS_TABLE = "activefaults"
SUPPRESSED_TABLE = "suppressedalarms"
CASSANDRA_LABEL = "app.kubernetes.io/component=cassandra"
SECRET_NAME = "casdb-secrets"
CQLSH = "/opt/cassandra/bin/cqlsh"
CQL_USER = "suadmincass"
DEFAULT_TIMEOUT_SEC = 120
DEFAULT_CONSISTENCY = "LOCAL_QUORUM"
CONSISTENCY_LEVELS = (
    "LOCAL_QUORUM",
    "QUORUM",
    "LOCAL_ONE",
    "ONE",
    "ALL",
)
UUID_RE = re.compile(
    r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
)
SYNTHETIC_UUID_RE = re.compile(
    r"SyntheticAlarmUUID:([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})",
    re.IGNORECASE,
)


class ToolError(RuntimeError):
    pass


class PartialWriteError(ToolError):
    """Some CQL writes applied; later statements did not. Not a BATCH."""

    def __init__(
        self,
        completed: int,
        total: int,
        failed_stmt: str,
        cause: Exception,
    ) -> None:
        self.completed = completed
        self.total = total
        self.failed_stmt = failed_stmt
        self.cause = cause
        super().__init__(
            f"PARTIAL WRITE: {completed}/{total} statement(s) applied before failure"
        )


class AlarmSnapshot(object):
    def __init__(self, alarms=None, faults=None, suppressed=None):
        self.alarms = alarms if alarms is not None else []
        self.faults = faults if faults is not None else []
        self.suppressed = suppressed if suppressed is not None else []

    @property
    def total(self):
        return len(self.alarms) + len(self.faults) + len(self.suppressed)

    def empty(self):
        return self.total == 0


def cql_quote(value: str) -> str:
    """Single-quoted CQL literal.

    This Cassandra does not treat backslash as an escape; only ``''`` is
    special. Doubling backslashes here made INSERT JSON persist an extra
    ``\\`` in correlationkey / attributemap (``LSDL-1\\\\SDL-...``).
    """
    return "'" + value.replace("'", "''") + "'"


def normalize_cqlsh_select_json(value: Any) -> Any:
    """Undo one extra backslash-escape layer from cqlsh ``SELECT JSON``.

    cqlsh often emits JSON where backslashes are doubled again after
    ``json.loads``. One halving pass maps that to the value stored in
    Cassandra (and shown by tabular ``SELECT``). A ``while`` loop that
    keeps halving breaks NTF keys that legitimately contain ``\\\\``; skipping
    normalization leaves ``http:\\\\\\\\...`` (four slashes) in ``show``.
    """
    if isinstance(value, str):
        return value.replace("\\\\", "\\")
    if isinstance(value, list):
        return [normalize_cqlsh_select_json(item) for item in value]
    if isinstance(value, dict):
        return {
            key: normalize_cqlsh_select_json(item) for key, item in value.items()
        }
    return value


# cqlsh sometimes double-escapes inner quotes in text columns (BR 70041063).
_CQLSH_JSON_STRING_REPAIR = (
    ("parameters", ('", "possiblereasons"', '", "probablecause"', '", "region"')),
)


def _fix_malformed_inner_quotes_in_value(value: str) -> str:
    """Make a cqlsh ``parameters`` substring valid inside a JSON string literal."""
    value = value.replace('[\\\\"', '[\\"')
    value = value.replace('\\\\"]', '\\"]')
    value = re.sub(r'\["([^"\\]+)"\]', r'[\\"\1\\"]', value)
    return value


def repair_cqlsh_select_json_line(line: str) -> str:
    """Fix known invalid escaping in ``SELECT JSON`` lines from cqlsh."""
    for field, end_markers in _CQLSH_JSON_STRING_REPAIR:
        key = '"%s": "' % field
        start = line.find(key)
        if start < 0:
            continue
        val_start = start + len(key)
        val_end = None
        for marker in end_markers:
            pos = line.find(marker, val_start)
            if pos >= 0:
                val_end = pos
                break
        if val_end is None:
            continue
        raw = line[val_start:val_end]
        fixed = _fix_malformed_inner_quotes_in_value(raw)
        if fixed != raw:
            line = line[:val_start] + fixed + line[val_end:]
    return line


def loads_cqlsh_select_json_line(line: str) -> Dict[str, Any]:
    try:
        obj = json.loads(line)
    except json.JSONDecodeError:
        repaired = repair_cqlsh_select_json_line(line)
        try:
            obj = json.loads(repaired)
        except json.JSONDecodeError as exc:
            raise ToolError(
                "Failed to parse cqlsh JSON line (even after parameters repair): %s"
                % line[:200]
            ) from exc
    return normalize_cqlsh_select_json(obj)


def parse_json_rows(cqlsh_output: str) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for raw in cqlsh_output.splitlines():
        line = raw.strip()
        if not line.startswith("{"):
            continue
        rows.append(loads_cqlsh_select_json_line(line))
    return rows


def write_jsonl(path: Path, rows: List[Dict[str, Any]]) -> None:
    path.write_text(
        "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows),
        encoding="utf-8",
    )


def read_jsonl(path: Path) -> List[Dict[str, Any]]:
    if not path.exists():
        return []
    rows: List[Dict[str, Any]] = []
    for line_no, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = line.strip()
        if not line:
            continue
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError as exc:
            raise ToolError(f"Invalid JSON in {path} line {line_no}") from exc
    return rows


def insert_json_cql(table: str, row: Dict[str, Any]) -> str:
    payload = json.dumps(row, ensure_ascii=False, separators=(",", ":"))
    return f"INSERT INTO {KEYSPACE}.{table} JSON {cql_quote(payload)};"


def delete_alarms_cql(alarmuuid: str) -> str:
    return (
        f"DELETE FROM {KEYSPACE}.{ALARMS_TABLE} "
        f"WHERE alarmuuid = {cql_quote(alarmuuid)};"
    )


def correlationkey_variants(correlationkey: str) -> List[str]:
    """Build DELETE key variants for ambiguous backslash counts.

    Fetch already applies one cqlsh JSON halving pass. DELETE also tries
    further halved / doubled forms for legacy rows or old backups.
    """
    raw = str(correlationkey)
    seen: Set[str] = set()
    variants: List[str] = []

    def add(value: str) -> None:
        if value not in seen:
            seen.add(value)
            variants.append(value)

    add(raw)
    collapsed = raw
    while True:
        nxt = collapsed.replace("\\\\", "\\")
        if nxt == collapsed:
            break
        add(nxt)
        collapsed = nxt
    add(raw.replace("\\", "\\\\"))
    return variants


def delete_fault_cql(row: Dict[str, Any]) -> List[str]:
    sdn = row.get("sdn")
    correlationkey = row.get("correlationkey")
    alarmuuid = row.get("alarmuuid")
    if not sdn or correlationkey is None or not alarmuuid:
        raise ToolError(
            "activefaults row is missing sdn/correlationkey/alarmuuid; "
            "cannot build DELETE"
        )
    keys = []
    for ck in correlationkey_variants(str(correlationkey)):
        keys.append(
            f"DELETE FROM {KEYSPACE}.{FAULTS_TABLE} "
            f"WHERE sdn = {cql_quote(str(sdn))} "
            f"AND correlationkey = {cql_quote(ck)} "
            f"AND alarmuuid = {cql_quote(str(alarmuuid))};"
        )
    return keys


def delete_suppressed_cql(row: Dict[str, Any]) -> str:
    alarmcode = row.get("alarmcode")
    syntheticuuid = row.get("syntheticuuid")
    suppresseduuid = row.get("suppresseduuid")
    if alarmcode is None or not syntheticuuid or not suppresseduuid:
        raise ToolError(
            "suppressedalarms row is missing alarmcode/syntheticuuid/suppresseduuid; "
            "cannot build DELETE"
        )
    return (
        f"DELETE FROM {KEYSPACE}.{SUPPRESSED_TABLE} "
        f"WHERE alarmcode = {int(alarmcode)} "
        f"AND syntheticuuid = {cql_quote(str(syntheticuuid))} "
        f"AND suppresseduuid = {cql_quote(str(suppresseduuid))};"
    )


def select_alarms_cql(alarmuuid: str) -> str:
    return (
        f"SELECT JSON * FROM {KEYSPACE}.{ALARMS_TABLE} "
        f"WHERE alarmuuid = {cql_quote(alarmuuid)};"
    )


def select_faults_cql(alarmuuid: str) -> str:
    # alarmuuid is clustering-only on activefaults, so this needs ALLOW
    # FILTERING. Safe here because the predicate is a single UUID; on a
    # very large table it can be slow — raise --timeout if it hits the cap.
    return (
        f"SELECT JSON * FROM {KEYSPACE}.{FAULTS_TABLE} "
        f"WHERE alarmuuid = {cql_quote(alarmuuid)} ALLOW FILTERING;"
    )


def select_suppressed_by_pk_cql(alarmcode: int, syntheticuuid: str) -> str:
    return (
        f"SELECT JSON * FROM {KEYSPACE}.{SUPPRESSED_TABLE} "
        f"WHERE alarmcode = {int(alarmcode)} "
        f"AND syntheticuuid = {cql_quote(syntheticuuid)};"
    )


def select_suppressed_by_synthetic_cql(syntheticuuid: str) -> str:
    return (
        f"SELECT JSON * FROM {KEYSPACE}.{SUPPRESSED_TABLE} "
        f"WHERE syntheticuuid = {cql_quote(syntheticuuid)} ALLOW FILTERING;"
    )


def real_uuids(values: Any) -> List[str]:
    if not values:
        return []
    if isinstance(values, str):
        values = [values]
    out: List[str] = []
    seen: Set[str] = set()
    for item in values:
        text = str(item).strip().strip("'\"")
        if not text or text.upper() == "NA":
            continue
        if UUID_RE.match(text) and text.lower() not in seen:
            seen.add(text.lower())
            out.append(text)
    return out


def synthetic_uuid_from_parameters(row: Dict[str, Any]) -> Optional[str]:
    match = SYNTHETIC_UUID_RE.search(str(row.get("parameters") or ""))
    return match.group(1) if match else None


def is_synthetic_alarm(row: Dict[str, Any], alarmuuid: str) -> bool:
    syn = synthetic_uuid_from_parameters(row)
    if syn and syn.lower() == alarmuuid.lower():
        return True
    return bool(real_uuids(row.get("suppressedalarmuuids")))


def snapshot_is_synthetic(snap: AlarmSnapshot, alarmuuid: str) -> bool:
    return any(is_synthetic_alarm(row, alarmuuid) for row in snap.alarms)


def suppressed_key(row: Dict[str, Any]) -> Tuple[Any, Any, Any]:
    return (row.get("alarmcode"), row.get("syntheticuuid"), row.get("suppresseduuid"))


def merge_by_key(
    existing: List[Dict[str, Any]],
    incoming: List[Dict[str, Any]],
    key_fn,
) -> List[Dict[str, Any]]:
    seen = {key_fn(row) for row in existing}
    merged = list(existing)
    for row in incoming:
        key = key_fn(row)
        if key in seen:
            continue
        seen.add(key)
        merged.append(row)
    return merged


def merge_rows(existing: List[Dict[str, Any]], incoming: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return merge_by_key(existing, incoming, suppressed_key)


def fault_key(row: Dict[str, Any]) -> Tuple[Any, Any, Any]:
    return (row.get("sdn"), row.get("correlationkey"), row.get("alarmuuid"))


def merge_faults(existing: List[Dict[str, Any]], incoming: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return merge_by_key(existing, incoming, fault_key)


def unique_uuids(*groups: List[str]) -> List[str]:
    out: List[str] = []
    seen: Set[str] = set()
    for group in groups:
        for uid in group:
            if not uid:
                continue
            key = str(uid).lower()
            if key in seen:
                continue
            seen.add(key)
            out.append(str(uid))
    return out


def child_uuids(alarms: List[Dict[str, Any]], suppressed: List[Dict[str, Any]]) -> List[str]:
    from_parent: List[str] = []
    for row in alarms:
        from_parent.extend(real_uuids(row.get("suppressedalarmuuids")))
    from_table = real_uuids([row.get("suppresseduuid") for row in suppressed])
    return unique_uuids(from_parent, from_table)


def build_delete_stmts(alarmuuid: str, snap: AlarmSnapshot) -> List[str]:
    stmts: List[str] = []
    if snap.alarms:
        stmts.append(delete_alarms_cql(alarmuuid))
    for row in snap.faults:
        stmts.extend(delete_fault_cql(row))
    stmts.extend(delete_suppressed_cql(row) for row in snap.suppressed)
    return stmts


def build_restore_stmts(snap: AlarmSnapshot) -> List[str]:
    stmts = [insert_json_cql(ALARMS_TABLE, row) for row in snap.alarms]
    stmts.extend(insert_json_cql(FAULTS_TABLE, row) for row in snap.faults)
    stmts.extend(insert_json_cql(SUPPRESSED_TABLE, row) for row in snap.suppressed)
    return stmts


class CassandraViaKubectl:
    def __init__(
        self,
        namespace: str,
        context=None,
        pod=None,
        host=None,
        password=None,
        username: str = CQL_USER,
        timeout: int = DEFAULT_TIMEOUT_SEC,
        consistency: str = DEFAULT_CONSISTENCY,
    ) -> None:
        self.namespace = namespace
        self.context = context
        self.username = username
        self.timeout = timeout
        self.consistency = consistency
        self.pod = pod or self._discover_pod()
        self.host = host or self._discover_host()
        self.password = password or self._discover_password()

    def _kubectl_base(self) -> List[str]:
        cmd = ["kubectl"]
        if self.timeout > 0:
            cmd.append(f"--request-timeout={self.timeout}s")
        if self.context:
            cmd.extend(["--context", self.context])
        return cmd

    def _run(self, args: List[str], *, secret: bool = False) -> str:
        run_timeout = self.timeout if self.timeout > 0 else None
        try:
            completed = subprocess.run(
                args,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                universal_newlines=True,
                encoding="utf-8",
                errors="replace",
                timeout=run_timeout,
            )
        except subprocess.TimeoutExpired as exc:
            shown = args if not secret else [a if a != self.password else "***" for a in args]
            raise ToolError(
                f"Command timed out after {self.timeout}s (hung kubectl/cqlsh). "
                f"Retry with --timeout <seconds>. Command: {shown}"
            ) from exc
        if completed.returncode != 0:
            err = completed.stderr.strip() or completed.stdout.strip()
            shown = args if not secret else [a if a != self.password else "***" for a in args]
            raise ToolError(f"Command failed ({completed.returncode}): {shown}\n{err}")
        return completed.stdout.strip()

    def _discover_pod(self) -> str:
        out = self._run(
            self._kubectl_base()
            + [
                "get",
                "pods",
                "-n",
                self.namespace,
                "-l",
                CASSANDRA_LABEL,
                "-o",
                "jsonpath={.items[0].metadata.name}",
            ]
        )
        if not out:
            raise ToolError(f"No Cassandra pod in namespace {self.namespace}")
        return out

    def _discover_host(self) -> str:
        out = self._run(
            self._kubectl_base()
            + [
                "get",
                "svc",
                "-n",
                self.namespace,
                "-l",
                CASSANDRA_LABEL,
                "-o",
                "jsonpath={.items[0].metadata.name}",
            ]
        )
        if not out:
            raise ToolError(f"No Cassandra service in namespace {self.namespace}")
        return out

    def _discover_password(self) -> str:
        b64 = self._run(
            self._kubectl_base()
            + [
                "get",
                "secret",
                SECRET_NAME,
                "-n",
                self.namespace,
                "-o",
                "jsonpath={.data.cassandra_superpass}",
            ]
        )
        if not b64:
            raise ToolError(f"Secret {SECRET_NAME} has empty cassandra_superpass")
        return base64.b64decode(b64).decode("utf-8")

    def _cql_preamble(self) -> str:
        return f"CONSISTENCY {self.consistency};\nPAGING OFF;\n"

    def _run_cqlsh(self, script: str) -> str:
        body = script.strip()
        if not body.endswith(";"):
            body += ";"
        full = self._cql_preamble() + body
        args = self._kubectl_base() + [
            "exec",
            "-i",
            self.pod,
            "-n",
            self.namespace,
            "--",
            CQLSH,
            f"--username={self.username}",
            f"--password={self.password}",
            self.host,
            "9042",
        ]
        run_timeout = self.timeout if self.timeout > 0 else None
        try:
            completed = subprocess.run(
                args,
                input=full,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                universal_newlines=True,
                encoding="utf-8",
                errors="replace",
                timeout=run_timeout,
            )
        except subprocess.TimeoutExpired as exc:
            raise ToolError(
                "cqlsh timed out after {}s (hung kubectl exec). "
                "Retry with --timeout <seconds>.\n--- CQL ---\n{}".format(
                    self.timeout, body
                )
            ) from exc
        if completed.returncode != 0:
            err = completed.stderr.strip() or completed.stdout.strip()
            raise ToolError(f"cqlsh failed:\n{err}\n--- CQL ---\n{body}")
        combined = (completed.stdout or "") + ("\n" + completed.stderr if completed.stderr else "")
        if re.search(r"InvalidRequest|SyntaxException|Unauthorized", combined):
            raise ToolError(f"cqlsh rejected the statement:\n{combined}\n--- CQL ---\n{body}")
        return completed.stdout or ""

    def execute(self, cql: str) -> str:
        return self._run_cqlsh(cql.strip().rstrip(";") + ";")

    def execute_writes(self, statements: List[str]) -> None:
        """Run each write in its own cqlsh. Not a BATCH.

        correlationkey can contain ``;``, so several statements on one stdin
        would be split incorrectly. If statement N fails, 1..N-1 are already
        applied — caller must restore from the backup directory.
        """
        pending = [stmt.strip() for stmt in statements if stmt.strip()]
        completed = 0
        for stmt in pending:
            try:
                self._run_cqlsh(stmt)
            except ToolError as exc:
                raise PartialWriteError(
                    completed=completed,
                    total=len(pending),
                    failed_stmt=stmt,
                    cause=exc,
                ) from exc
            completed += 1

    def fetch_suppressed(self, alarmuuid: str, alarms: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        codes: List[int] = []
        for alarm in alarms:
            code = alarm.get("alarmcode")
            if code is None:
                continue
            code_int = int(code)
            if code_int not in codes:
                codes.append(code_int)
        for code in codes:
            rows = merge_rows(
                rows,
                parse_json_rows(self.execute(select_suppressed_by_pk_cql(code, alarmuuid))),
            )
        rows = merge_rows(
            rows,
            parse_json_rows(self.execute(select_suppressed_by_synthetic_cql(alarmuuid))),
        )
        return rows

    def fetch_faults(self, alarmuuids: List[str]) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        for uid in unique_uuids(alarmuuids):
            rows = merge_faults(
                rows,
                parse_json_rows(self.execute(select_faults_cql(uid))),
            )
        return rows

    def fetch_alarm(
        self,
        alarmuuid: str,
        extra_fault_uuids=None,
    ) -> AlarmSnapshot:
        alarms = parse_json_rows(self.execute(select_alarms_cql(alarmuuid)))
        suppressed = self.fetch_suppressed(alarmuuid, alarms)
        # Synthetic parent UUID is not a key in activefaults. Child faults use
        # suppresseduuid as alarmuuid. Always include the parent UUID as well
        # so a non-synthetic alarm still matches one-to-one.
        fault_ids = unique_uuids(
            [alarmuuid],
            child_uuids(alarms, suppressed),
            extra_fault_uuids or [],
        )
        faults = self.fetch_faults(fault_ids)
        return AlarmSnapshot(alarms=alarms, faults=faults, suppressed=suppressed)


def default_backup_root() -> Path:
    return Path.cwd() / "cassandra_alarm_backups"


def new_backup_dir(root: Path, alarmuuid: str) -> Path:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path = root / alarmuuid / stamp
    path.mkdir(parents=True, exist_ok=False)
    return path


def save_backup(
    backup_dir: Path,
    alarmuuid: str,
    namespace: str,
    snap: AlarmSnapshot,
    consistency: str = DEFAULT_CONSISTENCY,
) -> Dict[str, Any]:
    write_jsonl(backup_dir / f"{ALARMS_TABLE}.jsonl", snap.alarms)
    write_jsonl(backup_dir / f"{FAULTS_TABLE}.jsonl", snap.faults)
    write_jsonl(backup_dir / f"{SUPPRESSED_TABLE}.jsonl", snap.suppressed)
    delete_stmts = build_delete_stmts(alarmuuid, snap)
    restore_stmts = build_restore_stmts(snap)
    header = f"CONSISTENCY {consistency};\n"
    (backup_dir / "delete.cql").write_text(
        header + "\n".join(delete_stmts) + ("\n" if delete_stmts else ""),
        encoding="utf-8",
    )
    (backup_dir / "restore.cql").write_text(
        header + "\n".join(restore_stmts) + ("\n" if restore_stmts else ""),
        encoding="utf-8",
    )
    manifest = {
        "alarmuuid": alarmuuid,
        "namespace": namespace,
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "keyspace": KEYSPACE,
        "consistency": consistency,
        "synthetic_alarm": snapshot_is_synthetic(snap, alarmuuid),
        "counts": {
            ALARMS_TABLE: len(snap.alarms),
            FAULTS_TABLE: len(snap.faults),
            SUPPRESSED_TABLE: len(snap.suppressed),
        },
        "delete_cql": delete_stmts,
        "restore_cql": restore_stmts,
    }
    (backup_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    return manifest


def load_backup(backup_dir: Path) -> Tuple[Dict[str, Any], AlarmSnapshot]:
    manifest_path = backup_dir / "manifest.json"
    if not manifest_path.exists():
        raise ToolError(f"Not a backup directory (missing manifest.json): {backup_dir}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    snap = AlarmSnapshot(
        alarms=read_jsonl(backup_dir / f"{ALARMS_TABLE}.jsonl"),
        faults=read_jsonl(backup_dir / f"{FAULTS_TABLE}.jsonl"),
        suppressed=read_jsonl(backup_dir / f"{SUPPRESSED_TABLE}.jsonl"),
    )
    return manifest, snap


def summarize(snap: AlarmSnapshot, alarmuuid: str) -> str:
    synthetic = snapshot_is_synthetic(snap, alarmuuid)
    lines = [
        f"synthetic_alarm: {'yes' if synthetic else 'no'}",
        f"activealarms: {len(snap.alarms)} row(s)",
        f"activefaults: {len(snap.faults)} row(s)",
        f"suppressedalarms: {len(snap.suppressed)} row(s)",
    ]
    for i, row in enumerate(snap.alarms, 1):
        lines.append(
            "  alarm[{}] hostname={} alarmcode={} sdn={} SyntheticAlarmUUID={} children={}".format(
                i,
                row.get("hostname"),
                row.get("alarmcode"),
                row.get("sdn"),
                synthetic_uuid_from_parameters(row) or "-",
                real_uuids(row.get("suppressedalarmuuids")) or ["-"],
            )
        )
    for i, row in enumerate(snap.faults, 1):
        child_uuid = str(row.get("alarmuuid") or "")
        role = "parent" if child_uuid.lower() == alarmuuid.lower() else "child"
        lines.append(
            "  fault[{}] {} alarmuuid={} hostname={} sdn={} correlationkey={}".format(

                i,
                role,
                child_uuid or "-",
                row.get("hostname"),
                row.get("sdn"),
                row.get("correlationkey"),
            )
        )
    for i, row in enumerate(snap.suppressed, 1):
        lines.append(
            "  suppressed[{}] alarmcode={} syntheticuuid={} suppresseduuid={} hostname={}".format(
                i,
                row.get("alarmcode"),
                row.get("syntheticuuid"),
                row.get("suppresseduuid"),
                row.get("hostname"),
            )
        )
    if synthetic:
        expected = []
        for row in snap.alarms:
            expected.extend(real_uuids(row.get("suppressedalarmuuids")))
        found = real_uuids([row.get("suppresseduuid") for row in snap.suppressed])
        missing = [uid for uid in expected if uid.lower() not in {x.lower() for x in found}]
        extra = [uid for uid in found if uid.lower() not in {x.lower() for x in expected}]
        if expected and not snap.suppressed:
            lines.append(
                "  warning: SyntheticAlarm detected but suppressedalarms has 0 rows "
                f"for syntheticuuid={alarmuuid}"
            )
        elif missing:
            lines.append(f"  warning: suppressedalarmuuids not in suppressedalarms: {missing}")
        if extra and expected:
            lines.append(f"  note: extra suppressedalarms rows not listed on the parent: {extra}")
        fault_ids = {str(row.get("alarmuuid") or "").lower() for row in snap.faults}
        missing_faults = [uid for uid in expected if uid.lower() not in fault_ids]
        if expected and missing_faults:
            lines.append(
                f"  warning: suppresseduuid not found in activefaults: {missing_faults}"
            )
    return "\n".join(lines)


def confirm(prompt: str, assume_yes: bool) -> None:
    if assume_yes:
        return
    if not sys.stdin.isatty():
        raise ToolError("Refusing to run without --yes when stdin is not a TTY")
    answer = input(f"{prompt} [y/N]: ").strip().lower()
    if answer not in {"y", "yes"}:
        raise ToolError("Aborted")


def restore_hint(namespace: str, backup_dir: Path) -> str:
    return (
        f"python {Path(__file__).name} -n {namespace} restore --from {backup_dir}"
    )


def format_partial_write(
    operation: str,
    namespace: str,
    backup_dir: Path,
    exc: PartialWriteError,
) -> str:
    cause = str(exc.cause).strip() if exc.cause else ""
    lines = [
        f"PARTIAL {operation}: {exc.completed}/{exc.total} statement(s) applied. "
        "Statements are sent one-at-a-time (not a Cassandra BATCH), so the cluster "
        "is already half-changed.",
        f"Failed statement: {exc.failed_stmt}",
    ]
    if cause:
        lines.append(cause)
    lines.append("Do not retry the same write blindly. Restore from the backup first:")
    lines.append(f"  {restore_hint(namespace, backup_dir)}")
    if operation == "DELETE":
        lines.append("After restore succeeds, inspect with show, then retry delete.")
    else:
        lines.append("INSERT JSON is an upsert; retry the same restore after the cluster is healthy.")
    return "\n".join(lines)


def cmd_show(cass: CassandraViaKubectl, alarmuuid: str) -> int:
    snap = cass.fetch_alarm(alarmuuid)
    print(summarize(snap, alarmuuid))
    if snap.empty():
        print("No rows found.")
        return 1
    return 0


def cmd_backup(
    cass: CassandraViaKubectl,
    alarmuuid: str,
    backup_root: Path,
) -> Path:
    snap = cass.fetch_alarm(alarmuuid)
    if snap.empty():
        raise ToolError(f"No rows for alarmuuid={alarmuuid}; nothing to back up")
    backup_dir = new_backup_dir(backup_root, alarmuuid)
    save_backup(backup_dir, alarmuuid, cass.namespace, snap, consistency=cass.consistency)
    print(summarize(snap, alarmuuid))
    print(f"Backup written to {backup_dir}")
    return backup_dir


def cmd_delete(
    cass: CassandraViaKubectl,
    alarmuuid: str,
    backup_root: Path,
    assume_yes: bool,
    dry_run: bool,
) -> int:
    snap = cass.fetch_alarm(alarmuuid)
    if snap.empty():
        raise ToolError(f"No rows for alarmuuid={alarmuuid}; nothing to delete")
    print(summarize(snap, alarmuuid))
    stmts = build_delete_stmts(alarmuuid, snap)
    print("Delete CQL:")
    for stmt in stmts:
        print(f"  {stmt}")
    if dry_run:
        print("Dry-run: no backup written, no rows deleted.")
        return 0
    confirm(f"Backup then DELETE {snap.total} row(s) for {alarmuuid}?", assume_yes)
    backup_dir = new_backup_dir(backup_root, alarmuuid)
    save_backup(backup_dir, alarmuuid, cass.namespace, snap, consistency=cass.consistency)
    reloaded = AlarmSnapshot(
        alarms=read_jsonl(backup_dir / f"{ALARMS_TABLE}.jsonl"),
        faults=read_jsonl(backup_dir / f"{FAULTS_TABLE}.jsonl"),
        suppressed=read_jsonl(backup_dir / f"{SUPPRESSED_TABLE}.jsonl"),
    )
    if (
        len(reloaded.alarms) != len(snap.alarms)
        or len(reloaded.faults) != len(snap.faults)
        or len(reloaded.suppressed) != len(snap.suppressed)
    ):
        raise ToolError(f"Backup verification failed under {backup_dir}; delete aborted")
    print(f"Backup written to {backup_dir}")
    try:
        cass.execute_writes(stmts)
    except PartialWriteError as exc:
        raise ToolError(
            format_partial_write("DELETE", cass.namespace, backup_dir, exc)
        ) from exc
    known_fault_uuids = unique_uuids(
        [str(row.get("alarmuuid")) for row in snap.faults if row.get("alarmuuid")],
        child_uuids(snap.alarms, snap.suppressed),
    )
    left = cass.fetch_alarm(alarmuuid, extra_fault_uuids=known_fault_uuids)
    if not left.empty():
        raise ToolError(
            "Delete ran but rows are still present. Cassandra may be half-changed. "
            "Restore from the backup, then retry:\n"
            f"  {restore_hint(cass.namespace, backup_dir)}\n"
            + summarize(left, alarmuuid)
        )
    print("Delete verified: 0 rows remain in activealarms, activefaults, and suppressedalarms.")
    print(f"Restore with: {restore_hint(cass.namespace, backup_dir)}")
    return 0


def cmd_restore(
    cass: CassandraViaKubectl,
    backup_dir: Path,
    assume_yes: bool,
    dry_run: bool,
) -> int:
    manifest, snap = load_backup(backup_dir)
    alarmuuid = str(manifest.get("alarmuuid", "?"))
    print(f"Backup {backup_dir}")
    print(f"Created {manifest.get('created_utc')}  uuid={alarmuuid}")
    print(summarize(snap, alarmuuid))
    if snap.empty():
        raise ToolError("Backup is empty; nothing to restore")
    stmts = build_restore_stmts(snap)
    if dry_run:
        print("Dry-run restore CQL:")
        for stmt in stmts:
            print(f"  {stmt}")
        return 0
    confirm(f"Restore {snap.total} row(s) for {alarmuuid}?", assume_yes)
    try:
        cass.execute_writes(stmts)
    except PartialWriteError as exc:
        raise ToolError(
            format_partial_write("RESTORE", cass.namespace, backup_dir, exc)
        ) from exc
    known_fault_uuids = unique_uuids(
        [str(row.get("alarmuuid")) for row in snap.faults if row.get("alarmuuid")],
        child_uuids(snap.alarms, snap.suppressed),
    )
    got = cass.fetch_alarm(alarmuuid, extra_fault_uuids=known_fault_uuids)
    print("After restore:")
    print(summarize(got, alarmuuid))
    if (
        len(got.alarms) < len(snap.alarms)
        or len(got.faults) < len(snap.faults)
        or len(got.suppressed) < len(snap.suppressed)
    ):
        raise ToolError(
            "Restore finished but Cassandra has fewer rows than the backup. "
            "Retry the same restore (INSERT JSON is an upsert):\n"
            f"  {restore_hint(cass.namespace, backup_dir)}"
        )
    print("Restore verified.")
    return 0


def run_self_test() -> None:
    """Offline checks (no kubectl/Cassandra). Raises ToolError on failure."""
    br_uuid = "60a20ca9-60e7-4eea-a7de-6ff43601e6a0"
    broken_br_line = (
        '{"alarmuuid": "%s", "alarmcode": 70041063, '
        '"parameters": "ServiceName:sdl-cmdb-secrets[\\\\"BACKUP_FAIL\\\\"];", '
        '"possiblereasons": "1. Backup and restore service failed.", '
        '"probablecause": "SOFTWARE_ERROR"}'
    ) % br_uuid
    row = loads_cqlsh_select_json_line(broken_br_line)
    expected_params = 'ServiceName:sdl-cmdb-secrets["BACKUP_FAIL"];'
    if row.get("parameters") != expected_params:
        raise ToolError(
            "BR parameters parse: got %r want %r"
            % (row.get("parameters"), expected_params)
        )

    bare_quotes_line = (
        '{"alarmuuid": "%s", '
        '"parameters": "ServiceName:sdl-cmdb-secrets["BACKUP_FAIL"];", '
        '"possiblereasons": "x"}'
    ) % br_uuid
    row2 = loads_cqlsh_select_json_line(bare_quotes_line)
    if row2.get("parameters") != expected_params:
        raise ToolError("bare-quote parameters repair failed")

    mock_cqlsh = (
        "\n"
        " [json]\n"
        "%s\n"
        "\n"
        "(1 rows)\n"
    ) % broken_br_line
    parsed = parse_json_rows(mock_cqlsh)
    if len(parsed) != 1 or parsed[0]["alarmuuid"] != br_uuid:
        raise ToolError("parse_json_rows mock cqlsh output failed")

    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "activealarms.jsonl"
        write_jsonl(path, parsed)
        roundtrip = read_jsonl(path)
        if roundtrip[0].get("parameters") != expected_params:
            raise ToolError("backup jsonl round-trip parameters mismatch")
        cql = insert_json_cql(ALARMS_TABLE, roundtrip[0])
        if "INSERT INTO %s.%s JSON" % (KEYSPACE, ALARMS_TABLE) not in cql:
            raise ToolError("insert_json_cql missing INSERT")
        if br_uuid not in cql:
            raise ToolError("insert_json_cql missing alarmuuid")

    del_cql = delete_alarms_cql(br_uuid)
    if br_uuid not in del_cql:
        raise ToolError("delete_alarms_cql missing uuid")

    ntf_line = (
        '{"correlationkey": "http:\\\\\\\\10.0.0.1/path", "alarmuuid": "%s"}'
    ) % br_uuid
    ntf = loads_cqlsh_select_json_line(ntf_line)
    if ntf.get("correlationkey") != "http:\\10.0.0.1/path":
        raise ToolError(
            "NTF backslash normalize: got %r" % (ntf.get("correlationkey"),)
        )


def cmd_self_test() -> int:
    run_self_test()
    print("self-test: OK (offline — BR 70041063 JSON repair, jsonl round-trip, NTF backslash)")
    return 0


def cmd_list(backup_root: Path) -> int:
    if not backup_root.exists():
        print(f"No backups under {backup_root}")
        return 0
    found = sorted(backup_root.glob("*/*/manifest.json"))
    if not found:
        print(f"No backups under {backup_root}")
        return 0
    for manifest_path in found:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        counts = manifest.get("counts", {})
        synthetic = "synthetic" if manifest.get("synthetic_alarm") else "plain"
        print(
            f"{manifest_path.parent}  uuid={manifest.get('alarmuuid')}  "
            f"alarms={counts.get(ALARMS_TABLE, 0)} faults={counts.get(FAULTS_TABLE, 0)} "
            f"suppressed={counts.get(SUPPRESSED_TABLE, 0)}  "
            f"{synthetic}  ns={manifest.get('namespace')}  at={manifest.get('created_utc')}"
        )
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Backup, delete, and restore sdltelemetrykeyspace alarm rows by alarmuuid, "
            "including suppressedalarms children of a SyntheticAlarm."
        )
    )
    parser.add_argument("-n", "--namespace", default=os.environ.get("NAMESPACE", ""), help="K8s namespace (or env NAMESPACE)")
    parser.add_argument("--context", default=os.environ.get("KUBE_CONTEXT"), help="kubectl context")
    parser.add_argument("--pod", help="Cassandra pod name (skip discovery)")
    parser.add_argument("--host", help="Cassandra service/host used inside the pod (skip discovery)")
    parser.add_argument("--password", help="suadmincass password (skip secret discovery)")
    parser.add_argument("--backup-dir", type=Path, default=default_backup_root(), help="Root directory for backups")
    parser.add_argument("-y", "--yes", action="store_true", help="Do not prompt")
    parser.add_argument("--dry-run", action="store_true", help="Print CQL only; do not write")
    parser.add_argument(
        "--consistency",
        default=DEFAULT_CONSISTENCY,
        choices=CONSISTENCY_LEVELS,
        help=(
            "Cassandra consistency for SELECT/DELETE/INSERT "
            f"(default: {DEFAULT_CONSISTENCY})"
        ),
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=DEFAULT_TIMEOUT_SEC,
        help=(
            "Seconds before a hung kubectl/cqlsh is killed "
            f"(default: {DEFAULT_TIMEOUT_SEC}; 0 = wait forever)"
        ),
    )

    sub = parser.add_subparsers(dest="command")
    show = sub.add_parser("show", help="Select activealarms, activefaults, and suppressedalarms")
    show.add_argument("--uuid", required=True)

    backup = sub.add_parser("backup", help="Save rows without deleting")
    backup.add_argument("--uuid", required=True)

    delete = sub.add_parser("delete", help="Backup, then delete parent and suppressed children")
    delete.add_argument("--uuid", required=True)

    restore = sub.add_parser("restore", help="Re-insert rows from a backup directory")
    restore.add_argument("--from", dest="from_dir", type=Path, required=True)

    sub.add_parser("list", help="List local backup directories")
    sub.add_parser(
        "self-test",
        help="Offline regression checks (no cluster; validates 70041063 JSON repair)",
    )
    return parser


def require_uuid(value: str) -> str:
    value = value.strip()
    if not UUID_RE.match(value):
        raise ToolError(f"Not a UUID: {value}")
    return value


def connect(args: argparse.Namespace) -> CassandraViaKubectl:
    if not args.namespace:
        raise ToolError("Pass --namespace / -n, or set env NAMESPACE")
    if args.timeout < 0:
        raise ToolError("--timeout must be >= 0")
    print(f"Namespace : {args.namespace}", file=sys.stderr)
    cass = CassandraViaKubectl(
        namespace=args.namespace,
        context=args.context,
        pod=args.pod,
        host=args.host,
        password=args.password,
        timeout=args.timeout,
        consistency=args.consistency,
    )
    print(f"Pod       : {cass.pod}", file=sys.stderr)
    print(f"CQL host  : {cass.host}", file=sys.stderr)
    print(f"Consistency: {cass.consistency}", file=sys.stderr)
    print(
        f"Timeout   : {cass.timeout}s" if cass.timeout else "Timeout   : none",
        file=sys.stderr,
    )
    return cass


def main(argv=None):
    if sys.version_info < (3, 6):
        print("ERROR: Python 3.6.8 or later is required", file=sys.stderr)
        return 1
    parser = build_parser()
    args = parser.parse_args(argv)
    if not args.command:
        parser.error(
            "a command is required (show, backup, delete, restore, list, self-test)"
        )
    try:
        if args.command == "self-test":
            return cmd_self_test()
        if args.command == "list":
            return cmd_list(args.backup_dir)
        cass = connect(args)
        if args.command == "show":
            return cmd_show(cass, require_uuid(args.uuid))
        if args.command == "backup":
            cmd_backup(cass, require_uuid(args.uuid), args.backup_dir)
            return 0
        if args.command == "delete":
            return cmd_delete(
                cass,
                require_uuid(args.uuid),
                args.backup_dir,
                assume_yes=args.yes,
                dry_run=args.dry_run,
            )
        if args.command == "restore":
            return cmd_restore(
                cass,
                args.from_dir,
                assume_yes=args.yes,
                dry_run=args.dry_run,
            )
        parser.error(f"Unknown command {args.command}")
        return 2
    except ToolError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
