# Cassandra Alarm Purge — User Manual

Tool: `cassandra_alarm_purge.py` (run from this directory)

Use this tool when a stale TLM alarm must be removed from Cassandra and you need a way to put the row back if the delete was a mistake.

It operates on one `alarmuuid` at a time in keyspace `sdltelemetrykeyspace`:

| Table | Primary key | How the tool deletes |
| --- | --- | --- |
| `activealarms` | `(alarmuuid)` | `DELETE ... WHERE alarmuuid = ?` |
| `activefaults` | `((sdn, correlationkey), alarmuuid)` | `DELETE ... WHERE sdn = ? AND correlationkey = ? AND alarmuuid = ?`. For a SyntheticAlarm this `alarmuuid` is each **child** `suppresseduuid`, not the parent. |
| `suppressedalarms` | `(alarmcode, syntheticuuid, suppresseduuid)` | `DELETE ... WHERE alarmcode = ? AND syntheticuuid = ? AND suppresseduuid = ?` |

You never have to type `sdn`, `correlationkey`, or the suppressed primary key. The tool reads them from the selected rows.

If the `activealarms` row is a **SyntheticAlarm**, every matching `suppressedalarms` child (`syntheticuuid = alarmuuid`) is backed up and deleted with the parent. See [SyntheticAlarm](#syntheticalarm).

This is a Cassandra-only cleanup. It does not clear the in-memory table inside `fm-processor`. See [After a successful delete](#after-a-successful-delete).

---

## Prerequisites

- Python 3.6.8 or later on the machine that runs the script (stdlib only; no pip packages)
- `kubectl` on `PATH`, already logged in to the target cluster
- Permission to:
  - list Cassandra pods and services (`app.kubernetes.io/component=cassandra`)
  - read secret `casdb-secrets` (field `cassandra_superpass`)
  - `kubectl exec` into a Cassandra pod
- Network path from that pod to the Cassandra CQL port (`9042`)

The script does **not** need an interactive `cqlsh` session. It uses the same discovery as:

```bash
export namespace=rm17sdl1-ns
export podname=$(kubectl get pods -n $namespace -l app.kubernetes.io/component=cassandra -o jsonpath='{.items[0].metadata.name}')
export password=$(kubectl get secret casdb-secrets -n $namespace -o jsonpath='{.data.cassandra_superpass}' | base64 -d)
export ip=$(kubectl get svc -n $namespace -l app.kubernetes.io/component=cassandra -o jsonpath='{.items[0].metadata.name}')
kubectl exec -it $podname -n $namespace -- bash -c -l "/opt/cassandra/bin/cqlsh --username=suadmincass --password=$password $ip 9042"
```

---

## How connection works

For every command except `list`, the script:

1. Resolves the Cassandra pod, Service name, and `suadmincass` password (unless you override them).
2. Runs `cqlsh` **inside the pod**, connecting to the Service on port `9042`.
3. Prefixes every session with `CONSISTENCY LOCAL_QUORUM;` and `PAGING OFF;` (override with `--consistency QUORUM`).
4. Sends **one** CQL statement per `kubectl exec`. Several DELETEs on one stdin are **not** a Cassandra `BATCH`.
5. Kills the exec if it has not finished within `--timeout` seconds (default 120). A hung `cqlsh` no longer blocks forever.

Password is never printed. Namespace, discovered pod/host, consistency, and timeout are printed to stderr.

---

## Command overview

```text
python cassandra_alarm_purge.py [global options] <command> [command options]
```

| Command | Purpose |
| --- | --- |
| `show` | Read `activealarms`, `activefaults`, and `suppressedalarms` for one UUID. No write. |
| `backup` | Save the rows locally, including suppressed children. No delete. |
| `delete` | Backup first, then delete, then verify that zero rows remain. |
| `restore` | Re-insert rows from a backup directory (all three tables). |
| `list` | List local backups. Does not talk to the cluster. |

### Global options

| Option | Meaning |
| --- | --- |
| `-n`, `--namespace` | Kubernetes namespace. Required for cluster commands (or set env `NAMESPACE`). |
| `--context` | `kubectl` context (or env `KUBE_CONTEXT`). |
| `--pod` | Cassandra pod name. Skips pod discovery. |
| `--host` | CQL host used **inside** the pod (usually the Cassandra Service name). Skips service discovery. |
| `--password` | `suadmincass` password. Skips secret discovery. |
| `--backup-dir` | Root directory for backups. Default: `./cassandra_alarm_backups` under the current working directory. |
| `-y`, `--yes` | Skip the interactive `y/N` prompt on `delete` and `restore`. Required when stdin is not a TTY. |
| `--dry-run` | Print the CQL that would run. Do not backup, delete, or restore. |
| `--consistency` | Cassandra consistency for every SELECT / DELETE / INSERT. Default: `LOCAL_QUORUM`. Allowed: `LOCAL_QUORUM`, `QUORUM`, `LOCAL_ONE`, `ONE`, `ALL`. |
| `--timeout` | Seconds before a hung `kubectl` / `cqlsh` is killed. Default: `120`. Use `0` to wait forever (not recommended). |

---

## Typical workflow

Replace the namespace and UUID with the values from the case.

### 1. Inspect

```bash
python cassandra_alarm_purge.py -n rm17sdl1-ns show \
  --uuid 53501db7-33c5-40f7-b294-a5338cc3e640
```

Expected summary for a normal (non-synthetic) alarm:

```text
synthetic_alarm: no
activealarms: 1 row(s)
activefaults: 1 row(s)
suppressedalarms: 0 row(s)
  alarm[1] hostname=... alarmcode=45060010 sdn=...
  fault[1] hostname=... sdn=... correlationkey='...'
```

If all three counts are `0`, stop. There is nothing to delete.

For a SyntheticAlarm, `synthetic_alarm: yes` and `suppressedalarms` lists one row per child UUID. See [SyntheticAlarm](#syntheticalarm).

Optional: preview the delete statements without writing anything:

```bash
python cassandra_alarm_purge.py -n rm17sdl1-ns --dry-run delete \
  --uuid 53501db7-33c5-40f7-b294-a5338cc3e640
```

### 2. Backup only (optional)

Use this when you want a snapshot before a maintenance window, without deleting yet.

```bash
python cassandra_alarm_purge.py -n rm17sdl1-ns backup \
  --uuid 53501db7-33c5-40f7-b294-a5338cc3e640
```

`delete` also creates a backup automatically. A separate `backup` step is not required for a normal cleanup.

### 3. Delete (backup is mandatory)

```bash
python cassandra_alarm_purge.py -n rm17sdl1-ns delete \
  --uuid 53501db7-33c5-40f7-b294-a5338cc3e640
```

The tool will:

1. Select `activealarms`, `activefaults`, and `suppressedalarms`.
2. Print a summary (including SyntheticAlarm children) and the generated `DELETE` statements.
3. Ask for confirmation (`[y/N]`), unless you passed `-y`.
4. Write a timestamped backup directory and re-read it to confirm row counts match.
5. Run the deletes **one statement at a time** (parent alarm/fault plus every matching `suppressedalarms` row). This is not a `BATCH`.
6. Select again. The command fails if any row is still present in any of the three tables.
7. Print the `restore` command for that backup directory.

If a later DELETE fails after earlier ones succeeded, the tool prints `PARTIAL DELETE`, leaves Cassandra half-changed, and tells you to restore from the backup that was just written. **Do not retry delete until restore has completed.**

Non-interactive example:

```bash
python cassandra_alarm_purge.py -n rm17sdl1-ns -y delete \
  --uuid 53501db7-33c5-40f7-b294-a5338cc3e640
```

If backup verification fails, **no rows are deleted**.

### 4. Restore after a mistaken delete

```bash
python cassandra_alarm_purge.py -n rm17sdl1-ns restore \
  --from ./cassandra_alarm_backups/53501db7-33c5-40f7-b294-a5338cc3e640/20260920T071200Z
```

Use the directory printed by `delete` or `backup`. Also use it after a **partial delete** (some statements applied, a later one failed). List backups with:

```bash
python cassandra_alarm_purge.py list
```

Restore uses `INSERT INTO <table> JSON '...'` for every backed-up table, including `suppressedalarms`. That is an upsert on the primary key: a row with the same key is overwritten, not duplicated.

Backups created by the previous script version (no `suppressedalarms.jsonl`) still restore. Missing suppressed files are treated as zero rows.

Preview restore CQL:

```bash
python cassandra_alarm_purge.py -n rm17sdl1-ns --dry-run restore \
  --from ./cassandra_alarm_backups/53501db7-33c5-40f7-b294-a5338cc3e640/20260920T071200Z
```

---

## Backup layout

Default root: `./cassandra_alarm_backups`

Each operation creates:

```text
cassandra_alarm_backups/
  <alarmuuid>/
    <UTC timestamp, e.g. 20260920T071200Z>/
      manifest.json
      activealarms.jsonl
      activefaults.jsonl
      suppressedalarms.jsonl
      delete.cql
      restore.cql
```

| File | Content |
| --- | --- |
| `manifest.json` | UUID, namespace, UTC time, `synthetic_alarm` flag, row counts, generated CQL |
| `activealarms.jsonl` | One Cassandra `SELECT JSON` object per line |
| `activefaults.jsonl` | Same for `activefaults` |
| `suppressedalarms.jsonl` | Same for `suppressedalarms` (empty file if there were no children) |
| `delete.cql` | Human-readable delete script |
| `restore.cql` | Human-readable insert script |

Keep the whole directory. `restore --from` needs `manifest.json` plus the `.jsonl` files that exist.

JSON is used so text fields, maps (`attributemap`), lists (`suppressedalarmuuids`), and trailing `;` in `correlationkey` round-trip without hand-built `INSERT` quoting.

---

## SyntheticAlarm

FM aggregates several node-level faults into one parent alarm.

| Table | What is stored |
| --- | --- |
| `activealarms` | The **parent** row. `alarmuuid` = synthetic UUID. `suppressedalarmuuids` lists the children. |
| `suppressedalarms` | One row per child. `syntheticuuid` = parent UUID, `suppresseduuid` = child UUID. |
| `activefaults` | One row per **child**, keyed by `alarmuuid = suppresseduuid`. The parent synthetic UUID has **no** `activefaults` row. |

Lookup chain used by the tool:

```text
parent alarmuuid
    -> suppressedalarms.syntheticuuid = parent
         -> each suppresseduuid
              -> activefaults.alarmuuid = suppresseduuid
```

The tool treats an `activealarms` row as SyntheticAlarm when **either** is true:

1. `parameters` contains `SyntheticAlarmUUID:<this-alarmuuid>`
2. `suppressedalarmuuids` contains one or more real UUIDs (values other than `NA`)

Example:

```text
activealarms.alarmuuid              = 052bdb1b-d32d-42f9-9633-b5ce5b8834d8
activealarms.suppressedalarmuuids   = [6 child UUIDs]
suppressedalarms.syntheticuuid      = 052bdb1b-...   (parent)
suppressedalarms.suppresseduuid     = 53308bbe-...   (one child)
activefaults WHERE alarmuuid=052bdb1b-...   -> 0 rows
activefaults WHERE alarmuuid=53308bbe-...   -> 1 child fault row
```

`show` / `backup` / `delete` then:

1. Load the parent `activealarms` row.
2. Load `suppressedalarms` where `syntheticuuid` = parent (partition query by `alarmcode` plus `ALLOW FILTERING` fallback). The filter is a single UUID; on a very large table it can be slow — raise `--timeout` if the command hits the cap.
3. For every `suppresseduuid` (union with `suppressedalarmuuids` on the parent), load `activefaults` (`ALLOW FILTERING` on that one `alarmuuid`; clustering column only).

`delete` removes:

- the parent `activealarms` row
- each child `activefaults` row (`sdn` + `correlationkey` + child `alarmuuid`)
- each `suppressedalarms` row (`alarmcode` + `syntheticuuid` + `suppresseduuid`)

`restore` re-inserts all three. It does **not** create independent `activealarms` rows for the children; those faults stay suppressed.

Inspect a synthetic UUID before deleting:

```bash
python cassandra_alarm_purge.py -n rm17sdl4-ns show \
  --uuid 052bdb1b-d32d-42f9-9633-b5ce5b8834d8
```

Expected:

```text
synthetic_alarm: yes
activealarms: 1 row(s)
activefaults: 6 row(s)
suppressedalarms: 6 row(s)
  fault[1] child alarmuuid=53308bbe-... hostname=rm17sdl4-dbgateway-0-0 sdn=...
  suppressed[1] alarmcode=20040007 syntheticuuid=052bdb1b-... suppresseduuid=53308bbe-... hostname=rm17sdl4-dbgateway-0-0
  ...
```

If `synthetic_alarm: yes` but `suppressedalarms: 0`, the script warns and continues. Check whether the children were already purged.

---

## After a successful delete

Cassandra no longer has the row. Fault Manager may still have it in memory (`ActiveAlarmTable.txt` on the active `fm-processor`).

If the same `alarmuuid` reappears in Cassandra shortly after delete:

1. Confirm it is the same UUID, not a **new** raise from a live sensor.
2. If it is the old hanging alarm, clear it on MantaRay NM, or restart the active `fm-processor` so it reloads from Cassandra.
3. If you already restored from backup and then restarted FM, FM will load the restored row again.

A **new** `45060010` (or any other code) with a **new** UUID means the sensor is still failing. That is configuration, not a failed delete. Fix Group-A / preferred site order / R-DS endpoints on the current sync pod.

---

## What this tool will not do

- It will not wrap DELETE / INSERT in a Cassandra `BATCH`. Each statement is its own cqlsh session so `correlationkey` values that contain `;` are not split. A mid-run failure is a partial change — restore from backup.
- It will not `DELETE FROM activefaults WHERE alarmuuid = ?`. Cassandra rejects that because `alarmuuid` is not the partition key.
- It will not `DELETE FROM suppressedalarms WHERE syntheticuuid = ?` alone. Cassandra requires `alarmcode` (partition key) plus both clustering columns.
- It will not delete by `alarmcode`. Several hostnames can share one code; the unit of work is `alarmuuid` (the synthetic parent UUID when applicable).
- It will not send an SNMP clear or update MantaRay.
- It will not promote suppressed children back into `activealarms`.
- It will not touch `nmsclearedfaults` or PM tables.
- `list` only sees backups under `--backup-dir` on the local disk.

---

## Safety notes

- Run `show` or `--dry-run delete` before a live delete.
- Prefer one UUID per invocation. Repeat the command for each hanging replica.
- `delete` without `-y` refuses to run if stdin is not a TTY (pipes, CI).
- Default consistency is `LOCAL_QUORUM` so a SELECT cannot hide a replica that DELETE would miss. Use `--consistency QUORUM` only if R&D asks for cross-DC quorum.
- DELETE / INSERT are **not** wrapped in `BATCH`. A mid-run failure is a partial change: restore from the backup directory, then retry.
- `--timeout 120` kills a hung `kubectl exec`. Increase it for a huge `activefaults` table; do not set `0` on a production jump host unless you are watching the session.
- The CQL user is `suadmincass`. Treat the session as production data: only delete UUIDs you have inspected.
- Nokia troubleshooting guidance for stale HC / hanging alarms still applies: this script automates the documented Cassandra row removal and adds a local rollback copy.

---

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| `Pass --namespace / -n, or set env NAMESPACE` | Add `-n <ns>` or `export NAMESPACE=...`. |
| `No Cassandra pod in namespace ...` | Label `app.kubernetes.io/component=cassandra`, namespace spelling, kube context. |
| `Secret casdb-secrets has empty cassandra_superpass` | Secret name/key in this release; pass `--password` if the lab uses a different secret. |
| `cqlsh timed out after ...s` / hung kubectl | Default `--timeout 120`. Increase for a large `activefaults` ALLOW FILTERING scan, or check the Cassandra pod. |
| `PARTIAL DELETE` / `PARTIAL RESTORE` | Earlier statements already applied. Restore from the backup path in the error, then retry. Do not re-run delete on a half-changed cluster. |
| `cqlsh failed` / `Unauthorized` | Password, CQL host (Service name vs pod IP), exec permissions. |
| `Not a UUID` | Use the `alarmuuid` value, not `alarmcode`. |
| `No rows for alarmuuid=...` | Already deleted, wrong namespace, or UUID from another CNF. |
| Delete reports success but the alarm is still on NMS | FM memory / MantaRay; see [After a successful delete](#after-a-successful-delete). |
| Delete removes `activealarms` / `suppressedalarms` but `activefaults` remain | `correlationkey` contains `;`. Restore the backup from that run, then retry (one CQL statement per exec). If backslashes differ (RTDB `LSDL-1\\SDL-...` vs NTF `http:\\\\10.94...`), compare `show` with a raw cqlsh `SELECT correlationkey`; the script no longer collapses `\\` in `SELECT JSON` output. |
| `show` shows `http:\\\\\\\\...` (four slashes) vs cqlsh tabular `http:\\\\...` | cqlsh `SELECT JSON` double-escapes; current script applies **one** halving pass after `json.loads`. Re-run `show` on the latest script. |
| Restore reports fewer rows than the backup | Check `cqlsh` errors; confirm you restored into the same namespace/cluster. Retry the same `restore --from` (INSERT JSON is an upsert). |

Override discovery when the default labels do not match the lab:

```bash
python cassandra_alarm_purge.py -n rm17sdl1-ns \
  --pod <cassandra-pod> \
  --host <cassandra-service> \
  --password '<password>' \
  show --uuid 53501db7-33c5-40f7-b294-a5338cc3e640
```

---

## Quick reference

```bash
# Inspect
python cassandra_alarm_purge.py -n <ns> show --uuid <uuid>

# Preview delete CQL
python cassandra_alarm_purge.py -n <ns> --dry-run delete --uuid <uuid>

# Backup + delete (LOCAL_QUORUM, 120s timeout)
python cassandra_alarm_purge.py -n <ns> delete --uuid <uuid>

# Cross-DC quorum / longer scan
python cassandra_alarm_purge.py -n <ns> --consistency QUORUM --timeout 300 delete --uuid <uuid>

# List local backups
python cassandra_alarm_purge.py list

# Restore (also the recovery path after a partial delete)
python cassandra_alarm_purge.py -n <ns> restore --from <backup-dir>
```
