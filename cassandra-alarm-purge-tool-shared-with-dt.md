# Tool shared with the project team to delete stale alarms in Cassandra

## Background

Stale alarms are caused by preserving the Cassandra PVC during instantiation. Alarm rows written by the previous instance survive in the active alarm tables, so Fault Manager and NMS keep showing alarms whose source pod no longer exists.

The cleanup targets **three tables in one keyspace** — `sdltelemetrykeyspace.activealarms`, `sdltelemetrykeyspace.activefaults`, and `sdltelemetrykeyspace.suppressedalarms`. The CQL endpoint is the Cassandra Service, and Cassandra replicates each write to its own replicas, so one delete per alarm UUID is sufficient; there is no need to run the tool once per pod.

| Table | Primary key | Delete granularity |
| --- | --- | --- |
| `activealarms` | `alarmuuid` | One parent alarm UUID at a time. |
| `activefaults` | `((sdn, correlationkey), alarmuuid)` | For a SyntheticAlarm, one row per **child** `suppresseduuid`, not the parent. |
| `suppressedalarms` | `(alarmcode, syntheticuuid, suppresseduuid)` | One row per child. |

### Why this script is needed

Where **NetAct** is deployed, stale alarms can be cleared through SNMP — clearing the alarm from the management side is the normal path, and no direct Cassandra edit is required. **This customer has no NetAct**, so there is no SNMP clear path available for alarms left behind in Cassandra after instantiation. The script fills that gap by removing the residual rows directly from the three tables.

The tool does not send an SNMP clear or update MantaRay by itself. After a Cassandra delete, the alarm may still be displayed until the active `fm-processor` is restarted.

The tool performs a verified backup-then-delete for one `alarmuuid` at a time and can restore the rows from the local backup. It never requires you to type `sdn`, `correlationkey`, or the suppressed primary key.

## Two scenarios — read this first

The procedure depends on where you are. Do **not** mix them up.

| Scenario | What is true | What you do |
| --- | --- | --- |
| **Customer site** (the main procedure below) | Stale alarms are **already present** in the three tables. The source pod is gone because instantiation replaced it. | Identify the stale UUIDs, then delete them. The tool backs up automatically during delete; if you deleted the wrong alarm, restore from that backup. |
| **Lab validation** (recorded in the appendix) | The lab has **no stale alarms at all**. One is manufactured only to prove the tool works. | Stop the RTDB manager to raise a live alarm, back it up, edit the pod name in the backup, restore it back to simulate a stale alarm, then delete it. This is a test, not a site step. |

The lab exercise verified **both** functions of the tool — `restore` and `delete`. At the customer site you normally run only `delete`; `restore` stays as the rollback path.

## Useful files

| File | Purpose |
| --- | --- |
| `cassandra_alarm_purge.py` | The tool. Commands: `show`, `backup`, `delete`, `restore`, `list`. |
| `cassandra_alarm_purge.md` | Full user manual with all options and troubleshooting. |
| `cassandra_alarm_backups/` | Local backup directories created by `backup` and `delete`. Keep them for rollback. |
| `Note3_syntheticalarm.txt` | Lab validation record: how a stale alarm was simulated and how delete/restore were verified. |
| `cassandra_alarm_purge_v4.zip` | Offline copy of this package. |

## Prerequisites

### 1. Environment

- Python 3.6.8 or later on the jump host.
- `kubectl` on `PATH`, logged in to the target cluster, with a context that can reach the Cassandra namespace.
- Network path from the Cassandra pod to CQL port `9042`.
- The keyspace is `sdltelemetrykeyspace`. In the captured example the Cassandra pod is `rm17sdl4-ccas-apache-0` and the CQL host is the Service `rm17sdl4-ccas-apache`.

### 2. Permissions

The operator needs permission to:

- list Cassandra pods and services with label `app.kubernetes.io/component=cassandra`
- read Secret `casdb-secrets`, field `cassandra_superpass`
- `kubectl exec` into a Cassandra pod

The script runs `cqlsh` inside the pod; it does not need an interactive local `cqlsh` session. The CQL user is `suadmincass`. If discovery does not match your environment, override with `--pod`, `--host`, and `--password`.

### 3. Before you start (customer site)

- **Confirm the alarm is stale, not live.** A stale alarm points at a source pod that no longer exists after instantiation. A **new** UUID with the same alarm code means the sensor is still raising the alarm — that is a live fault, not a database cleanup, and must not be deleted.
- Check whether the reported source node / endpoint is still present in the cluster. If it is, stop and investigate before deleting.
- Obtain the usual change approval. `delete` writes a local backup before it removes rows, but the delete itself affects production data.
- Prefer one UUID per invocation. Repeat for each stale alarm.
- You do **not** need to stop the RTDB manager at the site: the source of a stale alarm is already gone. Stopping a service is only part of the lab simulation described in the appendix.

## On-site procedure

Replace `<stale-alarm-uuid>` and `<child-uuid>` with the real UUIDs of the stale alarm you confirmed above. SyntheticAlarm example values are used in the lab appendix.

### 1. Identify the stale alarm

Search the Active Alarm Table on the active `fm-processor` for the alarm code, then check the three tables for the same UUID.

**Command**

```bash
grep <alarm-code> /opt/nokia/sdl-faultManager/live/ActiveAlarmTable.txt
```

**Output (key fields)**

```text
...|<stale-alarm-uuid>|...|<alarm-code>|MAJOR|6|
LocalEndpoint:<endpoint>;RemoteEndpoint:<source-pod>;
SyntheticAlarmUUID:<stale-alarm-uuid>;|...
```

The `SyntheticAlarmUUID` parameter equal to the parent `alarmuuid` confirms a synthetic parent alarm. Check that `RemoteEndpoint` / `hostname` refers to a pod that no longer exists — this is the stale evidence.

**Command**

```text
select * from activealarms where alarmuuid='<stale-alarm-uuid>' allow filtering;
select * from suppressedalarms where syntheticuuid='<stale-alarm-uuid>' allow filtering;
select * from activefaults where alarmuuid='<child-uuid>' allow filtering;
```

**Output**

```text
(1 rows)     -- activealarms, parent
(6 rows)     -- suppressedalarms, six children in this example
(1 rows)     -- activefaults, per child
```

### 2. Preview the delete

**Command**

```bash
python3 cassandra_alarm_purge.py -n rm17sdl4-ns --dry-run delete \
  --uuid <stale-alarm-uuid>
```

This prints the generated CQL without writing anything. Check the printed `synthetic_alarm` flag and confirm that the parent, every child fault, and every suppressed row are included before continuing.

### 3. Delete, with automatic backup

**Command**

```bash
python3 cassandra_alarm_purge.py -n rm17sdl4-ns delete \
  --uuid <stale-alarm-uuid>
```

**Output (summary)**

```text
Namespace : rm17sdl4-ns
Pod       : rm17sdl4-ccas-apache-0
CQL host  : rm17sdl4-ccas-apache
synthetic_alarm: yes
activealarms: 1 row(s)
activefaults: 6 row(s)
suppressedalarms: 6 row(s)
Backup then DELETE 13 row(s) for <stale-alarm-uuid>? [y/N]: y
Backup written to ./cassandra_alarm_backups/<stale-alarm-uuid>/<utc-timestamp>
Delete verified: 0 rows remain in activealarms, activefaults, and suppressedalarms.
Restore with: python3 cassandra_alarm_purge.py -n rm17sdl4-ns restore --from ./cassandra_alarm_backups/<stale-alarm-uuid>/<utc-timestamp>
```

The tool backs up first, verifies the backup, deletes one statement at a time, then re-reads all three tables. A nonzero remaining row count makes the command fail. Keep the printed restore path — it is your rollback point.

### 4. Verify in cqlsh

**Command**

```text
select * from activealarms where alarmuuid='<stale-alarm-uuid>' allow filtering;
select * from suppressedalarms where syntheticuuid='<stale-alarm-uuid>' allow filtering;
select * from activefaults where alarmuuid='<child-uuid>' allow filtering;
```

**Output**

```text
(0 rows)     -- activealarms
(0 rows)     -- suppressedalarms
(0 rows)     -- activefaults, each child
```

### 5. Check the Active Alarm Table / NMS

**Command**

```bash
grep <alarm-code> /opt/nokia/sdl-faultManager/live/ActiveAlarmTable.txt
```

An empty result means the alarm is gone from the Active Alarm Table. Cassandra cleanup alone does not always clear NMS: if the alarm is still displayed, restart the active `fm-processor` so it reloads from Cassandra. The same alarm code with a **new** UUID is a live fault, not a leftover of this operation.

### 6. Rollback if the delete was a mistake or was partial

This is the site fallback for a wrong delete. Use the backup path printed in step 3, or find it with `python3 cassandra_alarm_purge.py list`.

**Command**

```bash
python3 cassandra_alarm_purge.py -n rm17sdl4-ns restore \
  --from ./cassandra_alarm_backups/<stale-alarm-uuid>/<utc-timestamp>
```

**Output (summary)**

```text
Restore 13 row(s) for <stale-alarm-uuid>? [y/N]: y
After restore:
synthetic_alarm: yes
activealarms: 1 row(s)
activefaults: 6 row(s)
suppressedalarms: 6 row(s)
Restore verified.
```

A partial delete must be restored before retrying; do not run `delete` again on a half-changed cluster.

## Plain (non-synthetic) alarm — what changes

The worked example above is a SyntheticAlarm with six children. A plain alarm goes through the same commands, but the tool detects it automatically and touches fewer rows. The user manual documents this case (`synthetic_alarm: no`); none of the captured operation notes contain a plain alarm.

| Item | SyntheticAlarm | Plain alarm |
| --- | --- | --- |
| `synthetic_alarm` flag in `show` / `backup` / `delete` | `yes` | `no` |
| `activealarms` row | 1 parent, UUID = parent | 1 row, UUID = the alarm UUID |
| `suppressedalarms` rows | One per child | **0 rows** |
| `activefaults` rows | One per child `suppresseduuid` | **1 row**, keyed by the alarm UUID itself |
| Rows backed up and deleted in the example | 13 (1 + 6 + 6) | 2 (1 + 1 + 0) |
| UUID used to query `activefaults` | Each child UUID | The same `<stale-alarm-uuid>` |

In practice:

- Step 1: the Active Alarm Table entry has no `SyntheticAlarmUUID` parameter and `suppressedalarmuuids` is empty. Query `activefaults` with `alarmuuid='<stale-alarm-uuid>'` instead of a child UUID. Expect 1 row in `activealarms`, 1 row in `activefaults`, 0 rows in `suppressedalarms`.
- Steps 2–3: commands are unchanged. The `--dry-run` output shows `synthetic_alarm: no` and two DELETE statements. The backup path and rollback logic are the same.
- Step 4: verify with the same alarm UUID in both `activealarms` and `activefaults`; there is no `suppressedalarms` query to run.
- Steps 5–6: unchanged.

If all three counts in `show` are 0, stop — there is nothing to delete.

## Lab validation record (how the tool was verified — not a site step)

The lab had **no stale alarms**. A stale alarm was manufactured only to test that both `delete` and `restore` work. The captured case is `Note3_syntheticalarm.txt`, alarm `4d2eee3a-037a-479b-8435-b6119af61ed6`, a SyntheticAlarm with six children; the lab used package v2 but the commands are identical.

1. **Stop the RTDB manager on the source node** to force a real alarm to be raised.

   **Command**

   ```bash
   supervisorctl stop nokia-sdl-realtimedatabase-manager
   ```

   **Output**

   ```text
   nokia-sdl-realtimedatabase-manager: stopped
   ```

2. **Confirm the alarm rows exist** in `activealarms`, `activefaults`, and `suppressedalarms` (1 + 6 + 6 rows).

3. **Back up the alarm** with the tool.

   **Command**

   ```bash
   python3 cassandra_alarm_purge.py -n rm17sdl4-ns backup \
     --uuid 4d2eee3a-037a-479b-8435-b6119af61ed6
   ```

   **Output**

   ```text
   Backup written to ./cassandra_alarm_backups/4d2eee3a-037a-479b-8435-b6119af61ed6/20260922T035233Z
   ```

4. **Restore the service**, which clears the live alarm from the tables.

   **Command**

   ```bash
   supervisorctl start nokia-sdl-realtimedatabase-manager
   ```

   **Output**

   ```text
   nokia-sdl-realtimedatabase-manager: started
   ```

5. **Edit the backup**: change the pod / hostname fields in the backed-up rows to a pod name that no longer exists. Restoring this edited backup is what turns a live alarm into a simulated stale alarm.

6. **Restore the edited backup** into Cassandra.

   **Command**

   ```bash
   python3 cassandra_alarm_purge.py -n rm17sdl4-ns restore \
     --from ./cassandra_alarm_backups/4d2eee3a-037a-479b-8435-b6119af61ed6/20260922T035233Z
   ```

   **Output (summary)**

   ```text
   Restore 13 row(s) for 4d2eee3a-037a-479b-8435-b6119af61ed6? [y/N]: y
   After restore:
   activealarms: 1 row(s)
   activefaults: 6 row(s)
   suppressedalarms: 6 row(s)
   Restore verified.
   ```

7. **Compare the rows before and after restore** — the three tables match, so `restore` is proven to work.

8. **Delete the simulated stale alarm** with the real (non dry-run) command.

   **Command**

   ```bash
   python3 cassandra_alarm_purge.py -n rm17sdl4-ns delete \
     --uuid 4d2eee3a-037a-479b-8435-b6119af61ed6
   ```

9. **Verify zero rows remain** in all three tables — `delete` is proven to work.

This sequence is what supports the site procedure: `restore` is a working rollback path, and `delete` removes all rows of one alarm.

## Notes

- SyntheticAlarm lookup chain: parent `activealarms.alarmuuid` → `suppressedalarms.syntheticuuid` → each `suppresseduuid` → `activefaults.alarmuuid`.
- The tool treats an alarm as synthetic when `parameters` contains `SyntheticAlarmUUID:<uuid>` or `suppressedalarmuuids` contains real UUIDs.
- DELETE / INSERT are **not** in a Cassandra `BATCH`. Each statement is its own `cqlsh` exec, which avoids splitting `correlationkey` values that contain `;`. A mid-run failure therefore leaves a partial change — restore first, then retry.
- Default consistency is `LOCAL_QUORUM`. Use `--consistency QUORUM` only when cross-DC quorum is explicitly requested. `--timeout` defaults to 120 seconds; increase it if the `activefaults` scan is slow.
- The tool does not send an SNMP clear, update MantaRay, promote suppressed children, or touch `nmsclearedfaults` and PM tables.
