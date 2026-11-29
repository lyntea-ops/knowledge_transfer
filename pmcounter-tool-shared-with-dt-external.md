# PMCounter: collect PM counters from a Cassandra DB in Kubernetes

## Overview

PMCounter is a tool shared with a downstream team to collect PM counters directly from Cassandra inside a Kubernetes cluster. It runs as a Kubernetes Job and queries `sdltelemetrykeyspace.pmrawsensordata` through the native Python Cassandra driver instead of `kubectl exec` + `cqlsh`, which avoids the query bottleneck of the exec path. Reports and logs are written to a PVC, rotated daily into ZIP archives, and kept for a limited number of days.

The Python script and the counter definitions are injected as ConfigMaps, so changing them does not require rebuilding the image. The `*.sh` files are lifecycle helpers: `install.sh` installs everything, `delete.sh` removes everything, and `update.sh` refreshes the ConfigMaps and recreates the Job.

This is a generic runbook. Replace every value in angle brackets with the values from your own cluster.

In every step, a **Command** block shows what to type and an **Output** block shows the expected result. A **File content** block is the content of a file, not command output.

## Files in this package

| File | Purpose |
| --- | --- |
| `pmcounter.py` | Core collector. Supports `--use-driver`, `--podtype`, `--measurementid`, `--counterid`, timezone offset, and ZIP archiving. |
| `counters.txt` | Active counter definition file, injected into ConfigMap `pmcounter-config`. |
| `counters_sdl.txt` | Example definition set for SDL pod types. |
| `job.yaml` | Job `pmcounter-fast-job`; mounts both ConfigMaps and the report PVC. |
| `rbac.yaml` | ServiceAccount `pmcounter-sa`, Role and RoleBinding for the Job. |
| `pvc.yaml` | PVC `pmcounter-reports-pvc`, 1 GiB, `ReadWriteOnce`, StorageClass `block-regular`. |
| `install.sh` | Install RBAC, PVC, both ConfigMaps, and the Job. |
| `update.sh` | Refresh both ConfigMaps and recreate the Job. |
| `delete.sh` | Delete the Job, PVC, RBAC, and both ConfigMaps. |
| `README.md` | Original readme. See the version note below. |
| `pmcounter_v5.zip` | Offline copy of the package. |

> **Version note.** `README.md` references a different container image and namespace than the YAML files and scripts in this package. Treat the YAML files and scripts as authoritative. The verification output in steps 6–8 was captured in another environment, so the pod name and namespace there are illustrative only.

## Prerequisites

### 1. Cluster and namespace

- `kubectl` installed on the jump host, configured with the correct context, and able to reach the API server.
- The target namespace must exist. **All YAML files and all three scripts hardcode one namespace**; edit them together before using the tool in another namespace. In particular, `job.yaml` passes the namespace twice: in `metadata.namespace` and in the `--namespace` argument.
- The target pod must be running: the collector needs Cassandra pod discovery and a reachable Cassandra service.

### 2. Permissions for the Job's ServiceAccount

`rbac.yaml` grants ServiceAccount `pmcounter-sa` the following in the target namespace:

| Resource | Verbs | Why |
| --- | --- | --- |
| `pods`, `services` | `get`, `list` | Discover the Cassandra address via label `app.kubernetes.io/component=cassandra`. |
| `pods/exec` | `create` | Required by the opsUtility topology query in modes that use it. |
| `secrets` | `get`, `list` | Read the Cassandra password. |

The secret `<cassandra-secret>` with key `<password-key>` must exist in the namespace. Alternatively set `PMCOUNTER_HOST` and `PMCOUNTER_PASSWORD` on the Job (or pass `--host` / `--password`), which skips repeated `kubectl` discovery.

With `--use-driver`, the image must include `cassandra-driver`; discovery runs once per namespace at Job start and the driver session is shared for the Job lifetime.

### 3. Image and registry

- `job.yaml` uses image `<registry>/<image>:<tag>` with `imagePullPolicy: IfNotPresent`.
- `imagePullSecrets` references `regcred`; that secret must exist in the namespace and be valid for the registry.
- To move the image to an air-gapped system: `podman save -o pmcounter.tar <image>` on the source host, then `ctr -n k8s.io images import pmcounter.tar` on the target node.

### 4. Storage

- StorageClass `<storage-class>` must exist, and the namespace must allow a 1 GiB `ReadWriteOnce` PVC.
- Report output goes to `/reports` on `pmcounter-reports-pvc`. Daily ZIP archives go to `/reports/archive/`; archives older than `--retention-days 7` are deleted automatically.

### 5. Configuration and validation

- `job.yaml` mounts `pmcounter-script` over `/app/pmcounter.py`. **Rebuilding the image alone does not update the running script**; the ConfigMap must be refreshed and the Job recreated.
- After deployment, `python3 /app/pmcounter.py -h` inside the container must list `--podtype` and `--measurementid`.
- Periodic logs should show `[periodic] expand: ...` and child commands containing `--pod` + `--counterid` only, not `--podtype` / `--measurementid`.
- Current Job arguments: `--period 60`, `--workers 40`, `--use-driver`, `--log-dir /reports`, `--retention-days 7`, `--topology-max-age 600`, `--tz-offset 2`. Cassandra is queried in UTC; filenames and XML timestamps are shifted by the timezone offset.

### 6. Change control

`delete.sh` deletes the PVC as well as the Job, which **removes the stored reports and logs**. Confirm backup requirements before running it. For a counter or code change, use `update.sh` instead.

## Environment

| Item | Value |
| --- | --- |
| Namespace in YAML and scripts | `<namespace>` |
| Job | `pmcounter-fast-job` |
| ServiceAccount | `pmcounter-sa` |
| Image | `<registry>/<image>:<tag>` |
| Image pull secret | `regcred` |
| PVC / StorageClass | `pmcounter-reports-pvc` / `<storage-class>` |
| ConfigMaps | `pmcounter-config`, `pmcounter-script` |

## Procedure

### 1. Inspect the package files

**Command**

```bash
ls -rlt *.yaml
ls -rlt *.txt
ls -rlt *.py
ls -rlt *.sh
```

**Output**

```text
-rw------- 1 user users 1484 Oct 23 10:42 job.yaml
-rw------- 1 user users  227 Oct 23 10:42 pvc.yaml
-rw------- 1 user users  844 Oct 23 10:42 rbac.yaml

-rw------- 1 user users 949 Oct 23 10:42 counters.txt

-rw------- 1 user users 132133 Oct 23 10:42 pmcounter.py

-rw------- 1 user users 305 Oct 23 10:42 update.sh
-rw------- 1 user users 178 Oct 23 10:42 delete.sh
-rw------- 1 user users 331 Oct 23 10:42 install.sh
```

### 2. Install with `install.sh`

Installs RBAC, PVC, both ConfigMaps, and the Job.

**Command**

```bash
cat install.sh
```

**File content**

```bash
kubectl apply -f rbac.yaml
kubectl apply -f pvc.yaml
kubectl create configmap pmcounter-config --from-file=counters.txt -n <namespace> --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap pmcounter-script --from-file=pmcounter.py -n <namespace> --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f job.yaml
```

The `--dry-run=client -o yaml | kubectl apply -f -` pattern makes the ConfigMap commands idempotent: they create the ConfigMap if absent and update it if present.

### 3. Update with `update.sh`

Refreshes both ConfigMaps, then deletes and recreates the Job. Use this after editing `counters.txt` or `pmcounter.py`; the Job restart is what makes the new ConfigMap data effective.

**Command**

```bash
cat update.sh
```

**File content**

```bash
kubectl create configmap pmcounter-config --from-file=counters.txt -n <namespace> --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap pmcounter-script --from-file=pmcounter.py -n <namespace> --dry-run=client -o yaml | kubectl apply -f -
kubectl delete -f job.yaml
kubectl apply -f job.yaml
```

### 4. Delete with `delete.sh`

Removes the Job, PVC, RBAC, and both ConfigMaps. The PVC deletion removes stored reports and logs.

**Command**

```bash
cat delete.sh
```

**File content**

```bash
kubectl delete -f job.yaml
kubectl delete -f pvc.yaml
kubectl delete -f rbac.yaml
kubectl delete cm pmcounter-config -n <namespace>
kubectl delete cm pmcounter-script -n <namespace>
```

### 5. Counter definition file

Each non-comment line in `counters.txt` is a set of `pmcounter.py` flags. Do not include `--start` or `--end`; periodic mode adds them.

Shortcuts are expanded at the start of every cycle:

- `--podtype <token>` clones the line for every topology pod whose name contains `-<token>-`, for example `dbaccess` or `ntf`.
- `--measurementid <measInfoId>` clones the line for every `counterid` in `counters.json` with that measurement, for example `BasicResourceUtilization` expands to `PercentCPUUsage` and `PercentUsedMemory`.
- `--counterid <name>` resolves `motype` and `sensorid` from `counters.json`.
- `--pod <name>` resolves the SDN from the topology cache.

Constraints: do not combine `--measurementid` with `--counterid` on one line, and do not combine `--podtype` with `--pod` or `--sdn` on one line.

The active file is a single SDLA line:

**File content (`counters.txt`)**

```text
--namespace <namespace> --cnftype SDLA --pod <pod-name> --counterid CPU.Used
```

An SDL example set, using pod-type and measurement shortcuts, is in `counters_sdl.txt`:

**File content (`counters_sdl.txt`, first lines)**

```text
# --- Access/LDAPOperationStatistics on all dbaccess pods
--namespace <namespace> --cnftype SDL --podtype dbaccess --measurementid LDAPOperationStatistics
# --- Access/LDAPErrorStatistics on all dbaccess pods
--namespace <namespace> --cnftype SDL --podtype dbaccess --measurementid LDAPErrorStatistics
# --- Access/BasicResourceUtilization on all dbaccess pods
--namespace <namespace> --cnftype SDL --podtype dbaccess --measurementid BasicResourceUtilization
# --- Access/LoadManagementStatistics on all dbaccess pods
--namespace <namespace> --cnftype SDL --podtype dbaccess --measurementid LoadManagementStatistics
```

### 6. Check the Job pod

The Job generates a pod name with a random suffix. Filter by the Job name prefix.

**Command**

```bash
kubectl get pods -n <namespace> | grep pmc
```

**Output**

```text
pmcounter-fast-job-<suffix>    1/1     Running   0               4d13h
```

### 7. Check the report files

Reports are XML files written once per collection period.

**Command**

```bash
kubectl exec -t <job-pod> -n <namespace> -c pmcounter -- ls -lrt /reports/xml/ | tail -n 5
```

**Output**

```text
-rw-r--r-- 1 root root 5321 Nov 24 09:17 C2026-11-24T10:16:00+0100-2026-11-24T10:17:00+0100.xml
-rw-r--r-- 1 root root 5321 Nov 24 09:18 C2026-11-24T10:17:00+0100-2026-11-24T10:18:00+0100.xml
-rw-r--r-- 1 root root 5321 Nov 24 09:19 C2026-11-24T10:18:00+0100-2026-11-24T10:19:00+0100.xml
-rw-r--r-- 1 root root 5321 Nov 24 09:20 C2026-11-24T10:19:00+0100-2026-11-24T10:20:00+0100.xml
-rw-r--r-- 1 root root 5321 Nov 24 09:21 C2026-11-24T10:20:00+0100-2026-11-24T10:21:00+0100.xml
```

### 8. Check the log files

The `-c pmcounter` flag is required when a debug container has been attached to the pod; without it, `kubectl exec` may pick the ephemeral container instead.

**Command**

```bash
kubectl exec -t <job-pod> -n <namespace> -c pmcounter -- ls -lrt /reports/logs/ | tail -n 5
```

**Output**

```text
Defaulted container "pmcounter" out of: pmcounter, <debug-container-name> (ephem)
-rw-r--r-- 1 root root 125709 Nov 24 09:18 C2026-11-24T10:17:00+0100-2026-11-24T10:18:00+0100.log
-rw-r--r-- 1 root root 125709 Nov 24 09:19 C2026-11-24T10:18:00+0100-2026-11-24T10:19:00+0100.log
-rw-r--r-- 1 root root 125709 Nov 24 09:20 C2026-11-24T10:19:00+0100-2026-11-24T10:20:00+0100.log
-rw-r--r-- 1 root root 125709 Nov 24 09:21 C2026-11-24T10:20:00+0100-2026-11-24T10:21:00+0100.log
-rw-r--r-- 1 root root 125709 Nov 24 09:22 C2026-11-24T10:21:00+0100-2026-11-24T10:22:00+0100.log
```

## Notes

- The `Defaulted container` message in step 8 shows that an ephemeral debug container was still attached to the pod. It is harmless here because `-c pmcounter` was specified, but it is a reminder to clean up debug sessions.
- Logs are written under `/reports/logs/`, XML reports under `/reports/xml/`, and daily ZIP archives under `/reports/archive/`.
- To follow live collection output: `kubectl logs -f <job-pod> -n <namespace>`.
- The topology cache lives at `~/.cache/pmcounter/<namespace>[_<cnftype>]_topology.json` with a 24-hour TTL; `--refresh-topology` forces a re-fetch.
- Use `pmcounter.py --dry-run` to print the generated CQL without contacting the cluster when validating a new counter definition.
