# How to enable a debug pod to apply delay and collect a pcap

## Overview

Attach an ephemeral debug container to a running pod, capture traffic with `tcpdump`, inject controlled egress delay and packet loss with `tc netem`, then verify the result with `ping`. The debug container runs as root with elevated capabilities so that packet capture and traffic shaping work inside the pod network namespace.

In every step, a **Command** block shows what to type and an **Output** block shows the expected result. The `json` block in step 2 is file content, not command output.

## Prerequisites

### 1. Cluster and client versions

- Kubernetes **v1.25 or later**. Ephemeral containers reached GA in v1.25; older clusters may require a feature gate and are not covered here.
- `kubectl` within one minor version of the API server, with support for `--profile` and `--custom`.
- The target pod must already be **scheduled and Running**. Ephemeral containers are not supported on static pods and cannot be added to a pod that is terminating.

### 2. RBAC for the debug user

Adding an ephemeral container writes to the `pods/ephemeralcontainers` subresource, **not** to `pod.spec`. The default `admin` and `edit` ClusterRoles deliberately do not include this subresource, and having `patch` on plain `pods` is not sufficient. Grant `patch` and `update` explicitly.

`pods/attach` is needed by the interactive `-it` session used in this runbook; `get` on `pods` is needed to resolve the target.

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: pod-debug
  namespace: sdlentf11
rules:
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["get"]
  - apiGroups: [""]
    resources: ["pods/ephemeralcontainers"]
    verbs: ["patch", "update"]
  - apiGroups: [""]
    resources: ["pods/attach"]
    verbs: ["create", "get"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: pod-debug
  namespace: sdlentf11
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: pod-debug
subjects:
  - kind: User
    name: z2445493
    apiGroup: rbac.authorization.k8s.io
```

An alternative for cluster-wide access is an aggregated ClusterRole. The `aggregate-to-edit` label is enough because `edit` itself aggregates into `admin`:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: aggregate-ephemeralcontainers-edit
  labels:
    rbac.authorization.k8s.io/aggregate-to-edit: "true"
rules:
  - apiGroups: [""]
    resources: ["pods/ephemeralcontainers"]
    verbs: ["patch", "update"]
```

Verify before starting:

```bash
kubectl auth can-i patch pods/ephemeralcontainers -n sdlentf11
kubectl auth can-i create pods/attach -n sdlentf11
```

If permission is missing, `kubectl debug` fails with:

```text
Error from server (Forbidden): pods "example" is forbidden: User "alice" cannot patch resource "pods/ephemeralcontainers" in API group "" in the namespace "example-ns"
```

### 3. Pod Security and admission policies

Ephemeral containers are evaluated against the same Pod Security Standards as regular containers. This runbook uses `privileged: true`, `runAsUser: 0`, `allowPrivilegeEscalation: true`, and the capabilities `NET_ADMIN`, `NET_RAW`, `SYS_ADMIN`, `SYS_PTRACE`. Therefore:

- The namespace must be in the **privileged** Pod Security Admission mode, or explicitly exempted. Under `baseline` or `restricted` the request is rejected; `--profile=baseline` or `--profile=restricted` would pass but `tcpdump` and `tc` would not work.
- Any admission webhook (Kyverno, Gatekeeper, or equivalent) must be updated to inspect `spec.ephemeralContainers` and to intercept `pods/ephemeralcontainers`. Many policies only evaluate `spec.containers` and silently miss ephemeral containers.
- On OpenShift, the user needs an SCC equivalent to `privileged`; `restricted-v2` rejects `SYS_PTRACE`.
- The `--custom` file sets `runAsNonRoot: false` and `runAsUser: 0` deliberately: when the whole target pod runs as non-root, some capabilities granted by a debug profile may not take effect.

### 4. Image, tools, and network access

- The node must be able to pull `docker.io/nicolaka/netshoot` at the pinned digest. For a private registry, configure `imagePullSecrets` or a mirror.
- The image must contain `tcpdump`, `iproute2` (`tc`), `net-tools` (`netstat`, `ifconfig`), `ping`, and `tar`. `tar` is required by `kubectl cp`.
- The jump host needs `kubectl` installed, a kubeconfig with the target context, reachability to the API server, and local write permission for the pcap file.
- The pod must have existing connections to Cassandra on port `9042`; the capture filter in step 4 depends on it.
- NetworkPolicy egress rules apply to the debug container as well. If the pod cannot reach the target IP, verify policy before blaming the application.

### 5. Change control

A privileged ephemeral container inherits the target pod's service account, network namespace, and volume mounts. Treat this as break-glass access: obtain the usual change approval, keep the test window short, and always run step 10 to remove the qdisc.

## Environment

| Item | Value |
| --- | --- |
| Context | `ndl-3.tst.bmbg10` |
| Namespace | `sdlentf11` |
| Target pod | `pmcounter-fast-job-dg676` |
| Debug container | `debugger-whscv` (generated automatically) |
| Debug image | `docker.io/nicolaka/netshoot@sha256:b09d9b21381f47a79b3cbcb30da25266dc17186ea00ae65e99fdc51396f48e70` |
| Shaped destination | `172.30.1.34/32` |

> The container name is generated by `kubectl` at runtime. Use the name printed in step 3 in later commands.

## Procedure

### 1. Switch the context

**Command**

```bash
kubectl config use-context ndl-3.tst.bmbg10
```

**Output**

```text
Switched to context "ndl-3.tst.bmbg10".
```

### 2. Prepare the settings file `custom.json`

`--profile=sysadmin` grants a privileged, all-capabilities container, but it does not override a non-root `runAsUser` inherited from the target pod. The custom file sets the security context explicitly.

**Command**

```bash
vi custom.json
```

**File content**

```json
{
  "securityContext": {
    "runAsNonRoot": false,
    "runAsUser": 0,
    "privileged": true,
    "allowPrivilegeEscalation": true,
    "capabilities": {
      "add": ["SYS_PTRACE", "SYS_ADMIN", "NET_ADMIN", "NET_RAW"]
    }
  }
}
```

### 3. Create the debug container and log in

**Command**

```bash
kubectl debug pmcounter-fast-job-dg676 -n sdlentf11 \
  --image=docker.io/nicolaka/netshoot@sha256:b09d9b21381f47a79b3cbcb30da25266dc17186ea00ae65e99fdc51396f48e70 \
  --profile=sysadmin --custom=./custom.json -it -- sh
```

**Output**

```text
Defaulting debug container name to debugger-whscv.

If you don't see a command prompt, try pressing enter.
```

Confirm that the session is root and check the pod network state.

**Command (inside the debug container)**

```bash
id
netstat -ant
ifconfig
```

**Output**

```text
uid=0(root) gid=0(root) groups=0(root),1(bin),2(daemon),3(sys),4(adm),6(disk),10(wheel),11(floppy),20(dialout),26(tape),27(video)

Active Internet connections (servers and established)
Proto Recv-Q Send-Q Local Address           Foreign Address         State
tcp        0      0 172.30.2.11:60842       172.30.1.34:9042        ESTABLISHED
tcp        0      0 172.30.2.11:53024       172.30.1.124:9042       ESTABLISHED
tcp        0      0 172.30.2.11:54438       172.30.0.214:9042       ESTABLISHED
tcp        0      0 172.30.2.11:53016       172.30.1.124:9042       ESTABLISHED

eth0      Link encap:Ethernet  HWaddr 32:74:C9:B9:18:3D
          inet addr:172.30.2.11  Bcast:0.0.0.0  Mask:255.255.255.255
          inet6 addr: fe80::3074:c9ff:feb9:183d/64 Scope:Link
          inet6 addr: 2a01:598:7e0:f6::20b/128 Scope:Global
          UP BROADCAST RUNNING MULTICAST  MTU:1500  Metric:1
          RX packets:593477 errors:0 dropped:12394 overruns:0 frame:0
          TX packets:757810 errors:0 dropped:0 overruns:0 carrier:0
          collisions:0 txqueuelen:1000
          RX bytes:261965817 (249.8 MiB)  TX bytes:234227920 (223.3 MiB)

lo        Link encap:Local Loopback
          inet addr:127.0.0.1  Mask:255.0.0.0
          inet6 addr: ::1/128 Scope:Host
          UP LOOPBACK RUNNING  MTU:65536  Metric:1
          RX packets:0 errors:0 dropped:0 overruns:0 frame:0
          TX packets:0 errors:0 dropped:0 overruns:0 carrier:0
          collisions:0 txqueuelen:1000
          RX bytes:0 (0.0 B)  TX bytes:0 (0.0 B)
```

### 4. Capture packets with `tcpdump`

Press `Ctrl+C` to stop the capture when enough packets are collected.

**Command**

```bash
tcpdump -i eth0 port 9042 -w /tmp/cassandra.pcap
```

**Output**

```text
tcpdump: listening on eth0, link-type EN10MB (Ethernet), snapshot length 262144 bytes
^C564 packets captured
564 packets received by filter
0 packets dropped by kernel
```

### 5. Copy the pcap out of the container

Run this on the jump host, not inside the container. The `tar` warning about the leading `/` is expected.

**Command**

```bash
kubectl cp -c debugger-whscv pmcounter-fast-job-dg676:/tmp/cassandra.pcap ./cassandra.pcap -n sdlentf11
ls -lrt ./cassandra.pcap
```

**Output**

```text
tar: removing leading '/' from member names
-rw-r--r-- 1 z2445493 domain users 153906 Nov 24 04:49 ./cassandra.pcap
```

### 6. Check the baseline RTT

Run before applying any impairment.

**Command**

```bash
ping 172.30.1.34
ping 172.30.1.124
ping 172.30.0.214
```

**Output**

```text
--- 172.30.1.34 ping statistics ---
6 packets transmitted, 6 received, 0% packet loss, time 5105ms
rtt min/avg/max/mdev = 0.239/0.285/0.372/0.044 ms

--- 172.30.1.124 ping statistics ---
5 packets transmitted, 5 received, 0% packet loss, time 4098ms
rtt min/avg/max/mdev = 0.240/0.290/0.343/0.043 ms

--- 172.30.0.214 ping statistics ---
6 packets transmitted, 6 received, 0% packet loss, time 5130ms
rtt min/avg/max/mdev = 0.228/0.288/0.373/0.050 ms
```

| Target | min / avg / max (ms) | Loss |
| --- | --- | --- |
| `172.30.1.34` | 0.239 / 0.285 / 0.372 | 0% |
| `172.30.1.124` | 0.240 / 0.290 / 0.343 | 0% |
| `172.30.0.214` | 0.228 / 0.288 / 0.373 | 0% |

### 7. Check the current qdisc configuration

**Command**

```bash
tc qdisc show dev eth0
```

**Output**

```text
qdisc noqueue 0: root refcnt 2
```

### 8. Set egress delay and packet loss on `eth0`

The `u32` filter limits the impairment to one destination. Other destinations are not affected.

**Command**

```bash
TARGET_IP=172.30.1.34/32
tc qdisc add dev eth0 root handle 1: prio
tc qdisc add dev eth0 parent 1:3 handle 30: netem limit 10000 delay 500ms 10ms loss 3%
tc filter add dev eth0 protocol ip parent 1: prio 1 u32 match ip dst $TARGET_IP flowid 1:3
tc qdisc show dev eth0
```

**Output**

```text
qdisc prio 1: root refcnt 65 bands 3 priomap 1 2 2 2 1 2 0 0 1 1 1 1 1 1 1 1
qdisc netem 30: parent 1:3 limit 10000 delay 500ms  10ms loss 3% seed 5494001399739793801
```

### 9. Verify the delay

The shaped destination should show roughly 500 ms RTT, while other destinations stay below 1 ms.

**Command**

```bash
ping 172.30.1.34
ping 172.30.1.124
```

**Output**

```text
--- 172.30.1.34 ping statistics ---
6 packets transmitted, 6 received, 0% packet loss, time 5005ms
rtt min/avg/max/mdev = 498.824/501.739/507.392/3.058 ms

--- 172.30.1.124 ping statistics ---
5 packets transmitted, 5 received, 0% packet loss, time 4094ms
rtt min/avg/max/mdev = 0.229/0.280/0.383/0.053 ms

--- 172.30.1.124 ping statistics ---
4 packets transmitted, 4 received, 0% packet loss, time 3106ms
rtt min/avg/max/mdev = 0.280/0.297/0.312/0.011 ms
```

| Target | min / avg / max (ms) | Loss | Result |
| --- | --- | --- | --- |
| `172.30.1.34` | 498.824 / 501.739 / 507.392 | 0% | Delayed as configured |
| `172.30.1.124` | 0.229 / 0.280 / 0.383 | 0% | Unaffected |

### 10. Remove the delay

Always clean up after the test.

**Command**

```bash
tc qdisc del dev eth0 root
tc qdisc show dev eth0
```

**Output**

```text
qdisc noqueue 0: root refcnt 2
```

## Notes

- Exit the debug container with `exit`. The ephemeral container is removed when the pod is deleted.
- Replace `debugger-whscv` with the name printed in step 3 if `kubectl` generated a different name.
- The pcap is written on the jump host as `./cassandra.pcap`; analyze it locally with Wireshark.
- `NET_ADMIN` and `NET_RAW` are required for `tc` and `tcpdump`; `SYS_PTRACE` and `SYS_ADMIN` are added by the `sysadmin` profile and kept explicit in the custom file.
- Reference: Kubernetes, "Debug Running Pods — Permissions for ephemeral containers" and "Ephemeral Containers — Access control".
