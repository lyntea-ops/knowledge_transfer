# DTAG TC-25 Test — Overload Protection on TSA-PM Interface

## Objective

Verify feature **4.3.4 Overload protection on TSA-PM interface**. When the volume of sensor data is huge, the Telemetry Agent (TSA) controls the rate at which sensors are sent to the PP, in order to protect the TSA-PM interface from overload.

Sensor events eligible for PP are stored in a queue in the TSA cache. The queue size is defined in `TelemetryAgent.properties`. As the cache fills up, TSA evaluates the percentage of used capacity; depending on that percentage (the QoS states below), sensors are discarded by category (PM/FM) and by priority/severity. The default outgoing rate is **120 sensors/second per component**. Discarded events are written to `discardedSensordata.log`, which is purged periodically according to `log4j2.xml`. If the cache becomes completely full, the oldest sensors are removed to accept the latest incoming event — this indicates an unhealthy CNF generating an abnormally high volume of sensors and needs operator attention.

This feature is **ENABLED by default** and can only be DISABLED from `TelemetryAgent.properties` with the help of Nokia personnel.

## Prerequisites

- `oc` / `kubectl` access to the target cluster, with a context that can `exec` into the dbaccess, cas and fm-processor pods.
- Login as `tss` / `tsa` in the tsa container; able to `vi` the config files under `/run/cnf/tsa/conf/`.
- `oam-cli` access on the cas pod to change sensor thresholds (WARNING test only).
- LDAP bind DN and password for `ldapsearch` / `ldap_flood.py` — keep credentials out of the repository.
- Helper script `ldap_flood.py` copied to `/tmp` on the cas pod.
- Sensor metadata files under `/opt/nokia/sdl-telemetry-agent/plugin/meta/sensors/`.
- Record the original values of `TSASensorOutGoingRate`, `TSAMessageSenderQueueCapacity`, `CRITICAL_PM`, all `probeDuration` values and the `sensordata` log level; restore them after the test.

## QoS states and discarding rules (Table 22)

| State | Percentage of buffer full | What is discarded | What is kept |
| --- | --- | --- | --- |
| 0 | 0-70% | Nothing | Everything |
| 1 | 70-90% | PM Defaults, FM Warning, Minor | PM Critical, FM Major, Critical, FM Recovery, Internal sensors |
| 2 | 90-99% | PM Defaults, FM Warnings, Minor, Majors | PM Critical, FM Critical, FM Recovery, Internal sensors |
| 3 | 100% | Everything | Nothing |

Confirmed with R&D: the discarding rules in this table apply to FM sensor data only; the PM part will be updated in the specification document.

FM Warning, Minor, Major and Critical sensors result in Warning, Minor, Major and Critical alarms respectively in MantaRay NM.

### PM Critical sensors

Only the following sensor events are considered **PM Critical**; everything else is **PM Default**.

1. DB Count Sensors: SuccessfulLDAPSearches, UnsuccessfulLDAPSearches, SuccessfulLDAPModify, UnsuccessfulLDAPModify, LOADMStorageAccForwardedLDAPQueries, LOADMStorageAccForwardedLDAPUpdates, LOADMStorageAccCatchupUpdates, LOADMStorageRejForwardedLDAPQueries, LOADMStorageRejReplicatedUpdates, LOADMStorageRejCatchupUpdates, LOADMStorageTotalRejUpdates
2. POD Resource Sensors: CPU, Memory, BlockStorage, EphemeralStorage, CPUUtilizationPerProcess, MemoryUtilizationPerProcess
3. NTF Count Sensors: NotificationRequestUndeliverable, NotificationRequestDelivered, KafkaMessagesInPerSec, GlobalLag, NudrMessageDeliveredPerService, NudrNotifUndeliveredPerService, TransactionProcessed

## Test setup

### Step 1 — Login to the tsa container of a dbaccess pod

**Command**
```bash
oc exec -it sdlnpiblr01-dbaccess-0-0 -c tsa bash
```

### Step 2 — Change TSA parameters

Locate and edit the properties file:

**Command**
```bash
find / | grep TelemetryAgent.properties
vi /run/cnf/tsa/conf/TelemetryAgent.properties
```

Set the following values:

**File content**
```
TSASensorOutGoingRate=10
TSAMessageSenderQueueCapacity=1000
```

Remove `, VNFC.Resource.4` from `CRITICAL_PM`:

**File content**
```
CRITICAL_PM=DB.Count.7, DB.Count.8, DB.Count.9, DB.Count.10, DB.Count.139, DB.Count.140, DB.Count.142, DB.Count.145, DB.Count.147, DB.Count.148, DB.Count.183,\
VNFC.Resource.1, VNFC.Resource.2, VNFC.Resource.5, \
NTF.Count.10, NTF.Count.11, NTF.Count.46, NTF.Count.63, NTF.Count.68, NTF.Count.70, NTF.Count.82
```

### Step 3 — Restart the telemetry agent

**Command**
```bash
supervisorctl restart nokia-sdl-telemetry-agent
```

### Step 4 — Set probeDuration to 86400 for all sensors

**Command**
```bash
grep probeDuration *.xml /opt/nokia/sdl-telemetry-agent/plugin/meta/sensors/*.xml
sed -i 's|<tns:probeDuration>[0-9]\+</tns:probeDuration>|<tns:probeDuration>86400</tns:probeDuration>|g' /opt/nokia/sdl-telemetry-agent/plugin/meta/sensors/*.xml
grep probeDuration /opt/nokia/sdl-telemetry-agent/plugin/meta/sensors/*.xml
```

### Step 5 — Set the SensorBufferQueue sensor to 5 seconds

`TSA,Resource` sensor id 2 (SensorBufferQueue) monitors the queue usage.

**Command**
```bash
vi /opt/nokia/sdl-telemetry-agent/plugin/meta/sensors/TSA-Resource-Sensors.xml
```

### Step 6 — Set one sensor per severity to 5 seconds

(1) WARNING / background sensor traffic — `DB,Count` sensor id 1 (successfulLDAPBinds):

**Command**
```bash
vi /opt/nokia/sdl-telemetry-agent/plugin/meta/sensors/DB-Count-Sensors.xml
```

(2) MINOR — `VNFC,Resource` sensor id 4 (BlockStorage):

**Command**
```bash
vi /opt/nokia/sdl-telemetry-agent/plugin/meta/sensors/VNFC-Resource-Sensors.xml
```

(3) MAJOR — `DB,State` sensor id 7 (RTTInterNodeHealth):

**Command**
```bash
vi /opt/nokia/sdl-telemetry-agent/plugin/meta/sensors/DB-State-Sensors.xml
```

(4) CRITICAL — `VNFC.OS,State` sensor id 1003 (SystemService):

**Command**
```bash
vi /opt/nokia/sdl-telemetry-agent/plugin/meta/sensors/VNFC.OS-State-Sensors.xml
```

### Step 7 — Enable debug level for sensordata.log

**Command**
```bash
vi /run/cnf/tsa/conf/log4j2.xml
```

**File content**
```xml
<Logger name="sensordata" level="debug" additivity="true">
        <AppenderRef ref="sensordata" level="all" />
```

### Step 8 — Trace sensordata.log

**Command**
```bash
tail -f $LOG_PATH/tsa/sensordata.log
```

**Output**

Only the sensors whose `probeDuration` was changed to 5 keep generating an event every 5 seconds in `sensordata.log`.

## Test 1 — Stabilize the queue in the 70-90% range

Filter the log for the queue sensor and a DB count sensor, then start the LDAP flood at 50 QPS.

**Command**
```bash
tail -f $LOG_PATH/tsa/sensordata.log | egrep "TSA,Resource,\[2|DB,Count,\[1"
```

**Command**
```bash
oc exec -it sdlnpiblr01-cas-5fbd77b9d8-fd56d bash
python3 /tmp/ldap_flood.py --qps 50
```

**Output**

The queue size reaches the 700-900 range.

Reduce the rate to 14 QPS and tune until the queue is stable in the 700-900 range.

**Command**
```
Ctrl + C
python3 ldap_flood.py --qps 14
```

**Output**

The queue size stays stable in the 700-900 range. If it is near 900, change `--qps` to 13; if it is near 700, change it back to 14.

Check alarm 90010002 (QUEUE_SIZE_EXCEEDED, MAJOR) in the active fm-processor:

**Command**
```bash
oc exec -it sdlnpiblr01-fm-processor-78db9b9f9c-ph4jf bash
grep 90010002 /opt/nokia/sdl-faultManager/live/ActiveAlarmTable.txt
```

**Output**
```
65436|1c172225-5593-4cca-91be-798a0c61d926|256085|2026-06-08 07:32:10 000|LSDL-sdlcnf/SDL-bengaluru/RGN-regionOne/AZ-zone1/VNFC-sdlnpiblr01-dbaccess-0-0/TSA-sdlnpiblr01-dbaccess-0-0|90010002|MAJOR|1|Not applicable|Utilization of Sensor buffering queue has exceeded the queue size limits, current is 72.1% and defined abnormal range is 70%...90%|Not applicable|Sensor Id: 2; This sensor is used to monitor the size of buffer which is used to store the sensor events before sending to Telemetry Service.|1. Due to high number of incoming sensors in the system, internal sensor buffer is getting full. Telemetry Agent applies QoS filtering and hence forth allows only priority FM sensor data resulting into Major/Critical/Clear Alarms and critical PM Sensor Data. Discarded events will contain lesser priority PM Sensor Data, Warnings/Minor Alarms.|QUEUE_SIZE_EXCEEDED|qualityOfService|If the Sensor buffer usage is increasing constantly  check if the buffer size is reached as configured in TelemetryAgent.properties (/opt/nokia/sdl-telemetry-agent/conf) in Telemetry Agent by checking the log files (tlmagent.log). In case the capacity is reached  contact Nokia personnel to increase buffer capacity and provide Telemetry Agent logs to investigate the issue further.|This alarm is automatically cleared by the software. The software checks for the resource utilization every 5 seconds .|sdlnpiblr01-dbaccess-0-0|55d5dad4-f7c8-4eb0-bf93-ba2b70122920|regionOne|zone1|62e69d71-52e7-434b-8a37-3f76bf4fc121|sdlnpiblr01-fm-processor-78db9b9f9c-ph4jf|LSDL-sdlcnf/SDL-bengaluru/TLMSRV-1/TLMN-sdlnpiblr01-fm-processor-78db9b9f9c-ph4jf|RUNNING|Not applicable|UNACKNOWLEDGED|2026-06-08 07:15:05 000|
```

Optional — check the same alarm across multiple clusters / namespaces:

**Command**
```bash
date&&for c in $(seq 3); do for n in $(kubectl get ns --no-headers -o custom-columns=":metadata.name" --context ndl-$((c+2)).tst.ffm1 | egrep '^sdlx'); do for pod in $(kubectl get pod --context ndl-$((c+2)).tst.ffm1 -n $n -o custom-columns=:metadata.name --no-headers |grep 'fm-processor'); do kubectl --context ndl-$((c+2)).tst.ffm1 -n $n exec $pod -c fm-processor -- sh -c "cat /opt/nokia/sdl-faultManager/live/ActiveAlarmTable.txt"; done; done; done |grep "90010002"
```

**Command**
```bash
for ns in $(kubectl get ns --no-headers -o custom-columns=":metadata.name" | grep -E '^sdl[^a]'); do for pod in $(kubectl get pod -n $ns -l app=fp -o custom-columns=:metadata.name --no-headers);do echo $ns; kubectl exec $pod -n $ns -c fm-processor -- cat /var/log/cnf/sdl/sdl-faultManager/nmsalarm.log; done; done| grep 90010002
```

## Test 2 — WARNING sensors

Lower the minimum threshold of `DB,Count` sensor id 1 so the LDAP searches generate WARNING sensors.

**Command**
```bash
oc exec -it sdlnpiblr01-cas-5fbd77b9d8-5nf27 bash
oam-cli
set sdl config deployments deployment 1 vnf-instances vnf-instance sdlents121 tuning tlm sensor-thresholds component DB sensortype Count sensorinfo 1 minvalue 100
commit
```

Trace the sensor log and the discarded log:

**Command**
```bash
oc exec -it sdlnpiblr01-dbaccess-0-0 -c tsa bash
tail -f $LOG_PATH/tsa/sensordata.log $LOG_PATH/tsa/discardedSensordata.log | egrep "TSA,Resource,\[2|DB,Count,\[1,wtestuser"
```

Generate background LDAP traffic from the cas pod (use the real bind DN and password):

**Command**
```bash
date;for num in {1..200} ; do echo "Number: $num" ; ldapsearch -x -h 10.100.83.3 -o ldif-wrap=no -p 16611 -D cn=wtestuser -w <password> -b o=imsSharedProfile,o=hlr,o=nss,o=services,o=DEFAULT,dc=C-NTDB -LLL ; done;date
```

**Command**
```bash
for num in {1..200}; do echo "Number: $num" ; ldapsearch -x LLL -h 10.100.78.211 -p 16611 -D cn=wtestuser -w <password> -b "uid=888880000000000,sssd=SSSD,o=TD,dc=C-NTDB" ; done
```

**Output — queue utilization below 70% (nothing discarded)**
```
2026-06-09T01:12:30.000000Z, info,  , TSA,Resource,[2,1000,643,1780967545277],430558c1-0d04-4355-8de3-edc0dce17841
2026-06-09T01:12:30.000016Z, info,  , DB,Count,[1,pgwadminuser,145],68c87cbc-f2c3-4fd0-b6fd-04b35c63bdfc
2026-06-09T01:12:35.000000Z, debug,  , TSA,Resource,[2,1000,616,1780967550277],a6b5b751-a2d5-4e68-ad33-f2615fb91d85
2026-06-09T01:12:35.000017Z, info,  , DB,Count,[1,pgwadminuser,55],b4798d5b-b9fd-43cf-a6f7-9b5b374d1661
```

**Output — queue utilization above 70% and below 90% (warning discarded, marked `R`)**
```
2026-06-09T03:52:20.000000Z, info,  , TSA,Resource,[2,1000,821,1780977135676],c95c029f-3236-42ba-8e21-59a78acc428b
2026-06-09T03:52:20.000070Z, info,  , DB,Count,[1,pgwadminuser,163],3345b986-5cba-41b6-b27b-9fa85edcc2af,R
2026-06-09T03:52:25.000000Z, info,  , TSA,Resource,[2,1000,813,1780977140676],e2e54216-9cda-4c1a-98c6-33a6ce21d860
2026-06-09T03:52:25.000070Z, info,  , DB,Count,[1,pgwadminuser,37],04e3d0c4-f7f5-4c9f-a8d7-fd1cf46ebf94
```

**Output — queue utilization above 90%**
```
2026-06-09T01:14:40.000000Z, debug,  , TSA,Resource,[2,1000,998,1780967675277],47cc60f0-922a-4873-a79c-b2c41ecb2153
2026-06-09T01:14:40.000019Z, info,  , DB,Count,[1,pgwadminuser,176],3e52a11b-f650-484c-a7d5-dfd644f12c33,R
2026-06-09T01:14:45.000000Z, debug,  , TSA,Resource,[2,1000,998,1780967680277],337311ba-ed73-444e-ac9e-10d7b56102ff
2026-06-09T01:14:45.000020Z, info,  , DB,Count,[1,pgwadminuser,24],57b55c1e-ea88-4df5-93c6-4d15fa4e08e8
```

Check alarms on the active fm-processor as in Test 1.

## Test 3 — MINOR sensors

Trace the queue sensor and `VNFC,Resource` sensor id 4 (BlockStorage):

**Command**
```bash
tail -f $LOG_PATH/tsa/discardedSensordata.log $LOG_PATH/tsa/sensordata.log | egrep "TSA,Resource,\[2|VNFC,Resource,\[4"
```

Fill `/var/crash` in the dbaccess main container to trigger BlockStorage sensors:

**Command**
```bash
oc exec -it sdlnpiblr01-dbaccess-0-0  bash
dd if=/dev/zero of=/var/crash/FILE_11GB bs=1100M count=10
```

**Output — queue utilization below 70%**
```
2026-06-09T01:05:20.000000Z, debug,  , TSA,Resource,[2,1000,638,1780967115277],a72dc2af-8c4e-4ed6-adf8-9afe9c527134
2026-06-09T01:05:20.000001Z, info,  , VNFC,Resource,[4,/var/crash,dbaccess,12278920,11264012,1780967091988],ceeeb097-3383-4be6-a7fc-7306907f1d04
2026-06-09T01:05:20.000001Z, info,  , VNFC,Resource,[4,/var/log/rtdb,dbaccess,5074592,851584,1780967091988],fb7094ea-bbc6-47b0-abe1-c0bd2ccd926b
```

**Output — queue utilization above 70% and below 90%**
```
2026-06-09T01:17:40.000000Z, info,  , TSA,Resource,[2,1000,878,1780967855278],a65052a9-0cf5-4e85-a193-fb36b15838f9
2026-06-09T01:17:40.000001Z, info,  , VNFC,Resource,[4,/var/crash,dbaccess,12278920,11264012,1780967791988],b2beddba-988e-435c-891a-8e607cc38b48,R
2026-06-09T01:17:40.000001Z, info,  , VNFC,Resource,[4,/var/log/rtdb,dbaccess,5074592,860416,1780967791988],410581c2-fea6-4742-b26e-6cef14e1153f
```

**Output — queue utilization above 90% and below 99%**
```
2026-06-09T01:16:05.000000Z, info,  , TSA,Resource,[2,1000,998,1780967760277],e6da9e0e-8bb8-4d62-b1ac-b6de60f82581
2026-06-09T01:16:05.000001Z, info,  , VNFC,Resource,[4,/var/crash,dbaccess,12278920,11264012,1780967721989],8bb3f8df-814b-444e-a9c0-25004754c755,R
2026-06-09T01:16:05.000001Z, info,  , VNFC,Resource,[4,/var/log/rtdb,dbaccess,5074592,858944,1780967721989],b716bd20-3d97-48e6-9ba0-4a4dad57e954
```

## Test 4 — MAJOR sensors

Trace the queue sensor and `DB,State` sensor id 7 (RTTInterNodeHealth):

**Command**
```bash
tail -f $LOG_PATH/tsa/sensordata.log $LOG_PATH/tsa/discardedSensordata.log | egrep "TSA,Resource,\[2|DB,State,\[7"
tail -f $LOG_PATH/tsa/sensordata.log $LOG_PATH/tsa/discardedSensordata.log | egrep "TSA,Resource,\[2|DB,State,\[7,LSDL-1/SDL-sdlents111,sdlents111-dbaccess-0-0,sdlents111-dbaccess-1-0"
```

Restart the RTDB manager on dbaccess-1-0 to trigger the sensor:

**Command**
```bash
oc exec -it sdlnpiblr01-dbaccess-1-0 bash
touch /tmp/skip_liveness
supervisorctl stop nokia-sdl-realtimedatabase-manager
supervisorctl start nokia-sdl-realtimedatabase-manager
```

**Output — queue utilization below 70%**
```
2026-06-09T01:36:40.000000Z, debug,  , TSA,Resource,[2,1000,674,1780968995277],8a2b60aa-39da-435a-99e8-936f2c3dc7ce
2026-06-09T01:36:40.000001Z, info,  , DB,State,[7,sdlnpiblr01-dbaccess-0-0,sdlnpiblr01-dbaccess-1-0,UNSERVICEABLE,1,1780968980315],e8838c38-2a8e-4cf5-b56b-88d6e1c41a31
```

**Output — queue utilization above 70% and below 90%**
```
2026-06-09T02:08:00.000000Z, info,  , TSA,Resource,[2,1000,859,1780970875277],d1a759d4-87c4-4299-816b-8f3936a40b3d
2026-06-09T02:08:00.000001Z, info,  , DB,State,[7,sdlnpiblr01-dbaccess-0-0,sdlnpiblr01-dbaccess-1-0,UNSERVICEABLE,3,1780970877688],a31843c2-e467-4b22-a5c7-e8a378db39a5
```

**Output — queue utilization above 90% and below 100%**
```
2026-06-09T02:04:45.000000Z, info,  , TSA,Resource,[2,1000,999,1780970680277],2bd29dcc-cacf-44c9-b86e-85dd943cea31
2026-06-09T02:04:45.000001Z, info,  , DB,State,[7,sdlnpiblr01-dbaccess-0-0,sdlnpiblr01-dbaccess-1-0,UNSERVICEABLE,2,1780970680304],11368f43-a29c-41a8-815a-9a5680a51ac2,R
```

Check alarms on the active fm-processor as in Test 1.

## Test 5 — CRITICAL sensors

Trace the queue sensor and `VNFC.OS,State` sensor id 1003 (sshd):

**Command**
```bash
tail -f $LOG_PATH/tsa/sensordata.log $LOG_PATH/tsa/discardedSensordata.log | egrep "TSA,Resource,\[2|VNFC.OS,State,\[1003,sshd"
```

Stop sshd in dbaccess-0-0 to trigger the sensor:

**Command**
```bash
oc exec -it sdlnpiblr01-dbaccess-0-0 bash
touch /tmp/skip_liveness
supervisorctl stop sshd
supervisorctl start sshd
```

**Output — queue utilization below 70%**
```
2026-06-09T03:58:25.000000Z, debug,  , TSA,Resource,[2,1000,638,1780977500676],7e7203e0-8b8b-47a3-adcb-e8c1d469d8f9
2026-06-09T03:58:25.000042Z, info,  , VNFC.OS,State,[1003,sshd,NOT_RUNNING,1,1780977501281],136b4033-3653-4070-92f7-df91ced0d191
```

**Output — queue utilization above 70% and below 90%**
```
2026-06-09T04:03:25.000000Z, info,  , TSA,Resource,[2,1000,766,1780977800676],16429217-5ce9-459a-a258-d7d6bbc33495
2026-06-09T04:03:25.000042Z, info,  , VNFC.OS,State,[1003,sshd,NOT_RUNNING,1,1780977801284],3265c8b3-67cd-47ca-8379-121902595084
```

**Output — queue utilization above 90% and below 100%**
```
2026-06-09T03:17:05.000000Z, info,  , TSA,Resource,[2,1000,975,1780975020677],e1c3443a-fed1-4869-b87a-9ca93c41f191
2026-06-09T03:17:05.000042Z, info,  , VNFC.OS,State,[1003,sshd,NOT_RUNNING,1,1780975021280],68503aca-798d-4ee1-8bd1-a8bec77b29f3
```

Critical alarms are still kept at 90-99%. Verify in the active fm-processor:

**Command**
```bash
grep CRIT /opt/nokia/sdl-faultManager/live/ActiveAlarmTable.txt | grep 1003
```

**Output**
```
66220|3265c8b3-67cd-47ca-8379-121902595084|265329|2026-06-09 04:03:21 284|LSDL-sdlcnf/SDL-bengaluru/RGN-regionOne/AZ-zone1/VNFC-sdlnpiblr01-dbaccess-0-0|70041003|CRITICAL|1|ServiceName:sshd;|System Service due to software error and current state is NOT_RUNNING|Not applicable|Sensor Id: 1003; This sensor is used to monitor the systemd services on the VNFC.|1. The service is in inactive(dead) state.|SOFTWARE_ERROR|processingError|Please check the journalctl logs of the service failure  fix and restart the service manually using the systemctl commands in VNF or supervisorctl commands in CNF.|This alarm is automatically cleared by the software. The software checks for the state every 5 seconds .|sdlnpiblr01-dbaccess-0-0|55d5dad4-f7c8-4eb0-bf93-ba2b70122920|regionOne|zone1|62e69d71-52e7-434b-8a37-3f76bf4fc121|sdlnpiblr01-fm-processor-78db9b9f9c-ph4jf|LSDL-sdlcnf/SDL-bengaluru/TLMSRV-1/TLMN-sdlnpiblr01-fm-processor-78db9b9f9c-ph4jf|RUNNING|Not applicable|UNACKNOWLEDGED|2026-06-09 04:03:21 284|
```

## Test 6 — Queue 100% full

Watch `tlmagent.log` for events dropped when the queue is completely full:

**Command**
```bash
tail -f /var/log/cnf/sdl/tsa/tlmagent.log | grep "Due to 100% usage of Sensor Queue"
```

**Output**
```
2026-06-09T05:33:10.000015Z, info,  , [pool-2-thread-19] | Due to 100% usage of Sensor Queue , Sensor Event with UUID 9a5506f1-c3a6-4403-8be0-ed636fce969c is not sent to TSS, map this UUID in sensor data log to find the event details
2026-06-09T05:33:10.000015Z, info,  , [pool-2-thread-19] | Due to 100% usage of Sensor Queue , Sensor Event with UUID 017fbfbc-b77d-498f-b983-d0d99a0d7752 is not sent to TSS, map this UUID in sensor data log to find the event details
2026-06-09T05:33:10.000015Z, info,  , [pool-2-thread-19] | Due to 100% usage of Sensor Queue , Sensor Event with UUID bde8204c-9a39-4690-9029-12fbfaadc1c2 is not sent to TSS, map this UUID in sensor data log to find the event details
2026-06-09T05:33:10.000015Z, info,  , [pool-2-thread-19] | Due to 100% usage of Sensor Queue , Sensor Event with UUID 5afe9b4d-db30-4878-9872-4484cf1d1d23 is not sent to TSS, map this UUID in sensor data log to find the event details
```

Map a dropped UUID back to the sensor event in `sensordata.log`:

**Command**
```bash
grep 9a5506f1-c3a6-4403-8be0-ed636fce969c sensordata.log
```

**Output**
```
2026-06-09T05:33:05.000391Z, info,  , DB,Count,[423,pgwoperdefault_650118,0],9a5506f1-c3a6-4403-8be0-ed636fce969c
```

Queue filling up to 100% while the flood is running:

**Output**
```
2026-06-17T08:42:45.001881+02:00, debug,  , TSA,Resource,[2,1000,67,1781678560322],d4de9fc5-835d-4639-9aeb-16c033a84127
2026-06-17T08:42:50.001521+02:00, debug,  , TSA,Resource,[2,1000,159,1781678565322],c988c5ef-66b9-449a-ba2b-f4c86cd411c4
2026-06-17T08:43:30.002351+02:00, info,  , TSA,Resource,[2,1000,713,1781678605322],1a8adac1-d42c-4cce-9dba-43b30c622bb2
2026-06-17T08:43:55.001554+02:00, info,  , TSA,Resource,[2,1000,997,1781678630322],de2bc186-cd2a-48d4-a7f8-02f23f98675d
2026-06-17T08:44:00.001812+02:00, debug,  , TSA,Resource,[2,1000,997,1781678635322],6c38f5a9-ea3b-4b62-9268-918b1d3d00ee
```

The log level of the queue sensor changes from `debug` below 70% to `info` from 70% upward, and back to `debug` at 100% while events are dropped.

## Helper script — ldap_flood.py

Local path: `c:\Users\terli\OneDrive - Nokia\PC2025\AI\ldap_flood\ldap_flood.py` (to be uploaded to GitHub).

| Option | Description |
| --- | --- |
| `-q`, `--qps` | LDAP searches per second (default 10) |

The script randomizes `cn=pgwOperDEFAULT_<num>`, runs `qps` parallel `ldapsearch` threads every second, prints a statistics line every 5 seconds, and runs until `Ctrl+C`.

**Command**
```bash
python3 /tmp/ldap_flood.py --qps 50
```

**Output**
```
[INFO] Starting LDAP flood with QPS=50
[INFO] Press Ctrl+C to stop
[STATS] LDAP searches performed in last 5s: 248 | Total: 248
```

Important: the script contains hardcoded `LDAP_HOST` and `LDAP_PASS`. Replace these with placeholders or environment variables before uploading to GitHub. Do not commit real credentials.

## Notes

- A sensor event discarded by QoS is marked with a trailing `R` in the log line.
- `TSA,Resource,[2,1000,<used>,...]` — capacity is 1000 and the third field is the current queue usage; use it to derive the percentage.
- `touch /tmp/skip_liveness` prevents the liveness probe from restarting the pod while a service is stopped for testing.
- Stop the LDAP flood and restore all modified configuration values after the test; delete the large test file `/var/crash/FILE_11GB`.
