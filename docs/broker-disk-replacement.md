# Broker disk replacement

Koperator demotes a healthy broker, replaces one selected PVC, and rebuilds its
replicas. It does not evacuate replicas with `remove_broker`.

## Request

Label the **PVC to replace**:

```sh
kubectl label pvc <pvc> -n <namespace> kafka.banzaicloud.io/replace-disk=true
```

Only PVC labels are supported; pod annotations do not trigger this workflow.
Each labeled PVC is one request. Requests run serially, one per KafkaCluster,
including multiple disks on the same JBOD broker.

The broker must be healthy and readable. KRaft controller-only and combined-role
nodes are not supported. Admission webhooks must remain enabled.

## Flow

```mermaid
flowchart TD
    Request["Label PVC"] --> Accepted
    Accepted --> Preflight["Preflight: save and pause CC self-healing;<br/>wait for existing work; check surviving ISR"]
    Preflight --> Demoting["Demoting: wait for CC task;<br/>verify zero leaders directly in Kafka"]
    Demoting --> Stopping["Stopping: recheck safety;<br/>gracefully delete the original pod"]
    Stopping --> Replacing["Replacing: recheck safety; delete selected PVC;<br/>wait for detach/reclaim; create new claim"]
    Replacing --> Recovering["Recovering: restart same broker ID;<br/>wait for Ready and full ISR"]
    Recovering --> Completed["Completed: restore saved self-healing;<br/>release maintenance"]
    Accepted -. "Cancel before PVC deletion intent" .-> Cancelling
    Preflight -.-> Cancelling
    Demoting -.-> Cancelling
    Stopping -.-> Cancelling
    Cancelling --> Cancelled["Recover original storage if needed;<br/>restore saved settings"]
```

Checks cover **every partition assigned to the broker**, including follower and
internal-topic partitions and all its disks. Healthy ISR members excluding the
target must meet the effective topic `min.insync.replicas`; inherited defaults
are checked on available replica brokers and the strictest value is used.
The broker must have full ISR before shutdown and after recovery.
Unrelated partitions are not minISR blockers, but any active replica reassignment
blocks the operation.
The readable broker's complete log-directory inventory must match metadata;
missing/inaccessible partitions and in-progress log-directory moves block.

The selected PVC and pod are deleted using UID/resource-version preconditions.
Other PVCs retain their original identities and mount paths. The new claim has
a distinct name, no request/cancellation labels, and must bind a distinct CSI
volume. A pending claim may need the new pod to be scheduled before it can bind
(`WaitForFirstConsumer`).

## Storage requirements

Only dynamically provisioned CSI filesystem volumes with an observable
`VolumeAttachment` lifecycle are supported. Static/prebound, selector-based,
cloned, and non-attaching-driver volumes are excluded.

For reclaim policy `Delete`, the old PV must have the CSI external-provisioner
deletion finalizer. Koperator waits for detach and PV deletion. For `Retain`,
it waits for detach and `Released`, leaving the old PV and disk intact;
their later disposal is an administrative task. It never clears the old
claim reference or reuses the old disk.

The original node must remain Ready through shutdown and deletion checks.
Koperator does not force-delete pods, remove protection finalizers, or force
detach disks. Qualify the CSI driver and provisioner in a disposable environment
before enabling this workflow in production.

## Retries and restarts

`KafkaCluster.status.diskReplacement` is the recovery journal. It records the
phase, target and preserved resource identities, original self-healing settings,
CC task ID, deletion intents, timestamps, conditions, and next retry time.
Settings are saved once, before disabling them.

Temporary failures retry automatically, backing off from 10 seconds to at most
5 minutes. Restarts resume the saved operation rather than starting again.
Changed identities or an ambiguous demotion submission set
`ManualInterventionRequired`; Koperator will not resubmit it blindly.
Investigate Kafka, CC tasks, and resource UIDs before repairing the journal or
clearing that condition. Do not delete the journal to bypass a safety check.

## Cancellation

Label the original selected PVC:

```sh
kubectl label pvc <pvc> -n <namespace> kafka.banzaicloud.io/cancel-disk-replacement=true
```

Before PVC deletion intent is saved, cancellation waits for submitted demotion
work, recovers the broker on its original disks if needed, restores settings,
and finishes `Cancelled`. The request and cancellation labels are then removed.
An unverifiable demotion still requires investigation.

After deletion intent is saved, cancellation is too late. A warning explains
that replacement and safe recovery must continue. Removing a request label does
not cancel an accepted operation. Deleting a disk cannot be undone.

## Visibility and fencing

```sh
kubectl get kafkacluster <cluster> -n <namespace> -o jsonpath='{.status.diskReplacement}'
kubectl events -n <namespace> --for kafkacluster/<cluster>
```

Status retains the current phase and a `Blocked` condition with a clear reason;
it also shows scheduled retries. Events report phase changes, demotion
submission, provisioning, and changed failure/wait reasons, not every poll.
Events expire; status is the durable record. The latest `Completed` or
`Cancelled` record remains until another request is accepted.

During maintenance, admission rejects KafkaCluster spec edits and deletion,
but allows metadata/status updates. First-party controllers postpone new CC
operations, topic changes, scaling, upgrades, and unrelated broker recovery.
Existing CC executions can finish. Run one active operator for the cluster;
multiple replicas must share leader election.

**Risk:** direct external Kafka or CC operations are not fenced by Koperator.
They can move leaders back or change replica placement between safety checks.
The operation also temporarily reduces redundancy: RF=3/minISR=2 can keep writing
with two healthy survivors, but another failure can block writes.

## Validation

Unit tests exercise Kafka protocol checks, CC requests, both reclaim policies,
restart/resume, identity fencing, cancellation, and recovery/settings readback.
The opt-in CSI e2e test is described in [Testing Koperator](test.md).
