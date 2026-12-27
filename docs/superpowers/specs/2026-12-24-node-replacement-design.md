# ArcadeDB Kubernetes operator - node replacement design

Issue: ArcadeData/arcadedb-operator#27 (phase 3 of #1). Items marked **(call)** were settled by the author, not by the
maintainer, and are open to correction.

## Intent

When a node dies with node-bound storage, the pod of its member stays Pending until somebody deletes the PVC. Until then
the cluster runs without a spare: a three-member cluster loses its majority with the next failure. The operator should
replace the member without a person following a runbook, and without ever risking the data that is left.

## Goals

- A member whose volume was on a node that is gone gets an empty volume on another node and resyncs from the others.
- Nothing is deleted unless the other members hold a healthy majority.
- Every step is recorded in the status before it is taken, is safe to repeat, and gives an Event.

## Non-goals

- A node that is only `NotReady`, however long. Somebody or something has to delete its Node object.
- A cluster without a healthy majority (#29), and clusters of one or two members: one survivor of two is no majority.
- A node that comes back under the same name with an empty disk: its Node object exists, so nothing says that the volume
  is lost.
- Volumes that are not bound to one node. Kubernetes attaches them elsewhere by itself.
- Removing the PersistentVolume of the dead node, or anything on its disk.
- Moving a member away from a node that still works.

## Anti-goals

- Never force-delete a pod. Kubernetes keeps the pod of a silent node because the member may still be running there.
- Never start a member with an empty volume while its former self is in the Raft group: it has lost its log, and with it the
  record of what it voted for and acknowledged.
- Never have two members at once that were replaced and have not caught up.
- Never delete a volume for a condition that may go away by itself, such as a full or a cordoned node.

## Approaches

What counts as a dead node:

1. **Its Node object is gone** - chosen by the maintainer. The cloud controller or an administrator says that the node is not
   coming back, and Kubernetes itself then removes its pods. On bare metal somebody has to run `kubectl delete node`.
2. **`NotReady` for a long time.** Needs nobody, but a network outage looks the same: the operator would delete the volume of
   a member that is alive, and would have to force-delete its pod. Rejected.

How the member is replaced:

1. **In place, under the same pod name** - chosen. The StatefulSet creates the pod again with a new PVC, and the server joins
   the group by itself (`arcadedb.ha.k8s=true`). The peer list in the pod template does not change, so no member restarts.
2. **Scale up by one, then remove the dead member.** A StatefulSet can only drop its highest ordinal, so a dead member 0 would
   stay in the way. Rejected.

## API

```yaml
spec:
  nodeReplacement:
    enabled: true        # default false
    gracePeriod: 10m     # default 10m, at least 1m
```

Off by default (agreed): it deletes PVCs. Turning it on is also the consent to do that with `pvcRetention: Retain`, whose
description and README row get that exception: the new pod needs a claim of the same name.

```yaml
status:
  lostMembers:                       # members whose volume is on a node that is gone
    - pod: db-1
      node: worker-2                 # the value that the volume asks for
      since: "2026-12-24T10:00:00Z"
      blockedSince: null             # since when a replacement cannot start, see "The template of the new member"
      blockedSeen: null              # when the operator last looked and found that
      due: false                     # it can start, or waits only for a run: queued runs wait for it
      holdEnded: false               # that has lasted longer than stepTimeout: what waits goes on
      droppedAt: null                # when the last attempt was dropped, until the next one starts
      droppedReason: null            # with droppedMessage: what Degraded says until then
      othersUpdated: true            # every other member runs the update revision; unset while that was never known
  nodeReplacement:                   # the replacement under way
    pod: db-1
    node: worker-2
    step: RemovePeer                 # RemovePeer, DeleteVolumes, DeletePod, WaitForMember
    startedAt: "2026-12-24T10:10:00Z"  # of the step
    claims:                          # what may be deleted, by uid
      - {name: data-db-1, uid: ..., volume: pvc-...}
    podUID: ...                      # empty when there was no pod
    timedOut: false
```

`lostMembers` is what the grace period counts from, so it survives a restart of the operator. An entry goes as soon as the
member is not lost any more, and one that comes back later starts at zero. With `enabled: false` the list is cleared, so that
turning the feature on again never finds a grace period that is over already.

`due` is what puts a replacement that waits for a run ahead of the runs that are queued. It is set and cleared in one place, whenever
it is found out what the replacement waits for, and cleared when the replacement is recorded. No condition decides this: the
token and the scale write `Progressing` too.

## Detection

Only with `enabled: true`, and only for a member that is not Ready and whose pod is missing or has no `spec.nodeName`. A pod
that is assigned to a node is never lost: when that node is gone, the pod garbage collector of Kubernetes removes the pod,
and the StatefulSet creates one that stays Pending.

The member is lost when all of this holds, read from the API server and not from a cache:

1. Its claim `data-<pod>` is bound, is not being deleted, and names a PersistentVolume that exists.
2. The volume requires one node: every term of `spec.nodeAffinity.required` has an `In` requirement with a **node key**, or a
   `metadata.name` field. Node keys are `kubernetes.io/hostname` and those of the operator setting below. A volume that is
   bound to a zone does not count, even when the zone has no node at the moment: it is not lost.
3. No Node object satisfies the affinity on that key, whether or not the node is Ready or cordoned.

Some CSI drivers use a node key of their own, for example TopoLVM. The operator takes more keys from the flag `--node-keys`
(chart: `nodeReplacement.nodeKeys`, a list, default empty) **(call)**. With an unknown key nothing is ever deleted.
Keys that end in `/zone` or `/region` are refused at startup, which covers the well-known ones and those of the CSI drivers
of the clouds: a zone without nodes would make its volumes look lost. A configured key that has the same value on two nodes
does not name a node either: it is ignored, and `Degraded` says so with `NodeLossUnknown`, but only when the answer is not
certain without it. An ignored key still speaks against a loss: a node with the value asked for leaves it unknown. A node whose name is a
value asked for keeps the volume, and a key that no node has proves nothing, so configure a key only when its driver soon
labels a Node object that was made anew, or uses node names as values.
One risk is accepted: with a driver whose values are not node names, and its label missing on some nodes only, a volume can
look lost although its node exists.

A `backups-<pod>` claim is judged the same way and is deleted with the data only when it is lost too. When only that one
is lost, nothing is replaced **(call)**: both use the same storage class, so this takes a hand-made claim.

Any error, including a missing permission, means "not known": nothing starts, and a running replacement waits where it is.

## When a replacement starts

After `gracePeriod`, when all of this holds:

- The cluster is Available, and the Ready members other than the lost one are at least a majority of **all** members. This is
  also the rule by which the server accepts a removal without `force`, which the operator never uses.
- No replacement is recorded, except a timed-out one of the same member, which then starts from the beginning.
- Nothing else is under way, as in the table.

| Under way | What the replacement does |
|---|---|
| Backup or restore (`status.activeRun`) | Waits for it. It then goes ahead of runs that are Pending, like a scale-down. |
| Upgrade, paused or not | Starts only between two members: when no pod other than the lost one is gone, terminating, or on the update revision without being settled, which is the rule of `selectNext`. The step does not matter: `TransferLeader` names a current pod and has deleted nothing, and its restart waits for the lost member, so waiting for it would deadlock. The upgrade then holds still until the replacement is over **(call)**. To wait for its end would deadlock: the upgrade waits for the missing member, and with `pauseOnFailure: false` it never pauses. |
| Upgrade that has not started, with its backup | Waits from the moment the member is lost, and the pod template stays as it is. |
| Scale or full restart that has not started | The replacement goes first, once the grace period is over. A full restart after an expired certificate goes ahead of it. |
| Scale-down whose peer removal was not requested yet | Takes it back (`status.scaleDown` is cleared). It starts again afterwards, as the spec still asks for it. Without this, a scale-down that waits for one more Ready member would wait forever. The annotation `force-scale-down` is kept for it. See below for how the status tells. |
| Scale-down that removes the lost member, next or later | Leaves it to the scale-down when that can go on, because it removes the same peer: a new volume and a resync would be for nothing. For a member that goes later, enough members below it have to be Ready and listed by the leader for every removal before it. Otherwise the scale-down could wait for the replacement that it keeps from starting. During an upgrade only the next one counts, as the upgrade goes ahead of the others and needs them all. The decision to start asks no server, so the operator remembers from its last look, in memory, who is not listed. After a restart nobody is, until the first look. |
| Scale-down past that point | Waits. |
| Full restart | Waits. After a failed one, it starts only when every other member runs the update revision (below): a new member with other TLS or token settings could not join. |

Today a scale-down calls the server before the status says so, and a crash in between hides that a peer may be gone. So the
scale-down has to store `startedAt` before it asks for the removal. It is taken back only when the leader still lists its
member, and only without `startedAt`, or when that is older than `stepTimeout` and the removal cannot be asked for again, as
too few members are Ready. The second case is a removal that was lost with the leader: without it, the scale-down waits for
the lost member and the replacement for the scale-down.

A majority always counts only Ready members that the leader lists, read again right before the removal of the peer and before
the first deletion. So a removal that commits late after all does not lead to a replacement without a majority.

The start is only a status write with the step `RemovePeer`, from the resourceVersion that was read, and nothing is called
before a later reconcile has read it back. A run that claims the cluster at the same time makes one of the two conflict.

If several members are lost, the lowest ordinal goes first and the next one waits until it has caught up.

## The template of the new member

With `OnDelete`, a pod that is created again gets the newest template. So that a replacement is not the first member on a new
image or on new settings, the **whole** pod template stays as it is from the moment a member is lost until the replacement is
over, and a roll or a full restart for TLS or the token waits (`stepWaits`, `restartWaits`). The exception is a full restart
after an expired certificate, which writes only the settings of TLS and token: a held image or other change comes after the
restart and the replacement. That is recorded when the restart starts (`fullRestart.settingsOnly`) and not judged again, as the
new template itself ends the hold: the other members do not run it yet.
The hold applies only while no upgrade is recorded and every other member runs the update revision.

Without the second condition, the template is new already although no upgrade is recorded, as the upgrade waits for a backup
or a scale-down. To hold it would not help, and would keep back a fix of a broken image. The new member then starts on the
new template, as during an upgrade.

Two more things are written during the hold. A roll for TLS that is recorded and not in the template yet gets its settings, as
the status names them as those in use already. A StatefulSet that somebody deleted is created again with `lastCompletedImage`,
except while `status.fullRestart` is set, as the members may run a newer image then. A full restart that writes only the settings
records the image of the template that it keeps (`fullRestart.image`), and the StatefulSet is created with that one, until the
restart is over. Only the image can be kept: other changes of the template, such as resources, are in the new StatefulSet.

The hold must not keep back the change that would repair the cluster, so it ends in these cases:

- **The replacement was dropped** (`droppedAt`): until the next attempt starts, whatever waited goes first.
- **The replacement cannot start** by any condition above, other than the grace period or a backup or restore that runs, for
  longer than `stepTimeout`, counted from `blockedSince`. A readiness probe that fails once, one failed read of the nodes or an
  election does not end it, because a template that is written cannot be taken back. For the same reason the end is not computed
  from the clock: a reconcile that has observed the members and still finds the block records it as `holdEnded`, and the next one
  writes the template. After about two minutes without a look (`blockedSeen`), as no operator ran or its reconciles failed, the
  time starts anew at the next look and `holdEnded` is taken back: the block may have been over in between, and an old answer ends
  nothing. An operator that only gets to the cluster rarely, because it has many, goes on counting.
  Waiting for the replacement of another member does not count either: the hold stays while any recorded replacement has not
  timed out.
- **A full restart has failed** and the other members do not run the update revision: at once, as only a restart gets on.
- **The replacement has timed out.**

The **update revision** is `status.updateRevision` of the StatefulSet, once `status.observedGeneration` has reached its
generation. `status.currentRevision` does not advance with `OnDelete` and is never used.

During an upgrade, or one that waits as above, the template has the new image already, and the new member starts on it **(call)**. If that image is broken,
the member does not come back until the image is fixed. That costs nothing more: its old volume is lost either way, and the
other members are not touched.

## Steps

**The point of no return is the deletion of the claim `data-<pod>`, once the API server accepted it.** That claim is deleted first.
The point is not passed while the step is `RemovePeer`, or while this claim still exists with its uid and is not being deleted. The
claim `backups-<pod>` does not count: a user who deletes it by hand does not open the way to the data. Before the point,
the operator checks again, uncached, that the member is still lost, and the majority. Right before the first deletion it also
checks that the leader does not list the peer, and goes back to `RemovePeer` if it does: the node may have returned and gone
again while the operator was down, and the server adds a member that starts. After that point only the recorded uids count,
because the claims that prove the loss are gone; the entry in `lostMembers` goes too.

1. **RemovePeer.** Remove the peer through the leader and wait until the leader lists it no more. This is the code of the
   scale-down, taken out of `scale.go` so that both use it; it finds the id through the leader's list when the member does not
   answer. When this takes longer than `upgradePolicy.stepTimeout`, also because the majority was lost, the replacement is
   dropped, `Degraded` says `PeerStillPresent`, and the grace period starts again. That lets everything that waits go
   first. If the removal commits after all, nothing is lost: the next attempt finds the peer gone.
2. **DeleteVolumes.** Delete the recorded claims, each with its uid as a precondition, and wait until no claim with these uids
   exists. The claims go before the pod: otherwise the StatefulSet would create the pod again with the old claim. Kubernetes
   does not hold back the deletion for a pod that has no node.
3. **DeletePod.** Delete the pod if it still exists and has no node, with the recorded uid and the `resourceVersion` that was read as
   preconditions: a pod that gets a node after the read keeps its uid. The StatefulSet
   creates the claims and the pod again. A pod with another uid is already the new one. One with the recorded uid that has a
   node by now is too: the StatefulSet controller also creates missing claims for a Pending pod.
4. **WaitForMember.** Done when the pod is Ready, the leader lists the peer, the member follows that leader, and its lag is
   within `upgradePolicy.maxLag`: the rule by which an upgrade goes on (`settled`), without that of the revision. A new pod that cannot
   start (its image cannot be pulled, it crashes again and again, or no node takes it) and does not have the update revision
   is deleted, so that a fixed template reaches it: `OnDelete` restarts nothing, and the upgrade cannot get to this pod
   while it needs it as one of the Ready members. A pod that runs and catches up is not deleted for a change of the
   template, also not by an upgrade after the timeout: that would start the resync again.

**No progress before the point of no return.** `DeleteVolumes` is dropped after `stepTimeout` like `RemovePeer`, when no
deletion was accepted: the majority was lost, or the API server refuses. `Degraded` says why, the grace period starts again,
and what waits goes first, such as a change that repairs another member. The clock before the point does not run while something
cannot be read or judged: that says nothing about the step. When it can be read again, at most half of `stepTimeout` is given
back, so that a read that fails now and then does not start the time again. When nothing could be found out for longer than
`stepTimeout` in one piece (`nodeReplacement.unreadSince`), the replacement is dropped too, so that reads that fail for ever do not
hold the rest back. The next attempt needs an answer first. After about two
minutes without a look (`unreadSeen`), for example without an operator, that time starts anew, as for a block. Only while the claim of the
data itself cannot be read at `DeleteVolumes` is nothing dropped: it may be deleted already, and then the replacement has to go on.

**The node comes back.** Before the point of no return the replacement is dropped, with the Event `NodeReplacementCancelled`.
If the peer was removed already, the member starts on its old volume and the server adds it to the group again, as it does for
any member that was dropped while it was down. After that point the replacement goes on. A node that came back and went again
gets a new grace period, also when a replacement is recorded.

**The grace period is not over any more** with a replacement recorded: it started anew, as above, or `gracePeriod` was made longer.
Before the point of no return the replacement is dropped at once, as a record would hold back everything else until then.
`Degraded` says `NodeLost`, with that cause and the end of the period. This is the only drop that does not start the grace period
again: `since` stays, and the next attempt starts when the period ends.

**The feature is turned off midway.** The same: dropped before that point, finished after it. When the peer was removed
already, the message says that the member is out of the group.

**A full restart has to go ahead**, because the certificate expired and nobody can reach the members. Before that point the
replacement is dropped and starts again after the restart. After it, `DeleteVolumes` and `DeletePod` go on during
the restart, which would otherwise wait for a pod that cannot be scheduled, and only `WaitForMember` waits for its end. The
other members have the data and are a majority without the new one.

**A step after that point takes longer than `stepTimeout`** **(call: no setting of its own)**. `timedOut` is set and
`Degraded` says `NodeReplacementTimedOut`. A big database may simply need longer, so nothing is undone, and the replacement
finishes whenever the member catches up. Meanwhile backups, upgrades, scaling and full restarts are not held up any more and
follow their own checks. For these the new member does not count for the majority of the others while it lags, although it may be
Ready, and it is not asked to lead: so an upgrade of three members waits for it. No other member is replaced. When the member is
scaled away, the record goes with it. That is possible only after the timeout: before it, no scale goes on next to a recorded replacement. A full restart stops the new member like the others: the user asked for that, or the certificate expired.

**An upgrade after the timeout** never deletes the pod of the new member while the record exists, also not after a resume,
unless that pod cannot start. Otherwise `selectNext` would pick it as an outdated follower and start its resync again. The
upgrade restarts the other members as far as its checks allow, and waits for this one with its usual clock. When the time is
over it pauses, here also with `pauseOnFailure: false`, because it cannot leave out a member that it has not upgraded: the
timeout of a step and `staysPaused` both know this case, so that it does not end with the next reconcile, nor after a run. A
paused upgrade lets backups run. So that the user can also give the member up, a scale-down that removes it does not wait for
an upgrade that paused on exactly this member, also while it is lost and no replacement is recorded.

**The step clock of an upgrade** does not run at `SelectPod` and `TransferLeader` while a member is lost and none of the
cases that end the hold applies, nor during a replacement that has not timed out. It starts again when the replacement is over: `upgrade.startedAt` is
set to that moment. Otherwise the grace period, or a replacement longer than `stepTimeout`, would pause the upgrade.

**An upgrade that was paused because of the lost member** goes on by itself once that member has caught up, or was scaled
away **(call)**: what it waited for is over. For that, a pause records in `status.upgrade.pausedFor` the members that were
not settled, by the rule of `WaitForMember`, without the revision; only for a pod that the upgrade has restarted the revision
counts too. Otherwise every member that is not upgraded yet would be in the list. The pause ends by itself only when the
replaced member was the only one, recorded as `status.upgrade.resumes` in the write that ends the replacement or the
scale-down. So it survives a restart of the operator and a wait for a run: like the annotation, it waits while
`status.activeRun` is set, and is stored before any pod is touched. The step does not tell: a user may have left the upgrade
paused because of another member that has recovered since. The list is therefore cleared as soon as a member in it is settled
again without having been replaced or scaled away: from then on only the annotation ends the pause. A pause for anything
else, such as a transfer that failed, has an empty list and stays.

**A backup before an upgrade that waits for a replacement** does not run out of time: `clusterAtWork` counts a replacement that
has not timed out.

## What the user sees

| Where | What |
|---|---|
| `Progressing` | `ReplacingMember` with the step, or while the replacement is due. Until the timeout no scale and no token takes that reason away. What a change of the token waits for is added to the message, and its Event comes once. |
| `Degraded` | `NodeLost`: a member is lost, with when it will be replaced or why it will not (no majority, what it waits for). `NodeLossUnknown`: nodes or volumes cannot be read, for example without the permission. `NodeReplacementTimedOut`, `PeerStillPresent`. |
| Events | `NodeLost`, `NodeReplacementStarted`, `RemovePeer`, `DeletePVC` (with the name of the volume left behind), `DeletePod`, `MemberReplaced`, `NodeReplacementCancelled`. |
| Metrics | The existing action counter, with `replace_member`, `remove_peer`, `delete_pvc`, `delete_pod`. |

With `enabled: false` the operator reads no nodes and reports none of this.

A backup or restore that waits for a replacement gives the reason `WaitingForNodeReplacement`. This is one more case in
`runBlocked`.

## What happens to the old volume

The operator deletes the PVC and never the PersistentVolume; it gets no permission for that. What follows is up to the
reclaim policy. With `Delete` it depends on the provisioner: that of kind removes the volume object and leaves the data on
the disk, and others may keep the object until somebody removes it, or delete the data if the node ever returns. With
`Retain` the data stays on the disk. The README says to use a class with `reclaimPolicy: Retain` to keep the disk of a dead
node. Archives in `backups-<pod>`, or in the backup directory of the data volume, are lost with it, as they are with the
node.

## Permissions

New, through the markers: `persistentvolumeclaims` get, `persistentvolumes` get, `nodes` list. Nodes are listed only while a
member has no node, and only their metadata.

Nodes and volumes are cluster-scoped, so the Role of a namespace-scoped install cannot grant them, and must not name them:
the API server refuses a Role with rights that the installing user does not hold, so that a namespace admin could not install
or upgrade the chart any more, also with the feature off. `hack/sync-chart-crds.sh` copies every rule into the chart today.
It has to take `nodes` and `persistentvolumes` out, also from a rule that controller-gen has merged with others, and render
them into a template of their own:

- A cluster-wide install has both templates in its ClusterRole and needs no value.
- A namespace-scoped install has only the first in its Role. The chart value `nodeReplacement.clusterRole: true` (default false)
  adds a ClusterRole with just the second one and its binding, both with the namespace of the release in the name, as two teams may use
  the same release name. Without it the feature reports `NodeLossUnknown` and does nothing.
  The README says today that such an install has no cluster-scoped object besides the CRDs, and gets this exception.

## Code

- `internal/replacement`: pure functions for "is this volume lost" (claim, volume, nodes, keys) and "may it start, and what
  is next" (status and observations). Tested without an API server.
- `internal/controller/replace.go`: detection, start, conditions. `replace_steps.go`: the steps, which run in step 4 of the
  reconcile, before scale and upgrade. `upgrade_replace.go`: the upgrade next to a replacement. `peer.go`: the removal of a peer.
- The detection and the decision to start run before `gateUpgrade` and `reconcileSecurity`, and `lostMembers` is stored before the
  template can be written. Otherwise a new image that is already in the spec when the loss is first seen, for example after the
  operator was down, would be in the template before the hold applies.
- An existing cluster sees no change of its pod template.

## Tests

**Tried by hand on kind** on 2026-12-24, with writes running: the node of member 0 stopped and its Node object deleted, then
the steps above. Three clusters: 26.12.1, 27.1.1-SNAPSHOT, and 26.12.1 with the new member on 27.1.1-SNAPSHOT.

- In all three, member 0 joined again with an empty volume through a snapshot install, and had every acknowledged write and the
  users. It was Ready 10 to 40 seconds after its pod was deleted, with a small database. No other member restarted.
- The pod garbage collector took about a minute to remove the pod of the deleted Node.
- The StatefulSet controller created the new claim at once, before the old pod was deleted.
- With the peer removed and the claim kept, a node that came back brought the member back on its old volume, and it joined
  again by itself (26.12.1, and a mixed cluster).

**Tried with the operator** on 2026-12-25, on kind with 26.12.1, a grace period of 1m and writes running (the e2e test, about 40 MB):

- 47 seconds from the deletion of the Node to the new pod that stays Pending, 18 more until the operator had seen the loss. It ran on the
  dead node itself, so it had to start elsewhere and wait for its lease.
- After the grace period, `RemovePeer` to `DeletePod` took 2 seconds. The new member had caught up 14 seconds after its pod was
  made, with every write acknowledged before the node stopped. No other member restarted.
- The provisioner of kind removed the volume object and left the data on the disk of the node.
- `Degraded` is False again from the first deletion on, while `Progressing` says `ReplacingMember`.
- **A claim that a finalizer keeps:** the replacement waits at `DeleteVolumes`. The StatefulSet controller makes no pod while the claim
  is being deleted, and waits longer after each try. The operator's deletion of the old pod should make it look again at
  once (not seen here). When somebody had deleted that pod by hand before, it took 2 more minutes until the pod and its claim were made.
- **The new pod deleted by hand while Pending**, with its claim: both are made again at once. With only its claim deleted, the claim is
  made when something about the pod changes, here when a node could take it.

Not tried: a big database, TLS, and a storage class other than the one of kind.

- **Unit:** hostname and custom key, `matchFields`, zone key, several terms, no affinity, cordoned node, claim not bound,
  zone keys in `--node-keys`, well-known and of CSI drivers, a key that two
  nodes share.
- **envtest:** each step repeated after a lost status write; each row of the table; the node returning before and after each
  step; a claim or pod with another uid; no permission; two lost members; the timeout, and catching up after it; one and two
  members; disabled; an upgrade with `pauseOnFailure: false`; a crash between the two claims; an expired certificate before and
  after the point of no return; a new image in the spec while a member is lost; a crash between the removal of a peer by a
  scale-down and its status write; the peer back in the group before the first deletion; a broken new image that is fixed; a
  forced scale-down that is taken back; an upgrade paused on the lost member; a waiting backup before an upgrade; an update
  revision that differs from the current one; a renewal, a change of `resources` and one of the token while a member is lost; a
  replacement that takes longer than `stepTimeout` during an upgrade; a claim deletion that is refused; a template that changes
  while the new member catches up; a scale-down of the member after the timeout; the feature turned off and on again; a node lost
  at `TransferLeader`, before and after the leadership moved; a change of the template after the timeout while the new member still
  catches up; a held change that goes through after a drop; a short loss of the majority, and of the node reads, that does not
  end the hold, and a long one that does; an upgrade that waits at `SelectPod` through the grace period, and one that paused there
  before the loss was known; an upgrade that paused because of another member before the node was lost, which stays paused; a
  backup, and a scale-down of the new member, while an upgrade waits for it after the timeout, with both values of
  `pauseOnFailure`; a scale-down whose removal was lost with the leader; two lost members of five and a held change;
  a member that catches up while a backup runs, and an operator that restarts then; a paused upgrade whose member is scaled away; a
  new image that is in the spec at the first reconcile that sees the loss; a pod that gets a node between the read and the delete;
  a pause, the recovery of its member and then the loss of its node; an image change during a backup and then a node loss, also
  with a broken image that is fixed.
- **Chart:** the ClusterRole appears only when asked for; the namespaced Role never names `nodes` or `persistentvolumes`;
  two namespaces with the same release name get two ClusterRoles. The test of
  the sync script has a rule that mixes them with namespaced resources.
- **e2e on kind:** three members, writes running. Stop the container of a worker that holds member 0 and delete its Node. The
  member is replaced on another worker, every acknowledged write is on it, and no other pod restarted. The node returns at the
  end, with its zone label, so that the other tests can run. The grace period is 1m.

## Known risks

- **A Node object that is deleted while the machine still runs without a connection.** The old member may go on running there, and a
  client that still reaches it can read old data. The new member has the same name and so the same peer id: if the old one
  gets its connection back, two processes may act as one voter. This was not tried. The README says, as a requirement and not
  as advice: delete a Node only when the machine is off. Kubernetes asks for the same.
- **A window without a spare.** A three-member cluster survives no further failure until the new member has caught up. That is
  so since the node died, and the replacement does not make it worse.
- **Two members on one node.** The spread over nodes is only preferred, so with as many nodes as members, the new member shares
  a node with another one. The loss of that node then costs the majority. The README says to keep a spare node, or to add one
  before the grace period ends.
- **A StatefulSet that lost its token arguments** would start the new member on another token. Since #36, which fixed #34, the operator
  puts back arguments that were changed by hand before it decides anything on the template, and does not create a deleted
  StatefulSet without the token that its members run with. So the new member starts on the token of the others.

## Left to the builder

Messages, the split of the envtest specs, and how the shared removal code is cut out of `scale.go`.
