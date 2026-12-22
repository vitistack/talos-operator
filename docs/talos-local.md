# Local real-Talos rig and Talos adapter plan

## Goal

Iterate on v2's upgrade phase against real Talos nodes in minutes, without
vitistack or KubeVirt provisioning. Then implement `internal/talos` test-first,
grounded in observed Talos behaviour.

## Why this works

The control-plane upgrade phase reads only these from the management cluster
(all v1alpha3): the `KubernetesClusterClass` naming this operator, the
`KubernetesCluster`, its `Machine`s (labels `vitistack.io/cluster`,
`vitistack.io/role`, the first `InternalIP` in `status.addresses`), each
control plane's `TalosConfig` (named by `spec.bootstrap.configRef`; holds the
install record), and Secrets `<cluster>-talos-secrets` (key `talosconfig`) and
`<cluster>-kubeconfig` (key `kubeconfig`). All are seeded by
`hack/seed-talos-local.sh`; the Talos nodes are real.

## Components

| Part | Tool | Notes |
| --- | --- | --- |
| Talos nodes | `sudo talosctl cluster create qemu` | Linux/KVM or Apple Silicon (HVF, vmnet). Docker can't upgrade. |
| Management cluster | Kind (`KIND_EXPERIMENTAL_PROVIDER=nerdctl` works) | Only CRDs and seeded objects. |
| CRDs | `make install-vitistack-crds install` | vitistack CRDs (via `go.work`, so a local `common` works) and our `talos.vitistack.io` CRDs. |
| Operator | `make run` on host | Host reaches the QEMU bridge / vmnet directly. |
| Image cache | local registry mirror (`--registry-mirror`) | Fast recreate and upgrade. |

## Steps

### 1. Rig (script + Make targets)

- Talos nodes: done in `test/local/` (`talos-local.sh up|down|status|env`,
  `make talos-local-up|status|down`). The README there has the manual upgrade
  procedure and experiments.
- Management cluster: create a Kind cluster, run
  `make install-vitistack-crds install`, then `hack/seed-talos-local.sh apply`
  (class, namespace, `KubernetesCluster` annotated
  `vitistack.io/managed-by: talos-operator-v2`, one `Machine` per node with
  the workers in pool `workers`, a `TalosConfig` per control plane, the two
  credentials Secrets). Workers are not upgraded until the NodePool and
  MachineSet controllers exist. It ignores
  `$KUBECONFIG` (the rig's `env` points it at the Talos cluster) and uses
  `SEED_KUBECONFIG`/`SEED_CONTEXT`. `make run` (in a shell without the rig's
  `env`, or with `KUBECONFIG` set to the management cluster), then
  `hack/seed-talos-local.sh upgrade [version]` sets `spec.osVersion`;
  `delete` removes it all.
- Optional: a registry mirror container (nerdctl) to pre-pull installer images.

### 2. Experiments with `talosctl` only (before writing adapter code)

Procedure: `test/local/README.md`. Write the findings down. They decide adapter
mappings and pin fakes to reality.

Talos v1.14.7 source shows two upgrade APIs:

- `LifecycleService.Upgrade` (Talos > 1.13.0-alpha.2, current) only installs to
  disk. It has **no etcd check**. The client cordons, drains, reboots, and uncordons.
  A concurrent call returns `FailedPrecondition`.
- `MachineService.Upgrade` (legacy, removed in Talos 1.18) checks etcd quorum
  under a lock, then runs install, cordon/drain, and reboot on the node in the background.

Decided: build on the new API. The operator owns the etcd gate, drain, reboot,
and uncordon, as `talosctl` does, but without blocking (ADR 0011). `drainAndUpgradeControlPlane` drains
(`WorkloadClient.Drain`), installs (`TalosUpgrader.Upgrade`), and records the
install; a later pass reboots; once the node is ready on a new boot a pass
uncordons it (`WorkloadClient.Uncordon`) and clears the record. The experiments should still measure the window after `Reboot` in which
the node reports `running` on the old version.

Why the check went: no upstream issue or PR discusses dropping it. It followed from
the redesign ([siderolabs/talos#10950](https://github.com/siderolabs/talos/issues/10950),
[siderolabs/talos#12842](https://github.com/siderolabs/talos/pull/12842)): the
upgrade now installs while the node keeps running. The disruptive step is the
reboot, and `Reboot` has never checked etcd. Sidero wants callers to compose
cordon, drain, and reboot themselves
([siderolabs/talos#13696](https://github.com/siderolabs/talos/issues/13696),
[siderolabs/talos#13721](https://github.com/siderolabs/talos/issues/13721)).
The quorum check (`etcd.ValidateForUpgrade`: refuse with 2 members, any member
not started or without
quorum; workers skip it) can serve as a template for our gate.

The v1.14 docs FAQ still says Talos refuses control-plane upgrades that would lose
quorum and serialises them via etcd. That is true only of the legacy API, and only
partly: its etcd mutex is released when the RPC returns ("protects only pre-upgrade
checks"), while the teardown runs in the background. A second call is refused
only if the first node's etcd member already looks unhealthy. Experiment 4 in
`test/local/README.md` checks both claims.

- Time from `Upgrade` RPC return until `MachineStatus` stage leaves `running`
  (the window behind `TestEnsureOSVersionNeverUpgradesTwoNodes`).
- Full stage/ready sequence during an upgrade, and what the Version API returns
  while rebooting.
- A second `Upgrade` call while one is running: what error and code?
- `Upgrade` on a control plane while another control plane is down: the exact
  error from the etcd pre-check.
- Etcd leader before and after `EtcdForfeitLeadership` on a follower and the leader.
- Error/code when the node is unreachable (powered off) and during reboot.

#### Finding: reboot window (2026-12-11, Talos 1.13.13 control plane follower)

`talosctl reboot --wait=false`, then `MachineStatus` and
`/proc/sys/kernel/random/boot_id` polled every ~200 ms. Times are from the
`Reboot` RPC, which returned in 47 ms (±0.5 s):

| From | Stage | Ready | Boot ID |
| --- | --- | --- | --- |
| 0 s | `running` | true | old |
| ~4 s | `rebooting` | **true** | old |
| ~45 s | API `Unavailable` | | |
| ~50 s | `booting` | false | new |
| ~54 s | `running` | false | new |
| ~90 s | `running` | true | new |

- For ~4 s the node looks exactly as before the reboot. A pass in that window
  (e.g. triggered by our own status write) would drain, install, and reboot
  again. The boot ID is the only signal that tells the two apart.
- `ready` stays true while `rebooting`: never gate on Ready without the stage.
- Rollback (Talos v1.14.7 source): the installer switches the boot entry, then
  sets the META `Upgrade` fallback tag. A failed install leaves the old entry.
  On the new boot, a fatal machined error, including services not up within
  `BootTimeout` (70 min), reverts to the old entry and reboots. The tag is
  dropped once the node is running and ready; a node running but never ready
  keeps the tag and no automatic revert happens.
- A second `Reboot` while one runs is a no-op: the RPC returns success and the
  sequence fails with `ErrLocked`, only logged (Talos v1.14.7 source).

### 3. Talos adapter (`internal/talos`), done

A stateless `*talos.Client` (`Config{RPCTimeout, InstallTimeout, RetryAfter}`),
with talosconfig and node IP per call. Each call dials the node directly (no
apid proxy through another, maybe rebooting, node), under its own timeout,
and closes the client.

- `Node`: Version tag + COSI `MachineStatus` (stage, ready) + `HostnameStatus`
  - `Read` of `/proc/sys/kernel/random/boot_id` → `NodeInfo`.
- `EtcdHealth`: `EtcdMemberList{QueryLocal: true}` (the node's own view) +
  `EtcdAlarmList` (NONE skipped) → `EtcdHealth`.
- `ForfeitEtcdLeadership`: member list first; one member → nil without the
  call (Talos answers it with an untyped error).
- `Reboot`: default mode.
- `Upgrade`: install image from the active machine config, tag set to the
  target and digest dropped (keeps a factory schematic); `ImageService.Pull`
  into the system containerd namespace (the installer only reads images from
  there), then the `LifecycleService.Upgrade` stream until its exit code.
  Bounded by `InstallTimeout`; non-zero or missing exit code → error.
- Errors: Unavailable/DeadlineExceeded → `RetryError`; Unauthenticated,
  PermissionDenied, Unimplemented (Talos < 1.13), InvalidArgument,
  FailedPrecondition → `RejectedError`; anything else wrapped. Exception:
  FailedPrecondition with exactly "another installation/upgrade is already in
  progress" → `RetryError`, because the code alone doesn't separate the lock
  from "machine is not installed".
- Tests run the real Talos client against an in-process mutual-TLS gRPC server
  on loopback (`internal/talos/server_test.go`) with a generated talosconfig
  and a COSI state server over in-memory state.

### 4. Desired version source, done

Reconcile upgrades to `spec.osVersion` and does nothing while it is
empty. The field is on common's `implement-v1alpha3` branch; use `go.work`
until it is released.

### 5. Live run and envtest

- Run the rig: upgrade from `$FROM` to the target; watch conditions and nodes.
- Turn findings into unit cases and an envtest spec with fakes.
- Later: the same rig as an opt-in `test/e2e` suite (build tag); CI needs a
  runner with KVM.

## Open decisions

- Installer image for `Upgrade`: built from the control plane's `TalosConfig`
  image and the target version (ADR 0019). Still to observe on the rig:
  installing a `nocloud` installer over a `metal`-installed node.
- `ApplyMaintenanceConfig` was removed from `TalosUpgrader`; the worker phase adds it back.
