# Local Talos cluster for upgrade experiments

A real Talos cluster on QEMU VMs, for learning how Talos upgrades behave before
the operator automates them. No vitistack, no management cluster. For running the
operator against this rig, see [docs/talos-local.md](../../docs/talos-local.md).

## Requirements

- Linux with KVM (`/dev/kvm` writable), or macOS on Apple Silicon (HVF, vmnet).
  Intel Macs don't work. The Docker provisioner can't upgrade (`FailedPrecondition`).
- `talosctl` v1.14 or later (needs `cluster create qemu`), `qemu`, `kubectl`.
- `sudo`: QEMU networking (bridge and CNI, or vmnet) needs root.
- Default footprint: 4 VMs × 2 vCPU × 4 GiB.

## Cluster lifecycle

```bash
test/local/talos-local.sh up          # ~5 min; Talos v1.13.13, 3 CPs + 1 worker
eval "$(test/local/talos-local.sh env)"
test/local/talos-local.sh status
test/local/talos-local.sh down
```

The same commands are available as `make talos-local-up`, `make talos-local-status`,
and `make talos-local-down`.

Settings are environment variables (`TALOS_LOCAL_*`); run the script without
arguments to list them. State, `talosconfig`, and `kubeconfig` live in
`test/local/.state/`, which is gitignored. Your own kubeconfig and talosconfig are
not touched.

`env` exports `TALOSCONFIG`, `KUBECONFIG`, `CP_IPS`, `WORKER_IPS`, `FROM`, `TO`, `K8S`, and
`INSTALLER`. With the defaults, control planes are `10.5.0.2-4` and the worker is
`10.5.0.5`.

For quick runs, patch upgrades are enough, e.g. `TALOS_LOCAL_FROM=v1.14.7
TALOS_LOCAL_TO=v1.14.8 TALOS_LOCAL_K8S=1.37.1`. Kubernetes must be inside the
`FROM` release's supported range (1.13: 1.31–1.36).

## Two upgrade paths

`talosctl upgrade` picks one based on the node's version. The operator must pick
one too, so this is the first thing to understand.

| | LifecycleService (new, Talos > 1.13.0-alpha.2) | MachineService (legacy, `--legacy`) |
| --- | --- | --- |
| RPC | `LifecycleService.Upgrade`, streaming | `MachineService.Upgrade`, unary |
| What the node does | Runs the installer to disk; the stream ends with an exit code | Pre-checks, then runs the whole upgrade sequence in the background |
| etcd safety check | **None on the node** | Takes an etcd lock for the pre-check only (released when the RPC returns); `ValidateForUpgrade` refuses if quorum would break (`--force` skips this) |
| Cordon/drain | **Client** (`talosctl`, via `nodedrain`) | Node (sequence step `CordonAndDrainNode`) |
| Reboot | **Client** (separate `Reboot` RPC) | Node |
| Uncordon | **Client** | Node, after boot (only nodes Talos cordoned, marked by annotation) |
| Second call during an upgrade | `FailedPrecondition`: "another installation/upgrade is already in progress" | etcd lock / sequence lock error |
| Cancelling the stream | Cancels the installer (context is the stream's) | RPC already returned; sequence keeps running |
| Status | Current | Deprecated; removed in Talos 1.18 |

From the source code of Talos v1.14.7 (`cmd/talosctl/cmd/talos/upgrade.go`,
`internal/app/lifecycle/lifecycle.go`). The experiments below confirm or correct it.

## Manual control-plane upgrade

Rule: one node at a time, followers first, the etcd leader last. Wait until the
cluster is healthy before moving on.

### 1. Look at the cluster

```bash
eval "$(test/local/talos-local.sh env)"
CPS="${CP_IPS// /,}"

talosctl -n "$CPS" version --short
talosctl -n "$CPS" etcd status        # LEADER column holds the leader's member ID
talosctl -n "${CP_IPS%% *}" etcd members  # map member ID -> hostname
talosctl -n "$CPS" get machinestatus  # STAGE running, READY true
talosctl health -n "${CP_IPS%% *}" --wait-timeout 2m
kubectl get nodes -o wide
```

Write down the leader's IP. Upgrade the other two first.

### 2. Watch (separate terminals)

```bash
talosctl -n "$NODE" get machinestatus -w     # stage: running -> upgrading -> rebooting -> booting -> running
talosctl -n "$NODE" dmesg -f
talosctl -n "$CPS" etcd status               # rerun; leader and member health
kubectl get nodes -w
```

`get machinestatus -w` drops while the node reboots; start it again.

### 3. Upgrade one follower

```bash
NODE=10.5.0.3  # a follower

# Optional: pull first, so you can time the upgrade separately from the download
talosctl -n "$NODE" image pull --namespace system "$INSTALLER:$TO"

talosctl -n "$NODE" upgrade --image "$INSTALLER:$TO"
```

talosctl now pulls, installs, drains, reboots, waits, and uncordons. Note each
step and how long it takes.

### 4. Check it, then repeat

```bash
talosctl -n "$NODE" version --short       # Tag: $TO
talosctl health -n "${CP_IPS%% *}" --wait-timeout 5m
talosctl -n "$CPS" etcd status            # 3 members, one leader, no errors
```

Upgrade the second follower, then the leader. Upgrading the leader makes etcd
elect a new one. `talosctl etcd forfeit-leadership` hands leadership over first,
which shortens the election.

### 5. Workers

Same command against `$WORKER_IPS`. The operator will replace workers
(surge-and-replace) rather than upgrade them in place, but an in-place upgrade
shows drain behaviour with real workloads.

## Experiments

These decide the adapter's error mapping and the reconciler's gates. Write down
the command, the output, the gRPC code, and timings, then copy the results into
`docs/talos-local.md`.

1. **Steps of the new path.** Run them by hand to see what the operator must do:

   ```bash
   talosctl -n "$NODE" upgrade --image "$INSTALLER:$TO" --no-reboot  # install only; no drain, no reboot
   talosctl -n "$NODE" get machinestatus                        # still running? what stage?
   talosctl -n "$NODE" version --short                          # still $FROM until reboot?
   kubectl drain <node> --ignore-daemonsets --delete-emptydir-data
   talosctl -n "$NODE" reboot
   kubectl uncordon <node>
   ```

2. **Legacy path for comparison:** `talosctl -n "$NODE" upgrade --legacy --image ...
   --wait=false`. How long until `machinestatus` leaves `running` after the RPC
   returns? This is the window behind `TestEnsureOSVersionNeverUpgradesTwoNodes`.
3. **Double upgrade.** Start an upgrade and, while it runs, call it again on the
   same node from a second terminal (with both paths). Which code and message?
   Then upgrade two different control planes at the same time with `--legacy`:
   does the second refuse, or do both go down (the docs FAQ claims Talos serialises them)?
4. **Etcd safety.** Stop one control plane (`talosctl -n <other> shutdown`), then
   upgrade another:
   - with `--legacy`, does the etcd pre-check refuse, and with what error?
   - with the new path, does anything refuse? The node does not check, so the
     operator must.

   `talosctl cluster` can't start a stopped VM; run `down` and `up` afterwards.
5. **Leader movement.** Leader before and after each step. Does it move when a
   follower reboots? Does `forfeit-leadership` before the leader's upgrade avoid
   API errors?
6. **What Talos returns while a node is down.** Query `version`, `machinestatus`,
   and `etcd status` on a node while it reboots and while it is shut down. Which
   gRPC codes come back (`Unavailable`, `DeadlineExceeded`, other)?
7. **Interrupted install.** Press Ctrl-C during the new-path install. Is the node
   still bootable on `$FROM`? Is the lock released?
8. **Bad image.** `--image "$INSTALLER:v9.9.9"`: which code and how fast?

## Troubleshooting

- `up` fails on Kubernetes version: set `TALOS_LOCAL_K8S` to a version supported
  by `TALOS_LOCAL_FROM`.
- `cluster state exists`: run `down` first; it also cleans half-created clusters.
- Network clash with another cluster: change `TALOS_LOCAL_CIDR` (and `TALOS_LOCAL_NAME`).
- Nodes log `DHCP … no matching response packet received`: a host firewall drops
  DHCP on the bridge. With firewalld, `up` puts the bridge (`talos` + first 8
  hex of sha256 of `TALOS_LOCAL_NAME`) in the `trusted` zone until reboot or
  reload, and `down` removes it. For other firewalls, allow input on that bridge.
- VM state and logs: `~/.talos/clusters/<name>/` (`TALOS_LOCAL_CLUSTERS`). It
  lives outside the checkout because QEMU's monitor socket path must be under
  108 bytes. If it's too long, QEMU never starts, and `up` fails with
  `no route to host` while applying config.
