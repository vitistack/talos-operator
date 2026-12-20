# Corrections log

Mistakes in agent-written code that a human had to correct, newest first.
Reviewers read this to look for the same mistake again. When the same kind of
correction shows up twice, turn it into a rule, with a *(corrected)* bad/good
pair, in [SKILL.md](SKILL.md) and point the entry at it.

Each entry: date, where (commit or file), what was wrong, what it became, and
the rule it falls under.

## 2026-12-18 Enum named with a generic suffix

- Where: `upgrade_controlplanes.go`, first CP refactor (discarded).
- Wrong: `ControlPlaneStepKind` with constants `controlPlaneWait`,
  `controlPlanesUpgraded` (mixed nouns and adjectives, stuttering prefix).
- Right: `controlPlaneAction` with verbs `waitForControlPlanes`,
  `rebootInstalled`, `installTargetVersion`, `reportUpgraded`.
- Rule: go-design Names (enums, one grammar, read the switch aloud).

## 2026-12-18 Function cut at the line limit

- Where: `ensureControlPlaneOSVersion` (cognitive complexity 39).
- Wrong: split where the limit ran out, the second half taking the first
  half's locals (`collectControlPlanes` → `continueControlPlaneUpgrade`, seven
  return values).
- Right: observe (`observeControlPlanes`), decide (pure
  `nextControlPlaneStep`), act (existing reboot, install, and uncordon
  functions).
- Rule: go-design Decomposing functions.

## 2026-12-17 Hand-rolled instead of the common helper

- Where: 95f5c2b, `Reconcile`.
- Wrong: `vititracer.StartSpan` with namespace and name attributes added by
  hand.
- Right: `tracing.Start(ctx, name, req)` from
  `vitistack/common/pkg/operator/tracing`, plus `vititracer.SpanError`.
- Rule: go-design Construction and dependencies ("Use what common provides").

## 2026-12-15 Names say how, not what

- Where: e687197, c8834af.
- Wrong: `handleUpgrades`, `upgradeControlPlanes`, `upgradeWorkers`,
  `surgeName`, `TestHandleUpgradeReadsSecret...`.
- Right: `ensureOSVersion`, `ensureControlPlaneOSVersion`,
  `ensureWorkerOSVersion`, `newWorkerNodeName`, and tests renamed with them.
- Rule: go-design Names (what in the domain's words; no `handle`).

## 2026-12-15 Unqualified names where two of a kind meet

- Where: e687197, 649510a.
- Wrong: `talosVersion` for the target beside the running `info.OSVersion`;
  `machines` for control plane Machines in code that also handles workers.
- Right: `targetVersion`, `cpMachines`.
- Rule: go-design Names (qualify when two of a kind meet).

## 2026-12-14 One-letter names in long scopes

- Where: d22d9fd.
- Wrong: `m := &machines.Items[i]` and `u := cluster.Status.Upgrade` used
  through a 60-line loop.
- Right: `machine`, `upg` (now `upgStatus`, the Vocabulary's code name).
- Rule: go-design Names (length matches scope).

## 2026-12-14 Clever expression instead of plain steps

- Where: 2267d8c, `sortWorkers`.
- Wrong: a `rank` closure around `slices.IndexFunc`, then a three-part
  `cmp.Or` chain.
- Right: a pool index map, then three `if` steps with a comment each.
- Rule: go-design Decomposing functions rule 6.

## 2026-12-14 Call nested inside an if-init

- Where: f981e2d.
- Wrong: `if err := r.Create(ctx, surgeMachine(kubernetesCluster, outdated, name)); err != nil`.
- Right: build the object into a named local first, then `Create` it.
- Rule: go-design Decomposing functions rule 6 (one thing per line).

## 2026-12-11 Files by kind, not by theme

- Where: ea165d7.
- Wrong: one 600-line controller file and one 1,600-line unit test file
  holding every phase, fake, and error type.
- Right: `errors.go`, `talos.go`, `workload.go`, `upgrade_controlplanes.go`,
  `upgrade_workers.go`, each with its own test file; declarations live next to
  the code that uses them.
- Rule: go-design Comments and files (files by theme).

## Undated (early v2) zap in tests

- Wrong: `zap.New(...)` for the envtest logger.
- Right: `logr.FromSlogHandler(slog.NewTextHandler(GinkgoWriter, ...))`.
- Rule: go-design Logging (slog only).

## Undated (early v2) Provider-owned interface and factory

- Wrong: `ClientFactory` and an eight-method `NodeClient` in `internal/talos`.
- Right: the controller package declares `TalosUpgrader` with the methods it
  calls; `talos.NewClient` returns `*talos.Client`; credentials are passed per
  call.
- Rule: go-design Interfaces and Construction (worked example).
