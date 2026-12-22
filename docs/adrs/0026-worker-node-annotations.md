# 0026: Worker Nodes carry four vitistack annotations under the v1 keys

Accepted, 2026-12.

**Context:** v1 annotated each Node with its cluster, Machine, machine class
and pool, and other components read those keys on existing nodes. The
bootstrap provider of [ADR 0025](0025-worker-bootstrap-rendering.md) renders
new workers and must keep them readable the same way.

**Decision:** The bootstrap provider sets `vitistack.io/clustername`,
`vitistack.io/machineid`, `vitistack.io/machineclass` and, when the Machine has
a `vitistack.io/pool` label, `vitistack.io/nodepool`. The keys are constants
in `vitistack/common/pkg/v1alpha3` (`Node*Annotation`). Talos 1.14 and later
get them in `KubeNodeConfig`; older versions in `machine.nodeAnnotations`.
v1's other annotations (network namespace, infra name, endpoint) are dropped.

**Consequences:** The keys can't be renamed without migrating their readers.
The constants need a common release before talos-operator builds without
`go.work`.
