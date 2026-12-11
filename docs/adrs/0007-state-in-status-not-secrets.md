# 0007: Secrets hold credentials only

Accepted, 2026-12.

**Context:** v1 kept upgrade flags, timestamps, and the pinned installer image
in the cluster Secret, which drifted from reality and needed escape hatches.

**Decision:** Secrets hold credentials only (`talosconfig`, `kubeconfig`,
secrets bundle). Each pass decides from observed state: Machines, Talos
nodes, and Kubernetes Nodes. What must survive between passes goes in typed
`.status`, written once per pass by server-side apply.

**Consequences:** State that can't be observed needs a typed status field
([crd-changes.md](../crd-changes.md)).
