# 0011: Drain control planes too, one eviction request per pod per pass

Accepted, 2026-12.

**Context:** Control planes carry pods that tolerate their taint, CoreDNS
among them. CAPI and talosctl drain every node before a reboot. talosctl's
drain (siderolabs/go-kubernetes `nodedrain`) blocks until the node is empty
or a timeout passes. Reconcile must not wait, and a drain blocked by a PDB must
never be forced.

**Decision:** `internal/workload` picks pods with the kubectl drain library's
filters, set as talosctl sets them: DaemonSet and mirror pods stay; pods with
emptyDir or without a controller are evicted. Each `Drain` call cordons and
marks the node if needed, then sends one eviction per pod with client-go
retries turned off (client-go would otherwise wait out a PDB's 429). It
reports drained only when no such pod is left. Tests run against an envtest
API server for real eviction, PDB, and graceful-deletion behaviour.

**Consequences:** New dependency `k8s.io/kubectl`. A PDB that never allows
the eviction blocks the upgrade (`DrainingNode`) until someone acts. Unlike
talosctl, we drain before the install, so the node stays cordoned for it.
