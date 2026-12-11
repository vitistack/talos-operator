# 0006: Drain by Talos hostname; own cordon marker

Accepted, 2026-12.

**Context:** v1 assumed the Kubernetes Node name equals the Machine name,
which only holds while the hostname is set to it. Uncordoning must not undo
an admin's maintenance cordon.

**Decision:** The Talos adapter reports the node's hostname as
`NodeInfo.NodeName`; the controller drains and uncordons by it. `Drain` marks
the Nodes it cordons with `vitistack.io/cordoned-by: <operator name>`, and
`Uncordon` only removes cordons with that marker.

**Consequences:** No naming contract between Machines and Nodes. Cordons made
by others are left alone.
