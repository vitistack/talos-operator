# 0014: Replace one worker at a time, after the control planes

Superseded by 0017.

**Context:** Version skew policy wants control planes first. Surge capacity
isn't guaranteed; PDB-blocked drains are never forced
([0001](0001-upgrade-strategy.md), [0011](0011-non-blocking-drain.md)).
kubevirt-operator marks Machines Failed on transient events.

**Decision:** Workers start once every control plane runs the target and no
`status.upgrade` is pending. Talos reports each worker's version; an
unreachable worker blocks. One replacement per cluster at a
time: pools in spec order, oldest Machine first. One step per pass: create the
surge Machine; wait for its IP, NetworkConfiguration, and maintenance mode;
apply config; wait until Talos runs the target and the Node is Ready; drain
the old node; delete its Node; delete its Machine and wait until it is gone.
No Talos reset. Waits have no timeout (`WaitingForSurgeNode`, even when Failed;
`DeletingMachine`). A new node on another version is a
`FatalError`, the old node untouched.

**Consequences:** Surge is hardcoded to 1. A stuck surge waits until someone acts.
