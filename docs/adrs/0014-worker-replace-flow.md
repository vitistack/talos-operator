# 0014: Replace one worker at a time, after the control planes

Accepted, 2026-12.

**Context:** Kubernetes' version skew policy wants control planes upgraded
first. Surge capacity isn't guaranteed, and a drain blocked by a PDB must
never be forced ([0001](0001-upgrade-strategy.md), [0011](0011-non-blocking-drain.md)).

**Decision:** Workers start once every control plane runs the target and no
`status.upgrade` is pending. Outdated workers are found by asking Talos for
each version; an unreachable worker blocks. One replacement per cluster at a
time: pools in spec order, oldest Machine first. One step per pass: create the
surge Machine; wait for its IP, NetworkConfiguration, and maintenance mode;
apply config; wait until Talos runs the target and the Node is Ready; drain
the old node; delete its Node; delete its Machine. No Talos reset. Waiting has
no timeout (`WaitingForSurgeNode`). A Failed surge Machine or a new node on
another version is a `FatalError`, the old node untouched.

**Consequences:** Surge is hardcoded to 1. A stuck surge waits until someone acts.
