# 0005: Version upgrades keep each node's schematic

Superseded by 0019.

**Context:** Clusters use different Image Factory schematics (extensions)
today, and clusters may become heterogeneous. v1 pinned the installer image
in the cluster Secret.

**Decision:** For a version upgrade the controller passes only the version.
The Talos adapter reads the node's `machine.install.image` and changes only
the tag. Changing a schematic is a later, separate input from the spec (a
cluster default with a node pool override), passed through without
interpretation.

**Consequences:** No installer image state in Secrets or the spec for version
upgrades. Mixed schematics work without extra fields.
