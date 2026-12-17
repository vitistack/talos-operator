# 0019: The installer image comes from the declared image, not the node

Accepted, 2026-12.

**Context:** [0005](0005-installer-image-schematic.md) kept each node's
`machine.install.image` and changed only the tag. The fleet has nodes on the
plain installer, KubeVirt VMs on the metal image and configs pointing at the
public factory ([common#84](https://github.com/vitistack/common/pull/84),
`docs/proposals/migration-talos.md` §1.3), so a tag swap keeps the wrong image.

**Decision:** The installer image is built from the declared image (factory,
platform, schematic: the `image` field of `TalosMachineConfig` in the
v1alpha3 proposal) and the target version. The controller passes the declared
image to `TalosUpgrader.Upgrade`; the adapter no longer reads
`machine.install.image`.

**Consequences:** `Upgrade`'s signature changes, and `installerImage`'s tag
swap and its tests go. v2 upgrades real clusters only once the image field
exists in a CRD.
