# For discussion

Points to settle later. Move each one into an ADR, the proposal, or the plan
once it is decided.

## Mixed bootstrap configs in a pool after a template edit

Editing a class's bootstrap template rolls nothing out. A bootstrap config is
made from the current template only when its Machine is created or upgraded
(proposal-v1alpha3 §5, §8.3). So when a pool scales up between upgrades, the
new Machine gets the edited template while the older Machines keep the old
config. The pool's next upgrade re-makes every config and they match again.

The rollout strategy is not affected: the NodePool owns one strategy for all
its Machines.

Questions:

- Is the mix acceptable until the next upgrade?
- Should a scale-up use the config of the pool's existing Machines instead?
  The MachineSet would then have to keep a copy of the template, or the
  template generation it was made from.
- Should the pool show that its Machines differ, e.g. a condition or a count
  of Machines made from an older template?

## Strategy for pools added after creation

The webhook copies class defaults only when a cluster is created (proposal
§5). A pool added later without a `strategy` gets the NodePool CRD default
(`type: Replace`, `maxSurge: 1`, `maxUnavailable: 1`), not the class's
`defaults.nodePoolStrategy`.

Question: is that intended, or should the webhook fill a new pool's strategy
from the class on update too?

## Provider-parameter changes reach existing clusters

Proposal §5: changing a class's provider parameters rolls out to existing
clusters, while a bootstrap template edit rolls nothing out. A parameter
tweak can therefore still cause fleet-wide changes.

Question: should parameters follow the template rule (apply with the next
upgrade), or are some of them cluster-wide settings that must apply at once?

## Who applies in-place changes

Proposal §7.2 says the bootstrap provider applies in-place changes. ADR 0022
says the cluster provider runs the whole in-place flow (drain, install,
reboot) and writes the install record on `TalosConfig.status.install`.

Question: reword §7.2 to match ADR 0022, and does the same hold for in-place
worker pools?

## Where the admission webhook lives

The proposal has every cluster provider run a generic webhook for its own
classes (§3.1): copy class defaults, check `allowedNamespaces`, and the
strategy checks.

Question: shared code in `vitistack/common` from the start, or write it in
talos-operator first and lift it later?

## ADR 0025 says the bootstrap provider polls its inputs

ADR 0025's Consequences say nothing watches the inputs, so waits poll every
15 s. The `TalosConfig` reconciler now watches Machine, NetworkConfiguration
and KubernetesCluster; only the class, `TalosClusterConfig` and Secrets are
polled. Accepted ADRs are not rewritten.

Question: supersede 0025 with an ADR on the watches, or allow a one-line fix
of its Consequences?

## Uncached Secret reads on every input event

Each Machine or KubernetesCluster event starts a pass for every matching
`TalosConfig`, including ones already rendered. Each pass reads the bootstrap
Secret straight from the API server, because Secrets are not cached. Machine
and cluster status change often, so large clusters cause many API reads.
Untested opinion from the adversary review.

Question: add a predicate (ignore status-only changes we don't read), or
check "already rendered at this generation" from the `TalosConfig` status
before reading the Secret?
