#!/usr/bin/env bash
# Seeds a management cluster (e.g. Kind) with the objects the operator reads
# for the local Talos QEMU rig in test/local: a KubernetesClusterClass naming
# this operator, a KubernetesCluster handed to talos-operator-v2, one Machine
# per node (control planes with a TalosConfig), and the credentials Secrets.
# The management cluster needs the vitistack and talos.vitistack.io CRDs
# (make install-vitistack-crds install). See docs/talos-local.md.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
rig="$here/../test/local/talos-local.sh"

NAMESPACE="${SEED_NAMESPACE:-talos-local}"
CLUSTER="${SEED_CLUSTER:-talos-local}"
# Classes are cluster-scoped; one per seeded cluster keeps seeds apart.
CLASS="${SEED_CLASS:-$CLUSTER}"
# The rig's env command exports KUBECONFIG for the Talos cluster itself, so the
# management cluster is never taken from $KUBECONFIG.
MGMT_KUBECONFIG="${SEED_KUBECONFIG:-$HOME/.kube/config}"
MGMT_CONTEXT="${SEED_CONTEXT:-}"
# The Secret names and keys must match internal/controller/vitistack (ADR 0021).
TALOS_SECRET="$CLUSTER-talos-secrets"
KUBECONFIG_SECRET="$CLUSTER-kubeconfig"
# POOL is the node pool every rig worker belongs to.
POOL="${SEED_POOL:-workers}"

usage() {
	cat <<EOF
Usage: $(basename "$0") <command>

Commands:
  apply              Create or update the class, namespace, KubernetesCluster,
                     Machines, TalosConfigs, and Secrets $TALOS_SECRET
                     and $KUBECONFIG_SECRET
  upgrade [version]  Set spec.osVersion (default: the rig's TO)
  delete             Delete the namespace, everything seeded in it, and the class

Settings (environment, with defaults):
  SEED_NAMESPACE=$NAMESPACE  SEED_CLUSTER=$CLUSTER  SEED_CLASS=$CLASS
  SEED_POOL=$POOL  SEED_KUBECONFIG=$MGMT_KUBECONFIG
  SEED_CONTEXT=${MGMT_CONTEXT:-<current context>}
  Rig settings (TALOS_LOCAL_*) are read through test/local/talos-local.sh env.
EOF
}

die() {
	echo "error: $*" >&2
	exit 1
}

k() {
	if [[ -n "$MGMT_CONTEXT" ]]; then
		kubectl --kubeconfig "$MGMT_KUBECONFIG" --context "$MGMT_CONTEXT" "$@"
	else
		kubectl --kubeconfig "$MGMT_KUBECONFIG" "$@"
	fi
}

load_rig() {
	eval "$("$rig" env)"
	[[ -r "$TALOSCONFIG" ]] || die "$TALOSCONFIG is missing or unreadable; run '$rig up' first"
	[[ -r "$KUBECONFIG" ]] || die "$KUBECONFIG is missing or unreadable; run '$rig up' first"
	[[ -n "$CP_IPS" ]] || die "the rig reports no control plane IPs"
}

target() {
	echo "Management cluster: $(k config current-context 2>/dev/null || echo "?") ($MGMT_KUBECONFIG)"
}

cmd_apply() {
	load_rig
	target
	local cps wrks pools="[]"
	read -ra cps <<<"$CP_IPS"
	read -ra wrks <<<"${WORKER_IPS:-}"
	if ((${#wrks[@]} > 0)); then
		pools="[{name: $POOL, replicas: ${#wrks[@]}}]"
	fi

	k apply -f - <<EOF
apiVersion: vitistack.io/v1alpha3
kind: KubernetesClusterClass
metadata:
  name: $CLASS
spec:
  clusterProvider:
    controllerName: talos.vitistack.io/cluster
---
apiVersion: v1
kind: Namespace
metadata:
  name: $NAMESPACE
---
apiVersion: vitistack.io/v1alpha3
kind: KubernetesCluster
metadata:
  name: $CLUSTER
  namespace: $NAMESPACE
  annotations:
    vitistack.io/managed-by: talos-operator-v2
spec:
  className: $CLASS
  version: "$K8S"
  nodePools: $pools
EOF

	# The rig's kubeconfig and talosconfig may be root-owned files; kubectl
	# only needs to read them.
	k -n "$NAMESPACE" create secret generic "$TALOS_SECRET" \
		--from-file=talosconfig="$TALOSCONFIG" \
		--dry-run=client -o yaml | k apply -f -
	k -n "$NAMESPACE" create secret generic "$KUBECONFIG_SECRET" \
		--from-file=kubeconfig="$KUBECONFIG" \
		--dry-run=client -o yaml | k apply -f -

	local i
	for i in "${!cps[@]}"; do
		seed_machine "cp-$i" controlplane "${cps[$i]}"
		seed_talosconfig "cp-$i"
	done
	for i in "${!wrks[@]}"; do
		seed_machine "wrk-$i" worker "${wrks[$i]}" "$POOL"
	done

	echo "Seeded $NAMESPACE/$CLUSTER with ${#cps[@]} control planes and ${#wrks[@]} workers; start an upgrade with: $0 upgrade"
}

# seed_machine <name> <role> <ip> [pool] creates a Machine and sets the
# address a machine provider would report. Control planes name a TalosConfig
# of the same name as their bootstrap config.
seed_machine() {
	local name="$1" role="$2" ip="$3" pool="${4:-}" labels bootstrap=""
	labels="vitistack.io/cluster: $CLUSTER, vitistack.io/role: $role"
	if [[ -n "$pool" ]]; then
		labels="$labels, vitistack.io/pool: $pool"
	fi
	if [[ "$role" == controlplane ]]; then
		bootstrap="bootstrap: {configRef: {group: talos.vitistack.io, kind: TalosConfig, name: $name}}"
	fi
	k apply -f - <<EOF
apiVersion: vitistack.io/v1alpha3
kind: Machine
metadata:
  name: $name
  namespace: $NAMESPACE
  labels: {$labels}
spec:
  className: local
  $bootstrap
EOF
	k -n "$NAMESPACE" patch machine "$name" --subresource=status --type=merge \
		-p "{\"status\":{\"addresses\":[{\"type\":\"InternalIP\",\"address\":\"$ip\"}]}}"
}

# seed_talosconfig <machine> creates the TalosConfig the control plane Machine
# names; the operator records in-place installs in its status.
seed_talosconfig() {
	k apply -f - <<EOF
apiVersion: talos.vitistack.io/v1alpha3
kind: TalosConfig
metadata:
  name: $1
  namespace: $NAMESPACE
EOF
}

cmd_upgrade() {
	local version="${1:-}"
	if [[ -z "$version" ]]; then
		load_rig
		version="$TO"
	fi
	target
	k -n "$NAMESPACE" patch kubernetescluster "$CLUSTER" --type=merge \
		-p "{\"spec\":{\"osVersion\":\"$version\"}}"
}

cmd_delete() {
	target
	# Without a running operator the finalizer would keep the namespace in
	# Terminating forever.
	k -n "$NAMESPACE" delete kubernetescluster "$CLUSTER" --ignore-not-found --wait=false
	if k -n "$NAMESPACE" get kubernetescluster "$CLUSTER" >/dev/null 2>&1; then
		k -n "$NAMESPACE" patch kubernetescluster "$CLUSTER" --type=merge -p '{"metadata":{"finalizers":null}}'
	fi
	k delete namespace "$NAMESPACE" --ignore-not-found
	k delete kubernetesclusterclass "$CLASS" --ignore-not-found
}

case "${1:-}" in
apply) cmd_apply ;;
upgrade) cmd_upgrade "${2:-}" ;;
delete) cmd_delete ;;
*)
	usage
	exit 1
	;;
esac
