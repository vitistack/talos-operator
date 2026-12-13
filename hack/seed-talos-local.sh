#!/usr/bin/env bash
# Seeds a management cluster (e.g. Kind) with the objects the operator reads
# for the local Talos QEMU rig in test/local: a KubernetesCluster whose workers
# talos-operator-v2 manages, one Machine per node, and the credentials Secret.
# See docs/talos-local.md.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
rig="$here/../test/local/talos-local.sh"

NAMESPACE="${SEED_NAMESPACE:-talos-local}"
CLUSTER_ID="${SEED_CLUSTER_ID:-talos-local}"
# The rig's env command exports KUBECONFIG for the Talos cluster itself, so the
# management cluster is never taken from $KUBECONFIG.
MGMT_KUBECONFIG="${SEED_KUBECONFIG:-$HOME/.kube/config}"
MGMT_CONTEXT="${SEED_CONTEXT:-}"
# SECRET_PREFIX is the operator's own setting; run both with the same value.
# The Secret keys must match internal/controller/vitistack.
SECRET="${SECRET_PREFIX:-}$CLUSTER_ID"
# POOL is the node pool every rig worker belongs to.
POOL="${SEED_POOL:-workers}"

usage() {
	cat <<EOF
Usage: $(basename "$0") <command>

Commands:
  apply              Create or update the namespace, KubernetesCluster, control
                     plane and worker Machines, and Secret $SECRET
  upgrade [version]  Set spec.data.osVersion (default: the rig's TO)
  delete             Delete the namespace and everything seeded in it

Settings (environment, with defaults):
  SEED_NAMESPACE=$NAMESPACE  SEED_CLUSTER_ID=$CLUSTER_ID  SEED_POOL=$POOL
  SEED_KUBECONFIG=$MGMT_KUBECONFIG  SEED_CONTEXT=${MGMT_CONTEXT:-<current context>}
  SECRET_PREFIX=${SECRET_PREFIX:-}  (same variable as the operator)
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
		pools="[{name: $POOL, replicas: ${#wrks[@]}, version: \"$K8S\", provider: talos, machineClass: local, autoscaling: {enabled: false, minReplicas: ${#wrks[@]}, maxReplicas: ${#wrks[@]}, scalingRules: []}, metadata: {labels: {}, annotations: {}}, taint: [], storage: []}]"
	fi

	k apply -f - <<EOF
apiVersion: v1
kind: Namespace
metadata:
  name: $NAMESPACE
---
apiVersion: vitistack.io/v1alpha1
kind: KubernetesCluster
metadata:
  name: $CLUSTER_ID
  namespace: $NAMESPACE
  annotations:
    vitistack.io/managed-by: talos-operator-v2
spec:
  data:
    clusterUid: 00000000-0000-0000-0000-000000000001
    clusterId: $CLUSTER_ID
    provider: talos
    datacenter: local
    region: local
    zone: local
    project: local
    workspace: local
    workorder: local
    environment: dev
    networkNamespaceName: $NAMESPACE
  topology:
    version: "$K8S"
    controlplane:
      replicas: ${#cps[@]}
      version: "$K8S"
      provider: talos
      machineClass: local
      metadata: {labels: {}, annotations: {}}
      storage: []
    workers:
      nodePools: $pools
EOF

	# The rig's kubeconfig and talosconfig may be root-owned files; kubectl
	# only needs to read them.
	k -n "$NAMESPACE" create secret generic "$SECRET" \
		--from-file=talosconfig="$TALOSCONFIG" \
		--from-file=kube.config="$KUBECONFIG" \
		--dry-run=client -o yaml | k apply -f -

	local i
	for i in "${!cps[@]}"; do
		seed_machine "cp-$i" control-plane "" "${cps[$i]}"
	done
	for i in "${!wrks[@]}"; do
		seed_machine "wrk-$i" worker "$POOL" "${wrks[$i]}"
	done

	echo "Seeded $NAMESPACE/$CLUSTER_ID with ${#cps[@]} control planes and ${#wrks[@]} workers; start an upgrade with: $0 upgrade"
}

# seed_machine <name> <role> <pool or ""> <ip> creates a Machine and sets the
# IP a machine provider would report.
seed_machine() {
	local name="$1" role="$2" pool="$3" ip="$4"
	k apply -f - <<EOF
apiVersion: vitistack.io/v1alpha1
kind: Machine
metadata:
  name: $name
  namespace: $NAMESPACE
  labels:
    vitistack.io/clusterid: $CLUSTER_ID
    vitistack.io/node-role: $role
  annotations:
    vitistack.io/nodepool: "$pool"
spec:
  provider: talos
EOF
	k -n "$NAMESPACE" patch machine "$name" --subresource=status --type=merge \
		-p "{\"status\":{\"publicIPAddresses\":[\"$ip\"]}}"
}

cmd_upgrade() {
	local version="${1:-}"
	if [[ -z "$version" ]]; then
		load_rig
		version="$TO"
	fi
	target
	k -n "$NAMESPACE" patch kubernetescluster "$CLUSTER_ID" --type=merge \
		-p "{\"spec\":{\"data\":{\"osVersion\":\"$version\"}}}"
}

cmd_delete() {
	target
	# Without a running operator the finalizer would keep the namespace in
	# Terminating forever.
	k -n "$NAMESPACE" delete kubernetescluster "$CLUSTER_ID" --ignore-not-found --wait=false
	if k -n "$NAMESPACE" get kubernetescluster "$CLUSTER_ID" >/dev/null 2>&1; then
		k -n "$NAMESPACE" patch kubernetescluster "$CLUSTER_ID" --type=merge -p '{"metadata":{"finalizers":null}}'
	fi
	k delete namespace "$NAMESPACE" --ignore-not-found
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
