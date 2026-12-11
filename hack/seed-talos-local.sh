#!/usr/bin/env bash
# Seeds a management cluster (e.g. Kind) with the objects the operator reads
# for the local Talos QEMU rig in test/local: a KubernetesCluster, one Machine
# per control plane node, and the credentials Secret.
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

usage() {
	cat <<EOF
Usage: $(basename "$0") <command>

Commands:
  apply              Create or update the namespace, KubernetesCluster, control
                     plane Machines, and Secret $SECRET
  upgrade [version]  Set spec.data.osVersion (default: the rig's TO)
  delete             Delete the namespace and everything seeded in it

Settings (environment, with defaults):
  SEED_NAMESPACE=$NAMESPACE  SEED_CLUSTER_ID=$CLUSTER_ID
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
	local cps
	read -ra cps <<<"$CP_IPS"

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
      nodePools: []
EOF

	# The rig's kubeconfig and talosconfig may be root-owned files; kubectl
	# only needs to read them.
	k -n "$NAMESPACE" create secret generic "$SECRET" \
		--from-file=talosconfig="$TALOSCONFIG" \
		--from-file=kube.config="$KUBECONFIG" \
		--dry-run=client -o yaml | k apply -f -

	local i name
	for i in "${!cps[@]}"; do
		name="cp-$i"
		k apply -f - <<EOF
apiVersion: vitistack.io/v1alpha1
kind: Machine
metadata:
  name: $name
  namespace: $NAMESPACE
  labels:
    vitistack.io/clusterid: $CLUSTER_ID
    vitistack.io/node-role: control-plane
spec:
  provider: talos
EOF
		k -n "$NAMESPACE" patch machine "$name" --subresource=status --type=merge \
			-p "{\"status\":{\"publicIPAddresses\":[\"${cps[$i]}\"]}}"
	done

	echo "Seeded $NAMESPACE/$CLUSTER_ID with ${#cps[@]} control planes; start an upgrade with: $0 upgrade"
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
