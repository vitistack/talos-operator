#!/usr/bin/env bash
# Local Talos cluster on QEMU for experimenting with upgrades.
# See test/local/README.md for the manual upgrade procedure.
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

NAME="${TALOS_LOCAL_NAME:-talos-local}"
FROM="${TALOS_LOCAL_FROM:-v1.13.13}"
TO="${TALOS_LOCAL_TO:-v1.14.8}"
# Talos 1.13 supports Kubernetes 1.31-1.36; talosctl 1.14 defaults to 1.37.
K8S="${TALOS_LOCAL_K8S:-1.36.3}"
CPS="${TALOS_LOCAL_CPS:-3}"
WORKERS="${TALOS_LOCAL_WORKERS:-1}"
CIDR="${TALOS_LOCAL_CIDR:-10.5.0.0/24}"
CPUS="${TALOS_LOCAL_CPUS:-2}"
MEMORY="${TALOS_LOCAL_MEMORY:-4GiB}"
# Empty schematic: vanilla Talos without extensions.
SCHEMATIC="${TALOS_LOCAL_SCHEMATIC:-376567988ad370138ad8b2698212367b8edcb69b5fd68c80be1f2ec7d603b4ba}"
FACTORY="${TALOS_LOCAL_FACTORY:-factory.talos.dev}"
STATE="${TALOS_LOCAL_STATE:-$here/.state}"
# Absolute, because up runs talosctl from inside it.
case "$STATE" in /*) ;; *) STATE="$PWD/$STATE" ;; esac
# VM state holds QEMU's Unix sockets, whose paths must stay under 108 bytes, so it
# can't live deep inside a checkout.
CLUSTERS="${TALOS_LOCAL_CLUSTERS:-$HOME/.talos/clusters}"

TALOSCONFIG_PATH="$STATE/talosconfig"
KUBECONFIG_PATH="$STATE/kubeconfig"
INSTALLER="$FACTORY/metal-installer/$SCHEMATIC"

usage() {
	cat <<EOF
Usage: $(basename "$0") <command>

Commands:
  up       Create the QEMU cluster ($CPS control planes, $WORKERS workers, Talos $FROM)
  down     Destroy the cluster and its state
  status   Show versions, machine stages, etcd and Kubernetes nodes
  env      Print shell exports; use: eval "\$($(basename "$0") env)"

Settings (environment, with defaults):
  TALOS_LOCAL_NAME=$NAME  TALOS_LOCAL_FROM=$FROM  TALOS_LOCAL_TO=$TO
  TALOS_LOCAL_K8S=$K8S  TALOS_LOCAL_CPS=$CPS  TALOS_LOCAL_WORKERS=$WORKERS
  TALOS_LOCAL_CIDR=$CIDR  TALOS_LOCAL_CPUS=$CPUS  TALOS_LOCAL_MEMORY=$MEMORY
  TALOS_LOCAL_SCHEMATIC=$SCHEMATIC
  TALOS_LOCAL_FACTORY=$FACTORY  TALOS_LOCAL_STATE=$STATE
  TALOS_LOCAL_CLUSTERS=$CLUSTERS
EOF
}

die() {
	echo "error: $*" >&2
	exit 1
}

ip_to_int() {
	local IFS=.
	# shellcheck disable=SC2086
	set -- $1
	echo $(((($1 * 256 + $2) * 256 + $3) * 256 + $4))
}

int_to_ip() {
	echo "$(($1 >> 24 & 255)).$(($1 >> 16 & 255)).$(($1 >> 8 & 255)).$(($1 & 255))"
}

# node_ips <offset> <count> prints node IPs. talosctl gives the gateway the
# network address + 1 and nodes + 2 onwards: control planes, then workers.
node_ips() {
	local base ips=() i
	base=$(ip_to_int "${CIDR%/*}")
	for ((i = 0; i < $2; i++)); do
		ips+=("$(int_to_ip $((base + 2 + $1 + i)))")
	done
	echo "${ips[*]}"
}

cp_ips() { node_ips 0 "$CPS"; }
worker_ips() { node_ips "$CPS" "$WORKERS"; }

# own_configs hands the root-written configs to the user, also after a failed
# create, so status and talosctl can still read them.
own_configs() {
	local f
	for f in "$TALOSCONFIG_PATH" "$KUBECONFIG_PATH" "$STATE/controlplane.yaml" "$STATE/worker.yaml"; do
		if sudo test -e "$f"; then
			sudo chown "$(id -u):$(id -g)" "$f"
		fi
	done
}

check_prereqs() {
	command -v talosctl >/dev/null || die "talosctl not found"
	talosctl cluster create qemu --help >/dev/null 2>&1 ||
		die "talosctl has no 'cluster create qemu'; install talosctl v1.14 or later"
	case "$(uname -s)/$(uname -m)" in
	Linux/*)
		[[ -w /dev/kvm ]] || die "/dev/kvm is not writable; enable KVM or add yourself to the kvm group"
		;;
	Darwin/arm64) ;;
	*) die "unsupported platform $(uname -s)/$(uname -m); need Linux with KVM or Apple Silicon" ;;
	esac
	local socket="$CLUSTERS/$NAME/$NAME-controlplane-$CPS.monitor"
	((${#socket} < 108)) ||
		die "QEMU socket path $socket is ${#socket} bytes (max 107); shorten TALOS_LOCAL_CLUSTERS or TALOS_LOCAL_NAME"
}

# bridge_name mirrors talosctl's naming (pkg/provision/providers/vm/network_linux.go).
bridge_name() {
	echo "talos$(printf %s "$NAME" | sha256sum | cut -c1-8)"
}

# firewalld's default zone drops the VMs' DHCP requests (sent from 0.0.0.0), so
# the nodes never get an IP. Trust the bridge for this boot (runtime only).
trust_bridge() {
	systemctl is-active --quiet firewalld 2>/dev/null || return 0
	sudo firewall-cmd --quiet --zone=trusted --add-interface="$(bridge_name)"
}

untrust_bridge() {
	systemctl is-active --quiet firewalld 2>/dev/null || return 0
	sudo firewall-cmd --quiet --zone=trusted --remove-interface="$(bridge_name)" 2>/dev/null || true
}

cmd_up() {
	check_prereqs
	[[ -e "$TALOSCONFIG_PATH" ]] && die "cluster state exists in $STATE; run '$0 down' first"
	mkdir -p "$STATE"
	if [[ "$(uname -s)" == Linux ]]; then
		trust_bridge
	fi

	# QEMU networking needs root. KUBECONFIG keeps talosctl from merging into
	# root's or your own kubeconfig.
	sudo -v
	# talosctl writes the talosconfig minutes before create returns; hand it over
	# as soon as it exists so status works during bring-up. sudo -n never prompts
	# from the background.
	(
		until sudo -n test -e "$TALOSCONFIG_PATH"; do sleep 2; done
		sudo -n chown "$(id -u):$(id -g)" "$TALOSCONFIG_PATH"
	) &
	watcher=$!
	trap 'kill "$watcher" 2>/dev/null || true; own_configs' EXIT
	# talosctl writes controlplane.yaml and worker.yaml, which hold the
	# cluster's secrets, to its working directory.
	cd "$STATE"
	sudo env KUBECONFIG="$KUBECONFIG_PATH" talosctl cluster create qemu \
		--name "$NAME" \
		--state "$CLUSTERS" \
		--talos-version "$FROM" \
		--kubernetes-version "$K8S" \
		--schematic-id "$SCHEMATIC" \
		--controlplanes "$CPS" \
		--workers "$WORKERS" \
		--cidr "$CIDR" \
		--cpus-controlplanes "$CPUS" \
		--memory-controlplanes "$MEMORY" \
		--cpus-workers "$CPUS" \
		--memory-workers "$MEMORY" \
		--talosconfig-destination "$TALOSCONFIG_PATH"

	echo
	echo "Cluster $NAME is up. Next:"
	echo "  eval \"\$($0 env)\""
	echo "  $0 status"
}

cmd_down() {
	if sudo test -d "$CLUSTERS/$NAME"; then
		sudo talosctl cluster destroy --name "$NAME" --state "$CLUSTERS" --force
	fi
	if [[ "$(uname -s)" == Linux ]]; then
		untrust_bridge
	fi
	sudo rm -rf "$STATE"
}

cmd_env() {
	cat <<EOF
export TALOSCONFIG="$TALOSCONFIG_PATH"
export KUBECONFIG="$KUBECONFIG_PATH"
export CP_IPS="$(cp_ips)"
export WORKER_IPS="$(worker_ips)"
export FROM="$FROM"
export TO="$TO"
export K8S="$K8S"
export INSTALLER="$INSTALLER"
EOF
}

cmd_status() {
	[[ -e "$TALOSCONFIG_PATH" ]] || die "no cluster state in $STATE; run '$0 up' first"
	[[ -r "$TALOSCONFIG_PATH" ]] || die "$TALOSCONFIG_PATH is not readable; run: sudo chown $(id -u):$(id -g) $TALOSCONFIG_PATH"
	export TALOSCONFIG="$TALOSCONFIG_PATH" KUBECONFIG="$KUBECONFIG_PATH"

	local cps all
	cps="$(cp_ips | tr ' ' ',')"
	all="$cps"
	if [[ "$WORKERS" -gt 0 ]]; then
		all="$all,$(worker_ips | tr ' ' ',')"
	fi

	echo "== Talos versions"
	talosctl -n "$all" version --short || true
	echo
	echo "== Machine status"
	talosctl -n "$all" get machinestatus || true
	echo
	echo "== etcd (LEADER is a member ID; match it against MEMBER)"
	talosctl -n "$cps" etcd status || true
	echo
	echo "== Kubernetes nodes"
	if [[ ! -e "$KUBECONFIG_PATH" ]]; then
		echo "no kubeconfig; cluster create did not finish"
		return
	fi
	kubectl get nodes -o wide || true
}

case "${1:-}" in
up) cmd_up ;;
down) cmd_down ;;
status) cmd_status ;;
env) cmd_env ;;
*)
	usage
	exit 2
	;;
esac
