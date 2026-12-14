#!/usr/bin/env bash
set -euo pipefail

# Shape only the explicitly selected, disposable Compose project's namespace.
if (( $# != 8 )); then
    echo "usage: netem.sh PROJECT CONTAINER INTERFACE SCOPE ACTION DELAY_MS LOSS_PCT RATE_MBIT" >&2
    exit 2
fi
project=$1 container=$2 device=$3 scope=$4 action=$5 delay=$6 loss=$7 rate=$8
[[ "$project" == mos-bench-* && "$device" =~ ^eth[01]$ ]]
[[ "$delay" =~ ^[0-9]+$ && "$loss" =~ ^[0-9]+([.][0-9]+)?$ && "$rate" =~ ^[0-9]+$ ]]
actual=$(docker inspect --format '{{index .Config.Labels "com.docker.compose.project"}}' "$container")
[[ "$actual" == "$project" ]]

docker run --rm -i --cap-add NET_ADMIN --network "container:$container" \
    "${OBJECTSTORE_NET_IMAGE:-objectstore-benchmark-net:local}" sh -es -- \
    "$device" "$scope" "$action" "$delay" "$loss" "$rate" <<'INNER'
device=$1 scope=$2 action=$3 delay=$4 loss=$5 rate=$6
case "$action" in
    clear)
        if tc qdisc show dev "$device" | grep -q '^qdisc prio 1: root'; then
            tc qdisc del dev "$device" root handle 1:
        fi
        exit 0
        ;;
    apply) ;;
    *) exit 2 ;;
esac

# Everything defaults to band 1. Only the specified TCP traffic enters netem.
tc qdisc add dev "$device" root handle 1: prio bands 3 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0
trap 'tc qdisc del dev "$device" root handle 1: 2>/dev/null || true' EXIT
set -- delay "${delay}ms" loss "${loss}%"
if [ "$rate" != 0 ]; then set -- "$@" rate "${rate}mbit"; fi
tc qdisc add dev "$device" parent 1:3 handle 30: netem limit 10000 "$@"
case "$scope" in
    controller-data)
        tc filter add dev "$device" parent 1: protocol ip prio 10 flower ip_proto tcp dst_port 8081 classid 1:3
        ;;
    worker-data)
        tc filter add dev "$device" parent 1: protocol ip prio 10 flower ip_proto tcp src_port 8081 classid 1:3
        ;;
    raft)
        tc filter add dev "$device" parent 1: protocol ip prio 10 flower ip_proto tcp dst_port 9000 classid 1:3
        tc filter add dev "$device" parent 1: protocol ip prio 20 flower ip_proto tcp src_port 9000 classid 1:3
        ;;
    *) exit 2 ;;
esac
tc qdisc show dev "$device"
trap - EXIT
INNER
