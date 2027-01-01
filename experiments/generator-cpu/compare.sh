#!/bin/sh
# Run from the repository root. This CPU layout is specific to the two test hosts.
set -eu
: "${GENERATOR:?SSH destination}" "${SERVER_IP:?wired server IP}" "${IFACE:?server NIC}"
: "${ORIGINAL:?path to original release binary}"
CURRENT=${CURRENT:-target/release/uring-kv}
root=$(mktemp -d target/generator-cpu.XXXXXXXX)
echo "Writing trials to $root"

trial() {
  name=$1
  workers=$2
  binary=$3
  shift 3
  for demand in poisson combined; do
    if [ "$demand" = poisson ]; then
      rates="$order"
    else
      rates=200000
    fi
    dir="$root/check-$name-$seed-$demand"
    python3 -B scripts/remote_bench.py --generator "$GENERATOR" \
      --server-ip "$SERVER_IP" --interface "$IFACE" \
      --receiver-cpu 0 --query-cpus 2 --writer-cpus 4,6,8 \
      --bytes 128 --connections 128 --ms 1000 --miss-every 0 \
      --binary "$ORIGINAL" --generator-binary "$binary" \
      --seed "$seed" --generators "$workers" --demand "$demand" \
      --rates $rates --out "$dir" "$@" > "$dir.log"
    echo "$dir"
  done
}

# Counterbalance client order and reverse the rate sweep on alternate seeds.
for seed in 60300 60301 60302 60303; do
  case "$seed" in
    60300) names="old4 old3 new4 new3";;
    60301) names="old3 new3 old4 new4";;
    60302) names="new3 new4 old3 old4";;
    60303) names="new4 old4 new3 old3";;
  esac
  case "$seed" in
    60300|60302) order="200000 300000 700000";;
    *) order="700000 300000 200000";;
  esac
  for name in $names; do
    case "$name" in
      old4) trial old4 4 "$ORIGINAL";;
      old3) trial old3 3 "$ORIGINAL" --generator-cpus 1-3;;
      new4) trial new4 4 "$CURRENT";;
      new3) trial new3 3 "$CURRENT" --generator-cpus 1-3;;
    esac
  done
done
