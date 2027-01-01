#!/bin/sh
# CPU masks and NIC order reflect this generator's interrupt placement.
set -eu
: "${GENERATOR:?SSH destination}" "${SERVER_IP:?wired server IP}" "${IFACE:?server NIC}"
: "${PRIMARY:?original generator NIC}" "${SECONDARY:?second generator NIC}"
SERVER=${SERVER:-target/release/uring-kv}
CLIENT=${CLIENT:-target/release/uring-kv}
root=$(mktemp -d target/two-port.XXXXXXXX)
bytes=128
echo "Writing trials to $root"

run_trial() {
  dir="$root/$1-$seed"
  threads=$2
  devices=$3
  shift 3
  python3 -B scripts/remote_bench.py --generator "$GENERATOR" \
    --server-ip "$SERVER_IP" --interface "$IFACE" --receiver-cpu 0 \
    --query-cpus 2 --writer-cpus 4,6,8 --binary "$SERVER" \
    --generator-binary "$CLIENT" --generator-devices "$devices" \
    --bytes "$bytes" --connections 128 --ms 1000 --miss-every 0 \
    --demand poisson --seed "$seed" --generators "$threads" \
    --rates $rates --out "$dir" "$@" > "$dir.log"
  echo "$dir"
}

both="$PRIMARY,$SECONDARY"
for seed in 60510 60511 60512 60513; do
  case "$seed" in
    60510) names="one3 split3 split2 split4";;
    60511) names="split3 split4 one3 split2";;
    60512) names="split4 split2 split3 one3";;
    60513) names="split2 one3 split4 split3";;
  esac
  case "$seed" in
    60510|60512) rates="200000 300000 700000";;
    *) rates="700000 300000 200000";;
  esac
  for name in $names; do
    case "$name" in
      one3) run_trial one3 3 "$PRIMARY" --generator-cpus 1-3;;
      split3) run_trial split3 3 "$both" --generator-cpus 1-3;;
      split2) run_trial split2 2 "$both" --generator-cpus 1,2;;
      split4) run_trial split4 4 "$both";;
    esac
  done
done

# Check the second port alone with its own interrupt CPU left free.
for seed in 60510 60511 60512 60513; do
  case "$seed" in
    60510|60512) rates="200000 300000 700000";;
    *) rates="700000 300000 200000";;
  esac
  run_trial second3 3 "$SECONDARY" --generator-cpus 0-2
done

# Higher bandwidth demand for a before/after switch comparison.
root="$root/large"
mkdir "$root"
bytes=4096
rates=40000
for seed in 60520 60521 60522 60523; do
  case "$seed" in
    60520|60522) names="one3 split3";;
    *) names="split3 one3";;
  esac
  for name in $names; do
    case "$name" in
      one3) run_trial one3 3 "$PRIMARY" --generator-cpus 1-3;;
      split3) run_trial split3 3 "$both" --generator-cpus 1-3;;
    esac
  done
done
