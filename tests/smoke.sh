#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
tmpdir="$(mktemp -d)"
server_pid=""
first_observer_pid=""
late_observer_pid=""
driver_pids=()

cleanup() {
    for pid in "${driver_pids[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    if [[ -n "$first_observer_pid" ]]; then kill "$first_observer_pid" 2>/dev/null || true; fi
    if [[ -n "$late_observer_pid" ]]; then kill "$late_observer_pid" 2>/dev/null || true; fi
    if [[ -n "$server_pid" ]]; then kill "$server_pid" 2>/dev/null || true; fi
    wait 2>/dev/null || true
    rm -rf "$tmpdir"
}
trap cleanup EXIT

port=$((20000 + $$ % 30000))
timeout 30 "$root/race" server 127.0.0.1 "$port" \
    --teams 2 --cars-per-team 2 --lanes 4 --cells 16 --laps 1 \
    --max-rounds 50 --delay-ms 200 --seed 42 --start-order id \
    --startup-timeout 10 --retired-order progress --team-ranking best-car \
    >"$tmpdir/server.log" 2>&1 &
server_pid=$!
sleep 0.2

timeout 30 "$root/race" observer 127.0.0.1 "$port" \
    >"$tmpdir/observer-first.log" 2>&1 &
first_observer_pid=$!
sleep 0.2
timeout 30 "$root/race" driver 127.0.0.1 "$port" 0 --strategy fast \
    >"$tmpdir/driver-0.log" 2>&1 &
driver_pids+=("$!")
timeout 30 "$root/race" driver 127.0.0.1 "$port" 1 --strategy random --seed 7 \
    >"$tmpdir/driver-1.log" 2>&1 &
driver_pids+=("$!")
timeout 30 "$root/race" driver 127.0.0.1 "$port" 2 --strategy fast \
    >"$tmpdir/driver-2.log" 2>&1 &
driver_pids+=("$!")
timeout 30 "$root/race" driver 127.0.0.1 "$port" 3 --strategy random --seed 13 \
    >"$tmpdir/driver-3.log" 2>&1 &
driver_pids+=("$!")

sleep 0.3
kill "$first_observer_pid"
wait "$first_observer_pid" 2>/dev/null || true
first_observer_pid=""
timeout 30 "$root/race" observer 127.0.0.1 "$port" \
    >"$tmpdir/observer-late.log" 2>&1 &
late_observer_pid=$!

wait "$server_pid"
server_pid=""
for pid in "${driver_pids[@]}"; do wait "$pid"; done
driver_pids=()
wait "$late_observer_pid"
late_observer_pid=""

grep -q "ИТОГОВАЯ КЛАССИФИКАЦИЯ" "$tmpdir/server.log"
grep -q "ИТОГОВАЯ КЛАССИФИКАЦИЯ КОМАНД" "$tmpdir/server.log"
grep -q "по лучшему автомобилю" "$tmpdir/server.log"
grep -q "ФИНИШ:" "$tmpdir/server.log"
grep -q "прогресс 16" "$tmpdir/server.log"
if grep -Eq 'прогресс (1[7-9]|[2-9][0-9])([,.]|$)' "$tmpdir/server.log"; then
    echo "A finished car exceeded the configured race distance." >&2
    exit 1
fi
grep -q "Наблюдатель подключен" "$tmpdir/observer-first.log"
grep -q "СНИМОК" "$tmpdir/observer-late.log"
grep -q "ИТОГОВАЯ КЛАССИФИКАЦИЯ" "$tmpdir/observer-late.log"
grep -q "ИТОГОВАЯ КЛАССИФИКАЦИЯ КОМАНД" "$tmpdir/observer-late.log"
for id in 0 1 2 3; do
    grep -q "Гонка завершена; водитель $id отключается." "$tmpdir/driver-$id.log"
done

echo "UDP integration smoke test passed."
