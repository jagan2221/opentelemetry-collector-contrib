#!/bin/bash
# Collector load test for queuestorage: fill (backend down) -> restart -> drain (backend up).
# Run on the test box from ~/loadtest with the binaries, configs and monitor.sh copied there.
set -u
cd /home/ubuntu/loadtest
D=/home/ubuntu/loadtest/queue_ec2
R=/home/ubuntu/loadtest/run_queuestorage
TARGET=${TARGET_BYTES:-6732000000} # ~6.27 GiB, the size the previous run reached
rm -rf "$D" "$R"
mkdir -p "$R"
log() { echo "$(date +%H:%M:%S) $*" | tee -a "$R/driver.log"; }
qbytes() { du -sb "$D" 2>/dev/null | cut -f1; }
segs() { find "$D" -name 'seg_*.db' 2>/dev/null | wc -l; }
qsize() { curl -s -m2 localhost:8888/metrics | awk '/^otelcol_exporter_queue_size/ {print $2; exit}'; }

start_collector() { # logfile
  setsid nohup ./otelcol-queuestorage-linux --config config-queuestorage-ec2.yaml > "$1" 2>&1 < /dev/null &
  CPID=$!
}
wait_ready() { # logfile -> sets READY_MS
  local t0=$(date +%s%N)
  for _ in $(seq 1 600); do
    grep -q "Everything is ready" "$1" && break
    sleep 0.1
  done
  READY_MS=$(( ($(date +%s%N) - t0) / 1000000 ))
}

sync; echo 3 | sudo tee /proc/sys/vm/drop_caches > /dev/null

# ---- Phase 1: fill (backend down) ----
log "fill: start"
start_collector "$R/collector-fill.log"
wait_ready "$R/collector-fill.log"
./monitor.sh "$CPID" "$D" > "$R/monitor-fill.log" 2>&1 &
start_loadgen() {
  setsid nohup ./loadgen-linux --endpoint=localhost:4317 --spans=100000000 --workers=4 --queue-size=50000 \
    >> "$R/loadgen.log" 2>&1 < /dev/null &
  LPID=$!
}
start_loadgen
FILL_T0=$(date +%s)
while true; do
  b=$(qbytes); b=${b:-0}
  [ "$b" -ge "$TARGET" ] && break
  kill -0 "$LPID" 2>/dev/null || { log "fill: loadgen finished at bytes=$b, restarting"; start_loadgen; }
  kill -0 "$CPID" 2>/dev/null || { log "fill: collector died"; break; }
  [ $(( $(date +%s) - FILL_T0 )) -ge 3000 ] && { log "fill: timeout"; break; }
  sleep 5
done
kill "$LPID" 2>/dev/null
FILL_T1=$(date +%s)
sleep 10
log "fill: done in $((FILL_T1 - FILL_T0))s bytes=$(qbytes) segs=$(segs) queue_items=$(qsize) oom=$(dmesg 2>/dev/null | grep -ci 'killed process' || true)"
kill -INT "$CPID"; wait "$CPID" 2>/dev/null
sleep 3

# ---- Phase 3: restart with the full queue ----
sync; echo 3 | sudo tee /proc/sys/vm/drop_caches > /dev/null
start_collector "$R/collector-drain.log"
wait_ready "$R/collector-drain.log"
rss=$(awk '/VmRSS/ {print $2}' /proc/$CPID/status)
log "restart: ready in ${READY_MS}ms rss_kb=$rss queue_items=$(qsize)"
./monitor.sh "$CPID" "$D" > "$R/monitor-drain.log" 2>&1 &
sleep 5

# ---- Phase 2: drain (backend up) ----
log "drain: start bytes=$(qbytes) segs=$(segs)"
setsid nohup ./otelcol-queuestorage-linux --config backend-config.yaml > "$R/backend.log" 2>&1 < /dev/null &
BPID=$!
DRAIN_T0=$(date +%s)
while true; do
  q=$(qsize)
  [ "${q:-1}" = "0" ] && break
  kill -0 "$CPID" 2>/dev/null || { log "drain: collector died"; break; }
  [ $(( $(date +%s) - DRAIN_T0 )) -ge 3000 ] && { log "drain: timeout"; break; }
  sleep 2
done
DRAIN_T1=$(date +%s)
sleep 10
log "drain: done in $((DRAIN_T1 - DRAIN_T0))s bytes=$(qbytes) segs=$(segs) queue_items=$(qsize)"
ls -la "$D" >> "$R/driver.log"

kill -INT "$CPID" "$BPID"; wait 2>/dev/null
log "DONE"
touch "$R/DONE"
