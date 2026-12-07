#!/bin/bash
# Random-order read at ~1.9 GiB: queuestorage with max_open_segments unbounded.
set -u
cd /home/ubuntu/loadtest
OUT=/home/ubuntu/loadtest/qb_randdrain.jsonl
LOG=/home/ubuntu/loadtest/qb_randdrain.log
: > "$OUT"; : > "$LOG"
N=11200
log() { echo "$(date +%H:%M:%S) $*" | tee -a "$LOG"; }
drop() { sync; echo 3 | sudo tee /proc/sys/vm/drop_caches > /dev/null; }
run() { # order
  local order=$1 d=/home/ubuntu/loadtest/qbd_queue_$1
  rm -rf "$d"
  for p in fill randdrain; do
    drop
    log "start queue $order max_open=0 $p"
    ./queuebench-linux -backend=queue -phase=$p -dir="$d" -items=$N -item-kb=180 \
      -key-order=$order -max-open=0 -inflight=10 >> "$OUT" 2>> "$LOG" || log "FAIL queue $order $p"
  done
  rm -rf "$d"
}
run seq
log ALLDONE
touch /home/ubuntu/loadtest/RANDDRAIN_DONE
