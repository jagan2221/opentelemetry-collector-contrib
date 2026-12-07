#!/bin/bash
# Storage-level benchmark (cmd/queuebench): queuestorage vs filestorage, one process per phase,
# page cache dropped before every phase so reads come from disk.
set -u
cd /home/ubuntu/loadtest
OUT=/home/ubuntu/loadtest/qb_results.jsonl
LOG=/home/ubuntu/loadtest/qb_driver.log
: > "$OUT"; : > "$LOG"
KB=180
QITEMS=${QITEMS:-36700}   # ~6.3 GiB at 180KB, same size as the collector test
FITEMS=${FITEMS:-11200}   # ~1.92 GiB, the size the filestorage collector test reached
log() { echo "$(date +%H:%M:%S) $*" | tee -a "$LOG"; }
drop() { sync; echo 3 | sudo tee /proc/sys/vm/drop_caches > /dev/null; }

run() { # backend order items
  local be=$1 order=$2 n=$3 d=/home/ubuntu/loadtest/qb_$1_$2
  rm -rf "$d"
  for p in fill open random drain open; do
    drop
    log "start $be $order $p"
    if ./queuebench-linux -backend=$be -phase=$p -dir="$d" -items=$n -item-kb=$KB -reads=300 \
         -key-order=$order -inflight=10 >> "$OUT" 2>> "$LOG"; then :; else log "FAIL $be $order $p"; fi
  done
  rm -rf "$d"
  log "done $be $order"
}

run queue seq    "$QITEMS"
run queue random "$QITEMS"
run file  seq    "$FITEMS"
run file  random "$FITEMS"
log ALLDONE
touch /home/ubuntu/loadtest/qb_DONE
