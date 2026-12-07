# queuestorage load test

Collector configs, build manifests and scripts used to benchmark queuestorage against
filestorage on a small Linux box (EC2 t3.small, 2GB RAM).

```
configs/
  builder-config-queuestorage.yaml  OCB manifest, collector with queuestorage
  builder-config-filestorage.yaml   OCB manifest, collector with filestorage (baseline)
  config-queuestorage-test.yaml     collector under test: OTLP in, OTLP out to :55555, persistent queue
  config-filestorage-test.yaml      same, with filestorage
  config-*-ec2.yaml                 configs used by the scripts/run-collector-*.sh drivers
  backend-config.yaml               backend sink on :55555 (start it to drain the queue)
scripts/
  monitor.sh                        RSS, disk IOPS/MBps/latency, queue size and segment count every 2s
  run-collector-queuestorage.sh     fill (backend down) -> restart -> drain, for queuestorage
  run-collector-filestorage.sh      same, for filestorage (fill stops at 1.92 GiB to avoid OOM)
  run-queuebench-matrix.sh          storage-level runs with ../cmd/queuebench, both backends
  run-queuebench-random-read.sh     storage-level random-order read, queuestorage unbounded
dist-queuestorage/, dist-filestorage/  generated OCB output
```

## Build

Run OCB from this directory so the manifest paths resolve:

```bash
cd extension/storage/queuestorage/loadtest
go run go.opentelemetry.io/collector/cmd/builder@latest --config configs/builder-config-queuestorage.yaml --skip-compilation
(cd dist-queuestorage && GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o otelcol-queuestorage-linux .)
go run go.opentelemetry.io/collector/cmd/builder@latest --config configs/builder-config-filestorage.yaml --skip-compilation
(cd dist-filestorage && GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o otelcol-filestorage-linux .)
(cd ../cmd/loadgen && GOOS=linux GOARCH=amd64 go build -o loadgen-linux .)
(cd ../cmd/queuebench && GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o queuebench-linux .)
```

## Run

Copy the binaries, `configs/*.yaml` and `scripts/*.sh` into `~/loadtest` on the test box, then:

```bash
./run-collector-queuestorage.sh   # results in ~/loadtest/run_queuestorage/
./run-collector-filestorage.sh    # results in ~/loadtest/run_filestorage/
./run-queuebench-matrix.sh        # results in ~/loadtest/qb_results.jsonl
./run-queuebench-random-read.sh   # results in ~/loadtest/qb_randdrain.jsonl
```

The collector drivers use `sudo` to drop the page cache between phases.
