// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// queuebench replays the exporterhelper persistent-queue operation pattern against a
// storage backend. Run each phase in its own process so peak RSS is per phase.
//
//	queuebench -backend=queue -phase=fill  -dir=/tmp/qb -items=6000 -item-kb=180
//	queuebench -backend=queue -phase=open  -dir=/tmp/qb
//	queuebench -backend=queue -phase=drain -dir=/tmp/qb -inflight=10
//	queuebench -backend=queue -phase=random -dir=/tmp/qb -reads=2000
package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"syscall"
	"time"

	"go.etcd.io/bbolt"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.uber.org/zap"

	queuestorage "github.com/open-telemetry/opentelemetry-collector-contrib/extension/storage/queuestorage"
)

type batcher interface {
	Batch(ctx context.Context, ops ...*storage.Operation) error
	Close(ctx context.Context) error
}

// fileBackend mirrors filestorage: one bbolt file, same options.
type fileBackend struct{ db *bbolt.DB }

var fileBucket = []byte("default")

func openFile(dir string) (*fileBackend, error) {
	db, err := bbolt.Open(filepath.Join(dir, "single.db"), 0o600, &bbolt.Options{
		Timeout: time.Second, NoSync: true, NoFreelistSync: true, FreelistType: bbolt.FreelistMapType,
	})
	if err != nil {
		return nil, err
	}
	if err := db.Update(func(tx *bbolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists(fileBucket)
		return err
	}); err != nil {
		return nil, err
	}
	return &fileBackend{db: db}, nil
}

func (f *fileBackend) Batch(_ context.Context, ops ...*storage.Operation) error {
	return f.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket(fileBucket)
		for _, op := range ops {
			switch op.Type {
			case storage.Get:
				if v := b.Get([]byte(op.Key)); v != nil {
					op.Value = append([]byte(nil), v...)
				} else {
					op.Value = nil
				}
			case storage.Set:
				if err := b.Put([]byte(op.Key), op.Value); err != nil {
					return err
				}
			case storage.Delete:
				if err := b.Delete([]byte(op.Key)); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (f *fileBackend) Close(context.Context) error { return f.db.Close() }

type result struct {
	Backend      string  `json:"backend"`
	Phase        string  `json:"phase"`
	Items        int     `json:"items"`
	Seconds      float64 `json:"seconds"`
	MBps         float64 `json:"mb_per_s"`
	OpsPerSec    float64 `json:"ops_per_s"`
	P50us        float64 `json:"p50_us"`
	P99us        float64 `json:"p99_us"`
	MaxRSSMB     float64 `json:"max_rss_mb"`
	HeapMB       float64 `json:"heap_inuse_mb"`
	MajFaults    int64   `json:"major_faults"`
	DiskMBBefore float64 `json:"disk_mb_before"`
	DiskMBAfter  float64 `json:"disk_mb_after"`
	MetaMB       float64 `json:"meta_mb"`
	Segments     int     `json:"segments_after"`
	Mismatches   int     `json:"mismatches"`
	KeyOrder     string  `json:"key_order"`
	MaxOpen      int     `json:"max_open"`
	ItemKB       int     `json:"item_kb"`
}

// randomKeys maps write position i to a key from a fixed shuffle, so items are not
// stored in key order. The shuffle is regenerated from the item count in every phase.
var randomKeys bool

func keyMapping(n uint64) func(uint64) uint64 {
	if !randomKeys {
		return func(i uint64) uint64 { return i }
	}
	perm := rand.New(rand.NewPCG(2026, 12)).Perm(int(n))
	return func(i uint64) uint64 { return uint64(perm[i]) }
}

func main() {
	backend := flag.String("backend", "queue", "queue or file")
	phase := flag.String("phase", "fill", "fill, open, drain, randdrain, or random")
	dir := flag.String("dir", "/tmp/queuebench", "data directory")
	items := flag.Int("items", 5000, "items to offer (fill)")
	itemKB := flag.Int("item-kb", 180, "item size in KB (fill)")
	inflight := flag.Int("inflight", 10, "dispatched-but-unacked window; acks complete in reverse within it (drain)")
	reads := flag.Int("reads", 2000, "random Gets (random)")
	segMB := flag.Int64("segment-mb", 64, "segment size in MB (queue)")
	maxOpen := flag.Int("max-open", 0, "max open segments, 0 = unbounded (queue)")
	keyOrder := flag.String("key-order", "seq", "seq: item i is key i; random: item i is key perm[i] of a seeded shuffle")
	flag.Parse()
	if *keyOrder != "seq" && *keyOrder != "random" {
		fail(fmt.Errorf("unknown key-order %q", *keyOrder))
	}
	randomKeys = *keyOrder == "random"

	if err := os.MkdirAll(*dir, 0o750); err != nil {
		fail(err)
	}
	r := result{Backend: *backend, Phase: *phase, DiskMBBefore: dirMB(*dir), KeyOrder: *keyOrder, ItemKB: *itemKB, MaxOpen: *maxOpen}
	faults0 := majorFaults()

	ctx := context.Background()
	start := time.Now()
	c, err := open(*backend, *dir, *segMB, *maxOpen)
	if err != nil {
		fail(err)
	}

	var lat []time.Duration
	var bytes int64
	switch *phase {
	case "fill":
		lat, bytes = fill(ctx, c, *items, *itemKB*1024)
		r.Items = *items
	case "open":
		r.Items = 0
	case "drain":
		var n, bad int
		lat, bytes, n, bad = drain(ctx, c, *inflight)
		r.Items, r.Mismatches = n, bad
	case "randdrain":
		var n, bad int
		lat, bytes, n, bad = randomDrain(ctx, c, *inflight)
		r.Items, r.Mismatches = n, bad
	case "random":
		var bad int
		lat, bytes, bad = random(ctx, c, *reads)
		r.Items, r.Mismatches = *reads, bad
	default:
		fail(fmt.Errorf("unknown phase %q", *phase))
	}
	if err := c.Close(ctx); err != nil {
		fail(err)
	}
	elapsed := time.Since(start)

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	r.Seconds = elapsed.Seconds()
	if bytes > 0 {
		r.MBps = float64(bytes) / (1 << 20) / elapsed.Seconds()
	}
	if len(lat) > 0 {
		r.OpsPerSec = float64(len(lat)) / elapsed.Seconds()
		sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
		r.P50us = us(lat[len(lat)/2])
		r.P99us = us(lat[len(lat)*99/100])
	}
	r.MaxRSSMB = maxRSSMB()
	r.HeapMB = float64(ms.HeapInuse) / (1 << 20)
	r.MajFaults = majorFaults() - faults0
	r.DiskMBAfter = dirMB(*dir)
	if info, err := os.Stat(filepath.Join(*dir, "meta.db")); err == nil {
		r.MetaMB = float64(info.Size()) / (1 << 20)
	}
	r.Segments = countSegments(*dir)

	out, _ := json.Marshal(r)
	fmt.Println(string(out))
}

func open(backend, dir string, segMB int64, maxOpen int) (batcher, error) {
	switch backend {
	case "queue":
		return queuestorage.NewQueueClientForBench(zap.NewNop(), dir, segMB<<20, maxOpen)
	case "file":
		return openFile(dir)
	}
	return nil, fmt.Errorf("unknown backend %q", backend)
}

// meta mirrors the size of the persistent queue's protobuf metadata.
func meta(ri, wi uint64, dispatched []uint64) []byte {
	b := make([]byte, 0, 32+8*len(dispatched))
	b = binary.AppendUvarint(b, ri)
	b = binary.AppendUvarint(b, wi)
	for _, d := range dispatched {
		b = binary.AppendUvarint(b, d)
	}
	return b
}

func payload(i uint64, size int) []byte {
	v := make([]byte, size)
	for off := 0; off+8 <= size; off += 4096 {
		binary.LittleEndian.PutUint64(v[off:], i)
	}
	return v
}

func fill(ctx context.Context, c batcher, n, size int) ([]time.Duration, int64) {
	lat := make([]time.Duration, 0, n)
	var bytes int64
	key := keyMapping(uint64(n))
	for i := range n {
		k := key(uint64(i))
		v := payload(k, size)
		t := time.Now()
		if err := c.Batch(ctx,
			storage.SetOperation("qmv0", meta(0, uint64(i+1), nil)),
			storage.SetOperation(strconv.FormatUint(k, 10), v),
		); err != nil {
			fail(err)
		}
		lat = append(lat, time.Since(t))
		bytes += int64(size)
	}
	return lat, bytes
}

func readWriteIndex(ctx context.Context, c batcher) uint64 {
	op := storage.GetOperation("qmv0")
	if err := c.Batch(ctx, op); err != nil {
		fail(err)
	}
	if op.Value == nil {
		return 0
	}
	_, n := binary.Uvarint(op.Value)
	wi, _ := binary.Uvarint(op.Value[n:])
	return wi
}

// drain dispatches items oldest first and acks them out of order inside a window,
// matching consumers that finish concurrently.
func drain(ctx context.Context, c batcher, window int) ([]time.Duration, int64, int, int) {
	wi := readWriteIndex(ctx, c)
	key := keyMapping(wi)
	lat := make([]time.Duration, 0, wi)
	var bytes int64
	bad := 0
	var pending []uint64
	ack := func() {
		for j := len(pending) - 1; j >= 0; j-- {
			if err := c.Batch(ctx,
				storage.SetOperation("qmv0", meta(pending[j], wi, pending[:j])),
				storage.DeleteOperation(strconv.FormatUint(key(pending[j]), 10)),
			); err != nil {
				fail(err)
			}
		}
		pending = pending[:0]
	}
	for i := uint64(0); i < wi; i++ {
		k := key(i)
		get := storage.GetOperation(strconv.FormatUint(k, 10))
		t := time.Now()
		if err := c.Batch(ctx, storage.SetOperation("qmv0", meta(i+1, wi, append(pending, i))), get); err != nil {
			fail(err)
		}
		lat = append(lat, time.Since(t))
		if len(get.Value) < 8 || binary.LittleEndian.Uint64(get.Value) != k {
			bad++
		}
		bytes += int64(len(get.Value))
		pending = append(pending, i)
		if len(pending) == window {
			ack()
		}
	}
	ack()
	return lat, bytes, int(wi), bad
}

// randomDrain consumes every item once, in a shuffled order, with the same
// dispatch/ack batches as drain. Segments are therefore opened in random order and
// each one only becomes reclaimable after its last item is acked.
func randomDrain(ctx context.Context, c batcher, window int) ([]time.Duration, int64, int, int) {
	wi := readWriteIndex(ctx, c)
	key := keyMapping(wi)
	order := rand.New(rand.NewPCG(99, 1)).Perm(int(wi))
	lat := make([]time.Duration, 0, wi)
	var bytes int64
	bad := 0
	var pending []uint64
	ack := func() {
		for j := len(pending) - 1; j >= 0; j-- {
			if err := c.Batch(ctx,
				storage.SetOperation("qmv0", meta(0, wi, pending[:j])),
				storage.DeleteOperation(strconv.FormatUint(key(pending[j]), 10)),
			); err != nil {
				fail(err)
			}
		}
		pending = pending[:0]
	}
	for _, o := range order {
		i := uint64(o)
		k := key(i)
		get := storage.GetOperation(strconv.FormatUint(k, 10))
		t := time.Now()
		if err := c.Batch(ctx, storage.SetOperation("qmv0", meta(0, wi, append(pending, i))), get); err != nil {
			fail(err)
		}
		lat = append(lat, time.Since(t))
		if len(get.Value) < 8 || binary.LittleEndian.Uint64(get.Value) != k {
			bad++
		}
		bytes += int64(len(get.Value))
		pending = append(pending, i)
		if len(pending) == window {
			ack()
		}
	}
	ack()
	return lat, bytes, int(wi), bad
}

func random(ctx context.Context, c batcher, n int) ([]time.Duration, int64, int) {
	wi := readWriteIndex(ctx, c)
	key := keyMapping(wi)
	rng := rand.New(rand.NewPCG(42, 7))
	lat := make([]time.Duration, 0, n)
	var bytes int64
	bad := 0
	for range n {
		i := key(rng.Uint64N(wi))
		get := storage.GetOperation(strconv.FormatUint(i, 10))
		t := time.Now()
		if err := c.Batch(ctx, get); err != nil {
			fail(err)
		}
		lat = append(lat, time.Since(t))
		if len(get.Value) < 8 || binary.LittleEndian.Uint64(get.Value) != i {
			bad++
		}
		bytes += int64(len(get.Value))
	}
	return lat, bytes, bad
}

func us(d time.Duration) float64 { return float64(d.Nanoseconds()) / 1e3 }

func maxRSSMB() float64 {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	if runtime.GOOS == "darwin" {
		return float64(ru.Maxrss) / (1 << 20) // bytes
	}
	return float64(ru.Maxrss) / (1 << 10) // KB
}

func majorFaults() int64 {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return ru.Majflt
}

func dirMB(dir string) float64 {
	var total int64
	_ = filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			total += info.Size()
		}
		return nil
	})
	return float64(total) / (1 << 20)
}

func countSegments(dir string) int {
	m, _ := filepath.Glob(filepath.Join(dir, "seg_*.db"))
	return len(m)
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "queuebench:", err)
	os.Exit(1)
}
