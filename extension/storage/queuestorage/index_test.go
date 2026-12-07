// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package queuestorage

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/bbolt"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.uber.org/zap"
)

const smallSeg = int64(64 * 1024)

func openClient(t *testing.T, dir string) *queueClient {
	t.Helper()
	c, err := newQueueClient(zap.NewNop(), dir, smallSeg, 3, testBBoltOpts())
	require.NoError(t, err)
	return c
}

func segmentFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	var out []string
	for _, e := range entries {
		if _, ok := parseSegmentID(e.Name()); ok {
			out = append(out, e.Name())
		}
	}
	return out
}

// crash drops the client without Close bookkeeping, like a killed process.
func crash(c *queueClient) {
	c.mu.Lock()
	_ = c.registry.closeAll()
	c.closed = true
	c.mu.Unlock()
}

func TestArbitraryKeysAcrossRolls(t *testing.T) {
	dir := t.TempDir()
	c := openClient(t, dir)
	ctx := context.Background()

	payload := make([]byte, 8*1024)
	want := map[string][]byte{}
	for i := range 60 {
		k := fmt.Sprintf("receiver/%d/checkpoint-%x", i%7, i*7919)
		v := append([]byte(k), payload...)
		require.NoError(t, c.Set(ctx, k, v))
		want[k] = v
	}
	require.Greater(t, len(segmentFiles(t, dir)), 1)

	check := func(c *queueClient) {
		for k, v := range want {
			got, err := c.Get(ctx, k)
			require.NoError(t, err)
			assert.Equal(t, v, got, k)
		}
	}
	check(c)
	require.NoError(t, c.Close(ctx))

	c = openClient(t, dir)
	defer func() { require.NoError(t, c.Close(ctx)) }()
	check(c)
}

func TestOutOfOrderNumericKeys(t *testing.T) {
	dir := t.TempDir()
	c := openClient(t, dir)
	defer func() { require.NoError(t, c.Close(context.Background())) }()
	ctx := context.Background()

	keys := rand.New(rand.NewPCG(1, 2)).Perm(80)
	payload := make([]byte, 4*1024)
	for _, k := range keys {
		require.NoError(t, c.Set(ctx, strconv.Itoa(k), append([]byte(strconv.Itoa(k)), payload...)))
	}
	for k := range 80 {
		got, err := c.Get(ctx, strconv.Itoa(k))
		require.NoError(t, err)
		assert.Equal(t, append([]byte(strconv.Itoa(k)), payload...), got)
	}
	for _, k := range keys {
		require.NoError(t, c.Delete(ctx, strconv.Itoa(k)))
	}
	assert.Len(t, segmentFiles(t, dir), 1, "all consumed segments must be removed")
	assert.Empty(t, c.registry.index)
}

func TestGetMissingAndDeleteMissing(t *testing.T) {
	c := newTestClient(t, smallSeg)
	ctx := context.Background()
	v, err := c.Get(ctx, "nope")
	require.NoError(t, err)
	assert.Nil(t, v)
	require.NoError(t, c.Delete(ctx, "nope"))
}

func TestBatchSeesEarlierOps(t *testing.T) {
	c := newTestClient(t, smallSeg)
	ctx := context.Background()
	require.NoError(t, c.Set(ctx, "a", []byte("old")))

	get1 := storage.GetOperation("a")
	get2 := storage.GetOperation("a")
	get3 := storage.GetOperation("a")
	require.NoError(t, c.Batch(ctx,
		get1,
		storage.SetOperation("a", []byte("new")),
		get2,
		storage.DeleteOperation("a"),
		get3,
	))
	assert.Equal(t, []byte("old"), get1.Value)
	assert.Equal(t, []byte("new"), get2.Value)
	assert.Nil(t, get3.Value)
}

// A key in an older segment read and re-Set in the same batch must return the old value.
func TestBatchGetThenReSetAcrossSegments(t *testing.T) {
	dir := t.TempDir()
	c := openClient(t, dir)
	defer func() { require.NoError(t, c.Close(context.Background())) }()
	ctx := context.Background()

	require.NoError(t, c.Set(ctx, "meta", []byte("v1")))
	payload := make([]byte, 8*1024)
	for i := range 20 {
		require.NoError(t, c.Set(ctx, strconv.Itoa(i), payload))
	}
	require.NotSame(t, c.registry.writeSegment(), c.registry.index["meta"])

	get := storage.GetOperation("meta")
	require.NoError(t, c.Batch(ctx, get, storage.SetOperation("meta", []byte("v2"))))
	assert.Equal(t, []byte("v1"), get.Value)

	v, err := c.Get(ctx, "meta")
	require.NoError(t, err)
	assert.Equal(t, []byte("v2"), v)
}

// The persistent queue acks out of order; segments must still be reclaimed.
func TestOutOfOrderAcksReclaimSegments(t *testing.T) {
	dir := t.TempDir()
	c := openClient(t, dir)
	defer func() { require.NoError(t, c.Close(context.Background())) }()
	ctx := context.Background()

	payload := make([]byte, 4*1024)
	const n = 200
	for i := range n {
		require.NoError(t, c.Batch(ctx,
			storage.SetOperation("qmv0", []byte(fmt.Sprintf("wi=%d", i))),
			storage.SetOperation(strconv.Itoa(i), payload),
		))
	}
	peak := len(segmentFiles(t, dir))
	require.Greater(t, peak, 3)

	// Ack in windows of 10, reversed inside each window.
	for base := 0; base < n; base += 10 {
		for i := base + 9; i >= base; i-- {
			require.NoError(t, c.Batch(ctx,
				storage.SetOperation("qmv0", []byte(fmt.Sprintf("ack=%d", i))),
				storage.DeleteOperation(strconv.Itoa(i)),
			))
		}
	}
	assert.LessOrEqual(t, len(segmentFiles(t, dir)), 2)
	assert.Len(t, c.registry.index, 1)
}

// A key that is never touched again keeps its segment alive. Documented limitation.
func TestStrandedKeyPinsSegment(t *testing.T) {
	dir := t.TempDir()
	c := openClient(t, dir)
	defer func() { require.NoError(t, c.Close(context.Background())) }()
	ctx := context.Background()

	require.NoError(t, c.Set(ctx, "checkpoint", []byte("x")))
	payload := make([]byte, 8*1024)
	for i := range 40 {
		require.NoError(t, c.Set(ctx, strconv.Itoa(i), payload))
	}
	for i := range 40 {
		require.NoError(t, c.Delete(ctx, strconv.Itoa(i)))
	}
	files := segmentFiles(t, dir)
	assert.Len(t, files, 2, "segment holding the stranded key plus the write segment")
	assert.Equal(t, segmentFilename(0), files[0])

	require.NoError(t, c.Delete(ctx, "checkpoint"))
	assert.Len(t, segmentFiles(t, dir), 1)
}

func TestRestartRebuildsIndexFromMeta(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	c := openClient(t, dir)

	payload := make([]byte, 4*1024)
	for i := range 100 {
		require.NoError(t, c.Set(ctx, strconv.Itoa(i), payload))
	}
	for i := 0; i < 100; i += 2 {
		require.NoError(t, c.Delete(ctx, strconv.Itoa(i)))
	}
	before := map[string]uint64{}
	for k, seg := range c.registry.index {
		before[k] = seg.id
	}
	require.NoError(t, c.Close(ctx))

	c = openClient(t, dir)
	defer func() { require.NoError(t, c.Close(ctx)) }()
	after := map[string]uint64{}
	for k, seg := range c.registry.index {
		after[k] = seg.id
	}
	assert.Equal(t, before, after)
	assert.LessOrEqual(t, len(c.registry.openList), 1, "restart must not open read segments")
}

// Crash after the write-segment commit but before meta.db: the key exists only in data.
func TestCrashBeforeIndexCommitIsRepaired(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	c := openClient(t, dir)
	require.NoError(t, c.Set(ctx, "kept", []byte("1")))
	ws := c.registry.writeSegment()
	require.NoError(t, ws.db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(defaultBucket).Put([]byte("orphan"), []byte("2"))
	}))
	crash(c)

	c = openClient(t, dir)
	defer func() { require.NoError(t, c.Close(ctx)) }()
	v, err := c.Get(ctx, "orphan")
	require.NoError(t, err)
	assert.Equal(t, []byte("2"), v)
}

// Crash mid re-Set: new copy committed and indexed, old copy not yet deleted.
func TestCrashLeavesSupersededCopy(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	c := openClient(t, dir)

	require.NoError(t, c.Set(ctx, "meta", []byte("v1")))
	payload := make([]byte, 8*1024)
	for i := range 20 {
		require.NoError(t, c.Set(ctx, strconv.Itoa(i), payload))
	}
	r := c.registry
	old := r.index["meta"]
	require.NotSame(t, r.writeSegment(), old)

	// Simulate steps 1 and 2 of a re-Set without step 3.
	require.NoError(t, r.writeSegment().db.Update(func(tx *bbolt.Tx) error {
		return tx.Bucket(defaultBucket).Put([]byte("meta"), []byte("v2"))
	}))
	r.setIndex("meta", r.writeSegment())
	require.NoError(t, r.meta.apply(map[string]uint64{"meta": r.writeSegment().id}, nil))
	crash(c)

	c = openClient(t, dir)
	defer func() { require.NoError(t, c.Close(ctx)) }()
	v, err := c.Get(ctx, "meta")
	require.NoError(t, err)
	assert.Equal(t, []byte("v2"), v)

	var keys []string
	require.NoError(t, c.Walk(ctx, func(k string, _ []byte) ([]*storage.Operation, error) {
		keys = append(keys, k)
		return nil, nil
	}))
	count := 0
	for _, k := range keys {
		if k == "meta" {
			count++
		}
	}
	assert.Equal(t, 1, count, "Walk must skip the superseded copy")

	// Once its real keys are consumed, the leftover copy must not pin the segment.
	for i := range 20 {
		require.NoError(t, c.Delete(ctx, strconv.Itoa(i)))
	}
	_, err = os.Stat(old.path)
	assert.True(t, os.IsNotExist(err), "segment with only unreferenced data must be removed")
}

func TestMissingMetaRebuildsFromSegments(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	c := openClient(t, dir)
	payload := make([]byte, 8*1024)
	for i := range 30 {
		require.NoError(t, c.Set(ctx, strconv.Itoa(i), payload))
	}
	require.NoError(t, c.Set(ctx, "qmv0", []byte("m")))
	require.NoError(t, c.Close(ctx))
	require.NoError(t, os.Remove(filepath.Join(dir, metaFilename)))

	c = openClient(t, dir)
	defer func() { require.NoError(t, c.Close(ctx)) }()
	assert.Len(t, c.registry.index, 31)
	v, err := c.Get(ctx, "qmv0")
	require.NoError(t, err)
	assert.Equal(t, []byte("m"), v)
}

func TestMetaCompactionShrinksFile(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()
	c, err := newQueueClient(zap.NewNop(), dir, 4<<20, 3, testBBoltOpts())
	require.NoError(t, err)
	defer func() { require.NoError(t, c.Close(ctx)) }()

	const n = 200_000
	const chunk = 5_000
	for base := 0; base < n; base += chunk {
		ops := make([]*storage.Operation, 0, chunk)
		for i := base; i < base+chunk; i++ {
			ops = append(ops, storage.SetOperation(strconv.Itoa(i), []byte("x")))
		}
		require.NoError(t, c.Batch(ctx, ops...))
	}
	peak := c.registry.meta.fileSize()
	require.GreaterOrEqual(t, peak, int64(metaCompactMinSize))

	for base := 0; base < n; base += chunk {
		ops := make([]*storage.Operation, 0, chunk)
		for i := base; i < base+chunk; i++ {
			ops = append(ops, storage.DeleteOperation(strconv.Itoa(i)))
		}
		require.NoError(t, c.Batch(ctx, ops...))
	}
	after := c.registry.meta.fileSize()
	t.Logf("meta.db: peak %d bytes, after drain %d bytes", peak, after)
	assert.Less(t, after, peak/4, "meta.db should be compacted after drain")

	// Index survives compaction.
	require.NoError(t, c.Set(ctx, "after", []byte("y")))
	require.NoError(t, c.Close(ctx))
	c, err = newQueueClient(zap.NewNop(), dir, 4<<20, 3, testBBoltOpts())
	require.NoError(t, err)
	v, err := c.Get(ctx, "after")
	require.NoError(t, err)
	assert.Equal(t, []byte("y"), v)
}

func openCount(c *queueClient) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, seg := range c.registry.segments {
		if seg.isOpen() {
			n++
		}
	}
	return n
}

func TestUnboundedFillKeepsOnlyWriteSegmentOpen(t *testing.T) {
	dir := t.TempDir()
	c, err := newQueueClient(zap.NewNop(), dir, smallSeg, 0, testBBoltOpts())
	require.NoError(t, err)
	defer func() { require.NoError(t, c.Close(context.Background())) }()
	ctx := context.Background()

	payload := make([]byte, 8*1024)
	for i := range 80 {
		require.NoError(t, c.Batch(ctx,
			storage.SetOperation("qmv0", []byte(strconv.Itoa(i))),
			storage.SetOperation(strconv.Itoa(i), payload),
		))
	}
	require.Greater(t, len(segmentFiles(t, dir)), 5)
	// Rolled segments are closed; qmv0's re-Set may briefly reopen the previous one.
	assert.LessOrEqual(t, openCount(c), 2)
}

func TestUnboundedFIFODrainStaysBounded(t *testing.T) {
	dir := t.TempDir()
	// Many items per segment, so the ack window (10) spans at most two segments, as with 64MB segments.
	c, err := newQueueClient(zap.NewNop(), dir, 256*1024, 0, testBBoltOpts())
	require.NoError(t, err)
	defer func() { require.NoError(t, c.Close(context.Background())) }()
	ctx := context.Background()

	payload := make([]byte, 1024)
	const n = 3000
	for i := range n {
		require.NoError(t, c.Batch(ctx,
			storage.SetOperation("qmv0", []byte(strconv.Itoa(i))),
			storage.SetOperation(strconv.Itoa(i), payload),
		))
	}
	require.Greater(t, len(segmentFiles(t, dir)), 5)
	maxOpen := 0
	for base := 0; base < n; base += 10 {
		for i := base; i < base+10; i++ {
			get := storage.GetOperation(strconv.Itoa(i))
			require.NoError(t, c.Batch(ctx, storage.SetOperation("qmv0", []byte("r")), get))
			require.Equal(t, payload, get.Value)
			maxOpen = max(maxOpen, openCount(c))
		}
		for i := base + 9; i >= base; i-- {
			require.NoError(t, c.Batch(ctx, storage.SetOperation("qmv0", []byte("a")), storage.DeleteOperation(strconv.Itoa(i))))
			maxOpen = max(maxOpen, openCount(c))
		}
	}
	assert.LessOrEqual(t, maxOpen, 4, "FIFO drain should only hold the write segment and the segments being drained")
}

func TestUnboundedRandomReadsKeepSegmentsOpen(t *testing.T) {
	dir := t.TempDir()
	c, err := newQueueClient(zap.NewNop(), dir, smallSeg, 0, testBBoltOpts())
	require.NoError(t, err)
	defer func() { require.NoError(t, c.Close(context.Background())) }()
	ctx := context.Background()

	payload := make([]byte, 8*1024)
	for i := range 80 {
		require.NoError(t, c.Set(ctx, strconv.Itoa(i), payload))
	}
	segs := len(segmentFiles(t, dir))
	for _, i := range rand.New(rand.NewPCG(3, 4)).Perm(80) {
		_, err := c.Get(ctx, strconv.Itoa(i))
		require.NoError(t, err)
	}
	assert.Equal(t, segs, openCount(c), "with no cap every touched segment stays open")
}

func TestCapStillEvicts(t *testing.T) {
	dir := t.TempDir()
	c, err := newQueueClient(zap.NewNop(), dir, smallSeg, 3, testBBoltOpts())
	require.NoError(t, err)
	defer func() { require.NoError(t, c.Close(context.Background())) }()
	ctx := context.Background()

	payload := make([]byte, 8*1024)
	for i := range 80 {
		require.NoError(t, c.Set(ctx, strconv.Itoa(i), payload))
	}
	for _, i := range rand.New(rand.NewPCG(5, 6)).Perm(80) {
		_, err := c.Get(ctx, strconv.Itoa(i))
		require.NoError(t, err)
		require.LessOrEqual(t, openCount(c), 3)
	}
}
