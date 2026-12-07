// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package queuestorage // import "github.com/open-telemetry/opentelemetry-collector-contrib/extension/storage/queuestorage"

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"go.etcd.io/bbolt"
	berrors "go.etcd.io/bbolt/errors"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.uber.org/zap"
)

// segmentRegistry owns the segment files and the key -> segment index.
//
// Every Set goes to the write segment (highest id); a re-Set also deletes the copy in
// the older segment. The index is authoritative: a segment is removed once no index
// entry points at it, so leftover data never pins a file. Commit order keeps the index
// from ever pointing at data that isn't there:
//   - write segment data, then index (a crash leaves unindexed keys in the write
//     segment, repaired by reconcileWriteSegment);
//   - index, then older segment data (a crash leaves unreferenced data, removed with its file).
type segmentRegistry struct {
	logger      *zap.Logger
	dir         string
	segments    []*segment // sorted by id; last is the write segment
	byID        map[uint64]*segment
	bboltOpts   bbolt.Options
	segmentSize int64
	maxOpen     int // 0 = unbounded
	openList    []*segment // LRU, most recent first

	index    map[string]*segment
	keyBytes int64 // sum of indexed key lengths, for the compaction heuristic
	meta     *metaStore
}

type queueClient struct {
	logger   *zap.Logger
	registry *segmentRegistry
	mu       sync.Mutex
	closed   bool
}

var (
	_ storage.Client = (*queueClient)(nil)
	_ storage.Walker = (*queueClient)(nil)
)

func newQueueClient(logger *zap.Logger, dir string, segSize int64, maxOpen int, opts bbolt.Options) (*queueClient, error) {
	reg, err := initRegistry(logger, dir, segSize, maxOpen, opts)
	if err != nil {
		return nil, err
	}
	return &queueClient{logger: logger, registry: reg}, nil
}

func initRegistry(logger *zap.Logger, dir string, segmentSize int64, maxOpen int, opts bbolt.Options) (*segmentRegistry, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var ids []uint64
	metaExisted := false
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if entry.Name() == metaFilename {
			metaExisted = true
		}
		if id, ok := parseSegmentID(entry.Name()); ok {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	r := &segmentRegistry{
		logger:      logger,
		dir:         dir,
		byID:        make(map[uint64]*segment),
		bboltOpts:   opts,
		segmentSize: segmentSize,
		maxOpen:     maxOpen,
		index:       make(map[string]*segment),
	}
	if r.meta, err = openMetaStore(dir, opts); err != nil {
		return nil, err
	}

	if len(ids) == 0 {
		seg, err := createSegment(dir, 0, opts)
		if err != nil {
			_ = r.meta.close()
			return nil, err
		}
		r.addSegment(seg)
		r.openList = []*segment{seg}
		// Index entries can't point anywhere: drop them.
		if err := r.loadIndex(true); err != nil {
			_ = r.closeAll()
			return nil, err
		}
		return r, nil
	}

	for _, id := range ids[:len(ids)-1] {
		r.addSegment(&segment{path: filepath.Join(dir, segmentFilename(id)), id: id, opts: opts})
	}
	lastID := ids[len(ids)-1]
	ws, err := openSegment(filepath.Join(dir, segmentFilename(lastID)), lastID, opts, true)
	if err != nil {
		_ = r.meta.close()
		return nil, err
	}
	r.addSegment(ws)
	r.openList = []*segment{ws}

	if err := r.loadIndex(metaExisted); err != nil {
		_ = r.closeAll()
		return nil, err
	}
	return r, nil
}

func (r *segmentRegistry) addSegment(seg *segment) {
	r.segments = append(r.segments, seg)
	r.byID[seg.id] = seg
}

func (r *segmentRegistry) loadIndex(metaExisted bool) error {
	if metaExisted {
		var stale []string
		if err := r.meta.forEach(func(key string, id uint64) {
			if seg, ok := r.byID[id]; ok {
				r.setIndex(key, seg)
			} else {
				stale = append(stale, key)
			}
		}); err != nil {
			return err
		}
		if err := r.meta.apply(nil, stale); err != nil {
			return err
		}
		if err := r.reconcileWriteSegment(); err != nil {
			return err
		}
	} else if err := r.rebuildIndexFromSegments(); err != nil {
		// No meta.db: directory from before the index existed, or the file was lost.
		return err
	}
	r.gcUnreferenced()
	return r.maybeCompactMeta()
}

// reconcileWriteSegment repairs the index after a crash between a write-segment commit
// and the matching index commit. Sets only ever land in the write segment, so scanning
// its keys (bounded by segment_size) finds every unindexed write.
func (r *segmentRegistry) reconcileWriteSegment() error {
	ws := r.writeSegment()
	inWS := make(map[string]struct{})
	if err := ws.forEachKey(func(k []byte) { inWS[string(k)] = struct{}{} }); err != nil {
		return err
	}
	puts := make(map[string]uint64)
	var dels []string
	for k := range inWS {
		// The write segment is newest, so its copy wins over any older one.
		if r.index[k] != ws {
			r.setIndex(k, ws)
			puts[k] = ws.id
		}
	}
	for k, seg := range r.index {
		if seg != ws {
			continue
		}
		if _, ok := inWS[k]; !ok {
			r.unsetIndex(k)
			dels = append(dels, k)
		}
	}
	if len(puts) > 0 || len(dels) > 0 {
		r.logger.Info("queue_storage: repaired index after unclean shutdown",
			zap.Int("added", len(puts)), zap.Int("removed", len(dels)))
	}
	return r.meta.apply(puts, dels)
}

func (r *segmentRegistry) rebuildIndexFromSegments() error {
	r.logger.Info("queue_storage: building index from segment files", zap.Int("segments", len(r.segments)))
	puts := make(map[string]uint64)
	for _, seg := range r.segments {
		if err := r.ensureOpen(seg, false); err != nil {
			return err
		}
		// Iterating in id order makes the newest copy of a duplicated key win.
		if err := seg.forEachKey(func(kb []byte) {
			k := string(kb)
			r.setIndex(k, seg)
			puts[k] = seg.id
		}); err != nil {
			return err
		}
	}
	return r.meta.apply(puts, nil)
}

func (r *segmentRegistry) gcUnreferenced() {
	for _, seg := range append([]*segment(nil), r.segments...) {
		r.gcIfUnreferenced(seg)
	}
}

func (r *segmentRegistry) gcIfUnreferenced(seg *segment) bool {
	if seg == r.writeSegment() || seg.removed || seg.refs > 0 {
		return false
	}
	if err := r.removeSegment(seg); err != nil {
		r.logger.Warn("queue_storage: segment GC failed", zap.String("path", seg.path), zap.Error(err))
	}
	return true
}

func (r *segmentRegistry) setIndex(k string, seg *segment) {
	old, ok := r.index[k]
	if ok {
		if old == seg {
			return
		}
		old.refs--
	} else {
		r.keyBytes += int64(len(k))
	}
	seg.refs++
	r.index[k] = seg
}

func (r *segmentRegistry) unsetIndex(k string) {
	if old, ok := r.index[k]; ok {
		old.refs--
		r.keyBytes -= int64(len(k))
		delete(r.index, k)
	}
}

func (r *segmentRegistry) writeSegment() *segment {
	return r.segments[len(r.segments)-1]
}

func (r *segmentRegistry) ensureOpen(seg *segment, warm bool) error {
	if seg.removed {
		return errors.New("queue_storage: segment was removed")
	}
	if seg.isOpen() {
		r.touchLRU(seg)
		return nil
	}
	if r.maxOpen > 0 && len(r.openList) >= r.maxOpen {
		if evict := r.lruEvictCandidate(); evict != nil {
			if err := evict.close(); err != nil {
				return err
			}
			r.removeFromOpenList(evict)
		}
	}
	if err := seg.reopen(warm); err != nil {
		return err
	}
	r.openList = append([]*segment{seg}, r.openList...)
	return nil
}

func (r *segmentRegistry) lruEvictCandidate() *segment {
	ws := r.writeSegment()
	for i := len(r.openList) - 1; i >= 0; i-- {
		if r.openList[i] != ws {
			return r.openList[i]
		}
	}
	return nil
}

func (r *segmentRegistry) touchLRU(seg *segment) {
	r.removeFromOpenList(seg)
	r.openList = append([]*segment{seg}, r.openList...)
}

func (r *segmentRegistry) removeFromOpenList(seg *segment) {
	for i, s := range r.openList {
		if s == seg {
			r.openList = append(r.openList[:i], r.openList[i+1:]...)
			return
		}
	}
}

func (r *segmentRegistry) rollIfNeeded() error {
	old := r.writeSegment()
	if old.refs == 0 || old.fileSize() < r.segmentSize {
		return nil
	}
	newSeg, err := createSegment(r.dir, old.id+1, r.bboltOpts)
	if err != nil {
		return err
	}
	r.addSegment(newSeg)
	r.openList = append([]*segment{newSeg}, r.openList...)
	// A full but fully-consumed write segment can go right away.
	if r.gcIfUnreferenced(old) {
		return r.maybeCompactMeta()
	}
	// Nothing reads a just-rolled segment until the consumer reaches it, so unmap it now
	// rather than leaving it to the cap; with no cap it would otherwise stay mapped.
	r.removeFromOpenList(old)
	return old.close()
}

func (r *segmentRegistry) removeSegment(seg *segment) error {
	if seg == r.writeSegment() || seg.removed {
		return nil
	}
	r.removeFromOpenList(seg)
	_ = seg.close()
	seg.removed = true
	delete(r.byID, seg.id)
	for i, s := range r.segments {
		if s == seg {
			r.segments = append(r.segments[:i], r.segments[i+1:]...)
			break
		}
	}
	if err := os.Remove(seg.path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// maybeCompactMeta rewrites meta.db once it is much larger than the live index needs,
// e.g. after a large queue drains. bbolt never shrinks a file on its own.
func (r *segmentRegistry) maybeCompactMeta() error {
	size := r.meta.fileSize()
	if size < metaCompactMinSize {
		return nil
	}
	live := r.keyBytes + int64(len(r.index))*metaEntryOverhead
	if size < live*metaCompactRatio {
		return nil
	}
	if err := r.meta.compact(r.index); err != nil {
		return err
	}
	r.logger.Debug("queue_storage: compacted index",
		zap.Int64("before_bytes", size), zap.Int64("after_bytes", r.meta.fileSize()), zap.Int("keys", len(r.index)))
	return nil
}

func (r *segmentRegistry) closeAll() error {
	var errs []error
	for _, seg := range r.segments {
		if err := seg.close(); err != nil {
			errs = append(errs, err)
		}
	}
	if r.meta != nil {
		errs = append(errs, r.meta.close())
	}
	return errors.Join(errs...)
}

// --- storage.Client implementation ---

func (c *queueClient) Get(ctx context.Context, key string) ([]byte, error) {
	op := storage.GetOperation(key)
	if err := c.Batch(ctx, op); err != nil {
		return nil, err
	}
	return op.Value, nil
}

func (c *queueClient) Set(ctx context.Context, key string, value []byte) error {
	return c.Batch(ctx, storage.SetOperation(key, value))
}

func (c *queueClient) Delete(ctx context.Context, key string) error {
	return c.Batch(ctx, storage.DeleteOperation(key))
}

func (c *queueClient) Batch(_ context.Context, ops ...*storage.Operation) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return errors.New("storage is closed")
	}
	return c.batchLocked(ops...)
}

type segGroup struct {
	seg  *segment
	ops  []*storage.Operation
	warm bool
}

func (c *queueClient) batchLocked(ops ...*storage.Operation) error {
	if len(ops) == 0 {
		return nil
	}
	r := c.registry
	ws := r.writeSegment()

	// Route against a pending view so later ops in the batch see earlier ones.
	view := make(map[string]*segment) // nil value = deleted by this batch
	lookup := func(k string) *segment {
		if seg, ok := view[k]; ok {
			return seg
		}
		return r.index[k]
	}
	var groups []*segGroup
	groupOf := make(map[*segment]*segGroup)
	add := func(seg *segment, op *storage.Operation) {
		g := groupOf[seg]
		if g == nil {
			g = &segGroup{seg: seg}
			groupOf[seg] = g
			if seg == ws {
				groups = append([]*segGroup{g}, groups...)
			} else {
				groups = append(groups, g)
			}
		}
		g.warm = g.warm || op.Type == storage.Get
		g.ops = append(g.ops, op)
	}

	for _, op := range ops {
		switch op.Type {
		case storage.Set:
			if old := lookup(op.Key); old != nil && old != ws {
				// Ordered after any earlier Get of this key in the old segment.
				add(old, storage.DeleteOperation(op.Key))
			}
			add(ws, op)
			view[op.Key] = ws
		case storage.Get:
			seg := lookup(op.Key)
			if seg == nil {
				op.Value = nil
				continue
			}
			add(seg, op)
		case storage.Delete:
			if seg := lookup(op.Key); seg != nil {
				add(seg, op)
				view[op.Key] = nil
			}
		default:
			return errors.New("wrong operation type")
		}
	}

	// 1. Write segment data. A failure here leaves no trace: the transaction rolls back.
	if len(groups) > 0 && groups[0].seg == ws {
		if err := execGroup(groups[0]); err != nil {
			return err
		}
		groups = groups[1:]
	}

	// 2. Index, in memory and in meta.db.
	puts := make(map[string]uint64)
	var dels []string
	for k, seg := range view {
		if seg == nil {
			if _, ok := r.index[k]; ok {
				r.unsetIndex(k)
				dels = append(dels, k)
			}
		} else if r.index[k] != seg {
			r.setIndex(k, seg)
			puts[k] = seg.id
		}
	}
	if err := r.meta.apply(puts, dels); err != nil {
		return err
	}

	// 3. Older segments: reads, deletes and removal of superseded copies. If one fails the
	// index already moved on, so its leftover data is unreferenced and goes with its file.
	var openedForWrite []*segment
	for _, g := range groups {
		wasOpen := g.seg.isOpen()
		if err := r.ensureOpen(g.seg, g.warm); err != nil {
			return err
		}
		if !wasOpen && !g.warm {
			openedForWrite = append(openedForWrite, g.seg)
		}
		if err := execGroup(g); err != nil {
			return err
		}
	}

	gcd := false
	for _, g := range groups {
		gcd = r.gcIfUnreferenced(g.seg) || gcd
	}
	// A segment opened only to delete keys (e.g. a superseded qmv0 copy) has no reader
	// waiting on it; close it again so an uncapped registry doesn't keep it mapped.
	for _, seg := range openedForWrite {
		if !seg.removed && seg != r.writeSegment() {
			r.removeFromOpenList(seg)
			_ = seg.close()
		}
	}
	if gcd {
		if err := r.maybeCompactMeta(); err != nil {
			c.logger.Warn("queue_storage: index compaction failed", zap.Error(err))
		}
	}
	if err := r.rollIfNeeded(); err != nil {
		c.logger.Warn("queue_storage: segment roll failed", zap.Error(err))
	}
	return nil
}

func execGroup(g *segGroup) error {
	return normalizeStorageError(g.seg.db.Update(func(tx *bbolt.Tx) error {
		bucket := tx.Bucket(defaultBucket)
		if bucket == nil {
			return errors.New("storage not initialized")
		}
		for _, op := range g.ops {
			switch op.Type {
			case storage.Get:
				if v := bucket.Get([]byte(op.Key)); v != nil {
					op.Value = make([]byte, len(v))
					copy(op.Value, v)
				} else {
					op.Value = nil
				}
			case storage.Set:
				if err := bucket.Put([]byte(op.Key), op.Value); err != nil {
					return err
				}
			case storage.Delete:
				if err := bucket.Delete([]byte(op.Key)); err != nil {
					return err
				}
			}
		}
		return nil
	}))
}

// Walk implements storage.Walker — iterates all segments in id order.
func (c *queueClient) Walk(ctx context.Context, fn storage.WalkFunc) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return errors.New("storage is closed")
	}

	r := c.registry
	var collectedOps []*storage.Operation
	for _, seg := range append([]*segment(nil), r.segments...) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.ensureOpen(seg, true); err != nil {
			return err
		}

		var stopped bool
		err := seg.db.View(func(tx *bbolt.Tx) error {
			bucket := tx.Bucket(defaultBucket)
			if bucket == nil {
				return nil
			}
			cur := bucket.Cursor()
			for k, v := cur.First(); k != nil; k, v = cur.Next() {
				if err := ctx.Err(); err != nil {
					return err
				}
				if r.index[string(k)] != seg {
					continue // unreferenced copy left behind by a crash
				}
				valueCopy := make([]byte, len(v))
				copy(valueCopy, v)

				ops, err := fn(string(k), valueCopy)
				collectedOps = append(collectedOps, ops...)
				if errors.Is(err, storage.SkipAll) {
					stopped = true
					return nil
				}
				if err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		if stopped {
			break
		}
	}

	return c.batchLocked(collectedOps...)
}

func (c *queueClient) Close(_ context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return nil
	}
	c.closed = true
	return c.registry.closeAll()
}

func normalizeStorageError(err error) error {
	if errors.Is(err, berrors.ErrMaxSizeReached) {
		return storage.ErrStorageFull
	}
	return err
}
