// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package queuestorage // import "github.com/open-telemetry/opentelemetry-collector-contrib/extension/storage/queuestorage"

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"go.etcd.io/bbolt"
)

const (
	segmentFilePrefix = "seg_"
	segmentFileSuffix = ".db"
	segmentIDWidth    = 20 // zero-padded decimal digits for uint64
)

var (
	defaultBucket    = []byte("default")
	prefetchDisabled bool
)

// SetNoPrefetch disables the prefetch optimization (for benchmark comparison).
func SetNoPrefetch(v bool) { prefetchDisabled = v }

// segment wraps a single bbolt database file. Segment IDs increase monotonically
// in creation order, so the highest ID is always the write segment.
type segment struct {
	path string
	id   uint64
	db   *bbolt.DB
	opts bbolt.Options
	// refs is the number of index entries pointing at this segment; 0 means it can be removed.
	refs int64
	// removed guards against reopening (and so recreating) a GC'd file.
	removed bool
}

func segmentFilename(id uint64) string {
	return fmt.Sprintf("%s%0*d%s", segmentFilePrefix, segmentIDWidth, id, segmentFileSuffix)
}

func parseSegmentID(filename string) (uint64, bool) {
	if !strings.HasPrefix(filename, segmentFilePrefix) || !strings.HasSuffix(filename, segmentFileSuffix) {
		return 0, false
	}
	body := filename[len(segmentFilePrefix) : len(filename)-len(segmentFileSuffix)]
	id, err := strconv.ParseUint(body, 10, 64)
	return id, err == nil
}

func createSegment(dir string, id uint64, opts bbolt.Options) (*segment, error) {
	return openSegment(filepath.Join(dir, segmentFilename(id)), id, opts, false)
}

func openSegment(path string, id uint64, opts bbolt.Options, prefetch bool) (*segment, error) {
	if prefetch {
		if info, _ := os.Stat(path); info != nil {
			prefetchFile(path, info.Size())
		}
	}
	db, err := bbolt.Open(path, 0o600, &opts)
	if err != nil {
		return nil, err
	}
	if err := db.Update(func(tx *bbolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists(defaultBucket)
		return err
	}); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &segment{path: path, id: id, db: db, opts: opts}, nil
}

func (s *segment) close() error {
	if s.db == nil {
		return nil
	}
	err := s.db.Close()
	s.db = nil
	return err
}

// reopen opens a closed segment. warm prefetches the file and its B-tree; skip it when
// the caller only deletes keys, since nothing will read the values.
func (s *segment) reopen(warm bool) error {
	if s.db != nil {
		return nil
	}
	if warm {
		// Prefetch BEFORE bbolt.Open so that freelist reconstruction
		// (NoFreelistSync=true) hits cached pages instead of causing
		// thousands of individual mmap page faults.
		prefetchFile(s.path, s.fileSize())
	}
	db, err := bbolt.Open(s.path, 0o600, &s.opts)
	if err != nil {
		return err
	}
	s.db = db
	if warm {
		s.warmIndex()
	}
	return nil
}

// warmIndex touches only branch/leaf pages so later value reads fault on
// sequential overflow pages and benefit from OS readahead.
func (s *segment) warmIndex() {
	if s.db == nil {
		return
	}
	_ = s.forEachKey(func([]byte) {})
}

// forEachKey iterates keys without dereferencing values, so overflow data pages are not faulted in.
func (s *segment) forEachKey(fn func(k []byte)) error {
	return s.db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket(defaultBucket)
		if b == nil {
			return nil
		}
		cur := b.Cursor()
		for k, _ := cur.First(); k != nil; k, _ = cur.Next() {
			fn(k)
		}
		return nil
	})
}

func (s *segment) isOpen() bool {
	return s.db != nil
}

func (s *segment) fileSize() int64 {
	info, err := os.Stat(s.path)
	if err != nil {
		return 0
	}
	return info.Size()
}
