// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package queuestorage // import "github.com/open-telemetry/opentelemetry-collector-contrib/extension/storage/queuestorage"

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"sort"

	"go.etcd.io/bbolt"
)

const (
	metaFilename = "meta.db"
	// Approximate per-entry bbolt cost on top of the key bytes: 8B value + 16B leaf element header.
	metaEntryOverhead = 24
	// Compact when the file is this many times larger than the estimated live size. bbolt
	// leaves pages ~50% full and doubles the mmap, so steady state sits around 4x; 8x means
	// the index really shrank (e.g. a drained queue).
	metaCompactRatio = 8
	// Never compact files smaller than this; the rewrite isn't worth it.
	metaCompactMinSize = 8 << 20
	metaCompactChunk   = 50_000
)

var metaBucket = []byte("index")

// metaStore persists the key -> segment id index in its own bbolt file.
type metaStore struct {
	path string
	db   *bbolt.DB
	opts bbolt.Options
}

func openMetaStore(dir string, opts bbolt.Options) (*metaStore, error) {
	path := filepath.Join(dir, metaFilename)
	// A leftover temp file means compaction crashed before the rename; the original is intact.
	_ = os.Remove(path + ".tmp")
	m := &metaStore{path: path, opts: opts}
	if err := m.open(); err != nil {
		return nil, err
	}
	return m, nil
}

func (m *metaStore) open() error {
	db, err := bbolt.Open(m.path, 0o600, &m.opts)
	if err != nil {
		return err
	}
	if err := db.Update(func(tx *bbolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists(metaBucket)
		return err
	}); err != nil {
		_ = db.Close()
		return err
	}
	m.db = db
	return nil
}

func encodeSegmentID(id uint64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], id)
	return b[:]
}

func (m *metaStore) forEach(fn func(key string, id uint64)) error {
	return m.db.View(func(tx *bbolt.Tx) error {
		return tx.Bucket(metaBucket).ForEach(func(k, v []byte) error {
			if len(v) != 8 {
				return nil
			}
			fn(string(k), binary.BigEndian.Uint64(v))
			return nil
		})
	})
}

func (m *metaStore) apply(puts map[string]uint64, dels []string) error {
	if len(puts) == 0 && len(dels) == 0 {
		return nil
	}
	if m.db == nil {
		return errors.New("queue_storage: index database is not open")
	}
	return normalizeStorageError(m.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket(metaBucket)
		for k, id := range puts {
			if err := b.Put([]byte(k), encodeSegmentID(id)); err != nil {
				return err
			}
		}
		for _, k := range dels {
			if err := b.Delete([]byte(k)); err != nil {
				return err
			}
		}
		return nil
	}))
}

func (m *metaStore) fileSize() int64 {
	info, err := os.Stat(m.path)
	if err != nil {
		return 0
	}
	return info.Size()
}

// compact rewrites the live index into a fresh file and atomically replaces the old one,
// returning the space bbolt's freelist would otherwise hold forever.
func (m *metaStore) compact(index map[string]*segment) error {
	tmp := m.path + ".tmp"
	_ = os.Remove(tmp)

	keys := make([]string, 0, len(index))
	for k := range index {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	tmpOpts := m.opts
	tmpOpts.NoSync = true
	ndb, err := bbolt.Open(tmp, 0o600, &tmpOpts)
	if err != nil {
		return err
	}
	for start := 0; start == 0 || start < len(keys); start += metaCompactChunk {
		end := min(start+metaCompactChunk, len(keys))
		err = ndb.Update(func(tx *bbolt.Tx) error {
			b, err := tx.CreateBucketIfNotExists(metaBucket)
			if err != nil {
				return err
			}
			// Sorted inserts never split mid-page, so pack leaves fully.
			b.FillPercent = 1.0
			for _, k := range keys[start:end] {
				if err := b.Put([]byte(k), encodeSegmentID(index[k].id)); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			break
		}
	}
	if err == nil {
		err = ndb.Sync()
	}
	if cerr := ndb.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}

	if err := m.db.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	m.db = nil
	renameErr := os.Rename(tmp, m.path)
	if renameErr != nil {
		_ = os.Remove(tmp)
	} else {
		syncDir(filepath.Dir(m.path))
	}
	return errors.Join(renameErr, m.open())
}

func (m *metaStore) close() error {
	if m.db == nil {
		return nil
	}
	err := m.db.Close()
	m.db = nil
	return err
}

func syncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}
