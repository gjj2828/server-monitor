package main

import (
	"errors"
	bolt "go.etcd.io/bbolt"
	"strings"
	"time"
)

func collectorKey(key string) bool {
	prefix, _, _ := strings.Cut(key, "/")
	return prefix == "retired" || prefix == "closed" || prefix == "seen" || prefix == "node" || prefix == "notify" || prefix == "reported" || prefix == "day"
}

// Import only collector-owned records. Never copy a host's UUID or sampler
// state to a different machine. Retain the larger sequence to avoid collisions.
func (s *Store) importCollector(path string) error {
	db, e := bolt.Open(path, 0400, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if e != nil {
		return e
	}
	defer db.Close()
	return db.View(func(tx *bolt.Tx) error {
		src := tx.Bucket(root)
		if src == nil || src.Get([]byte("node/"+string(src.Get([]byte("id"))))) == nil {
			return errors.New("not a collector backup")
		}
		return s.write(func(dst *bucket) error {
			var keys []string
			if e := dst.ForEach(func(k, _ []byte) error {
				if collectorKey(string(k)) {
					keys = append(keys, string(k))
				}
				return nil
			}); e != nil {
				return e
			}
			for _, k := range keys {
				if e := dst.Delete([]byte(k)); e != nil {
					return e
				}
			}
			if e := dst.SetSequence(max(src.Sequence(), dst.Sequence())); e != nil {
				return e
			}
			if e := src.ForEach(func(k, v []byte) error {
				if collectorKey(string(k)) {
					return dst.Put(k, v)
				}
				return nil
			}); e != nil {
				return e
			}
			return rebuildIndex(dst, s.c.Storage.Limit)
		})
	})
}
