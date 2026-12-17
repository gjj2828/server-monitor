package main

import (
	"bytes"
	"errors"
	"fmt"
	"log"
	"math"
)

// Derived keys, kept in the same transaction as notify/. A queued incident has
// at most one outstanding notification. Each replacement uses a fresh key so
// a late completion of an in-flight request cannot delete its successor.
const (
	duePrefix      = "idx/due/"
	incidentPrefix = "idx/incident/"
	countKey       = "idx/count"
)

func dueKey(n Note) []byte {
	return []byte(fmt.Sprintf("%s%020d/%s", duePrefix, max(n.At, n.RetryAt), n.Key))
}

func deleteNote(b *bucket, key string) error {
	var n Note
	if e := get(b, key, &n); e != nil || n.Key == "" {
		return e
	}
	if n.Group != "" {
		if e := b.Delete([]byte(incidentPrefix + n.Group)); e != nil {
			return e
		}
	}
	if e := b.Delete(dueKey(n)); e != nil {
		return e
	}
	if e := b.Delete([]byte(key)); e != nil {
		return e
	}
	var count int
	if e := get(b, countKey, &count); e != nil {
		return e
	}
	return put(b, countKey, count-1)
}

func indexNote(b *bucket, n Note, limit int) error {
	if n.Group != "" {
		group := []byte(incidentPrefix + n.Group)
		if old := b.Get(group); old != nil {
			if e := deleteNote(b, string(old)); e != nil {
				return e
			}
		}
		if e := b.Put(group, []byte(n.Key)); e != nil {
			return e
		}
	}
	var count int
	if e := get(b, countKey, &count); e != nil {
		return e
	}
	for count >= limit {
		key, _ := b.Cursor().Seek([]byte("notify/"))
		if !bytes.HasPrefix(key, []byte("notify/")) {
			return errors.New("notification index inconsistent")
		}
		log.Print("notification queue full, dropping oldest item")
		if e := deleteNote(b, string(key)); e != nil {
			return e
		}
		count--
	}
	if e := b.Put(dueKey(n), []byte(n.Key)); e != nil {
		return e
	}
	if e := put(b, n.Key, n); e != nil {
		return e
	}
	return put(b, countKey, count+1)
}

// Build from primary records when opening an old database or importing a collector.
func rebuildIndex(b *bucket, limit int) error {
	var keys []string
	cur := b.Cursor()
	for k, _ := cur.Seek([]byte("idx/")); bytes.HasPrefix(k, []byte("idx/")); k, _ = cur.Next() {
		keys = append(keys, string(k))
	}
	for _, k := range keys {
		if e := b.Delete([]byte(k)); e != nil {
			return e
		}
	}
	notes, e := list[Note](b, "notify/", math.MaxInt)
	if e != nil {
		return e
	}
	for _, n := range notes {
		if e := indexNote(b, n, limit); e != nil {
			return e
		}
	}
	return nil
}
