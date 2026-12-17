package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	bolt "go.etcd.io/bbolt"
)

type Node struct{ ID, Name string }
type Member struct {
	Node        Node
	First, Last int64
	Seq         uint64
	Down        bool
}
type Packet struct {
	Kind    byte
	ID      uint64
	Node    Node
	Event   Event
	Day     Day
	Created int64
}

const (
	register byte = 3
	ping     byte = 16
	snapshot byte = 32
	final    byte = 33
	alert    byte = 48
	recovery byte = 49
	ack      byte = 64
)

type Note struct {
	Key, Text string
	At        int64
	Report    bool
	Group     string
	RetryAt   int64
	Attempts  int
	BatchID   string
}
type Store struct {
	db *bolt.DB
	c  Config
	Me Node
}
type bucket = bolt.Bucket

var root = []byte("monitor.v1")

func openStore(c Config) (*Store, error) {
	if e := os.MkdirAll(c.Storage.Dir, 0700); e != nil {
		return nil, e
	}
	db, e := bolt.Open(filepath.Join(c.Storage.Dir, "monitor.db"), 0600, &bolt.Options{Timeout: time.Second})
	if e != nil {
		return nil, e
	}
	s := &Store{db: db, c: c}
	e = db.Update(func(tx *bolt.Tx) error {
		b, e := tx.CreateBucketIfNotExists(root)
		if e != nil {
			return e
		}
		s.Me = Node{string(b.Get([]byte("id"))), c.Node}
		if s.Me.ID == "" {
			var raw [16]byte
			rand.Read(raw[:])
			s.Me.ID = hex.EncodeToString(raw[:])
			return b.Put([]byte("id"), []byte(s.Me.ID))
		}
		return nil
	})
	if e != nil {
		db.Close()
		return nil, e
	}
	return s, nil
}
func (s *Store) write(f func(*bucket) error) error {
	return s.db.Update(func(tx *bolt.Tx) error { return f(tx.Bucket(root)) })
}
func (s *Store) view(f func(*bucket) error) error {
	return s.db.View(func(tx *bolt.Tx) error { return f(tx.Bucket(root)) })
}
func put(b *bucket, k string, x any) error {
	v, e := json.Marshal(x)
	if e != nil {
		return e
	}
	return b.Put([]byte(k), v)
}
func get(b *bucket, k string, x any) error {
	if v := b.Get([]byte(k)); v != nil {
		return json.Unmarshal(v, x)
	}
	return nil
}
func list[T any](b *bucket, prefix string, n int) ([]T, error) {
	var a []T
	c := b.Cursor()
	p := []byte(prefix)
	for k, v := c.Seek(p); bytes.HasPrefix(k, p) && len(a) < n; k, v = c.Next() {
		var t T
		if e := json.Unmarshal(v, &t); e != nil {
			return nil, e
		}
		a = append(a, t)
	}
	return a, nil
}
func seqKey(prefix string, id uint64) string { return fmt.Sprintf("%s%020d", prefix, id) }
func bound(b *bucket, prefix string, maxCount int) error {
	c := b.Cursor()
	p := []byte(prefix)
	var keys []string
	for k, _ := c.Seek(p); bytes.HasPrefix(k, p); k, _ = c.Next() {
		keys = append(keys, string(k))
	}
	for len(keys) >= maxCount {
		log.Printf("queue %s full, dropping oldest item", prefix)
		if e := b.Delete([]byte(keys[0])); e != nil {
			return e
		}
		keys = keys[1:]
	}
	return nil
}
func (s *Store) note(b *bucket, n Note) error {
	if e := bound(b, "notify/", s.c.Storage.Limit); e != nil {
		return e
	}
	id, e := b.NextSequence()
	if e != nil {
		return e
	}
	n.Key = seqKey("notify/", id)
	return put(b, n.Key, n)
}
func (s *Store) notes(n int) (out []Note, e error) {
	e = s.view(func(b *bucket) error { var err error; out, err = list[Note](b, "notify/", n); return err })
	return
}
func (s *Store) queue(b *bucket, p Packet, now time.Time) error {
	// Only the newest pending cumulative snapshot is needed for each date.
	if p.Kind == snapshot || p.Kind == final {
		key := "latest/" + p.Day.Date
		if v := b.Get([]byte(key)); v != nil {
			if e := b.Delete(bytes.Clone(v)); e != nil {
				return e
			}
		}
	}
	if e := bound(b, "send/", s.c.Storage.Limit); e != nil {
		return e
	}
	id, e := b.NextSequence()
	if e != nil {
		return e
	}
	p.ID = id
	p.Created = now.Unix()
	key := seqKey("send/", id)
	if p.Kind == snapshot || p.Kind == final {
		if e = b.Put([]byte("latest/"+p.Day.Date), []byte(key)); e != nil {
			return e
		}
	}
	return put(b, key, p)
}
func (s *Store) record(m Monitor, done *Day, events []Event, flush bool, now time.Time) error {
	return s.write(func(b *bucket) error {
		if e := put(b, "monitor", m); e != nil {
			return e
		}
		if done != nil {
			if e := put(b, "local/"+done.Date, done); e != nil {
				return e
			}
			if e := s.queue(b, Packet{Kind: final, Day: *done}, now); e != nil {
				return e
			}
		}
		for _, ev := range events {
			k := alert
			if ev.Recovery {
				k = recovery
			}
			if e := s.queue(b, Packet{Kind: k, Event: ev}, now); e != nil {
				return e
			}
		}
		if flush {
			return s.queue(b, Packet{Kind: snapshot, Day: m.Day}, now)
		}
		return nil
	})
}
func (s *Store) drain(deliver func(Packet) error) error {
	var a []Packet
	if e := s.view(func(b *bucket) error { var e error; a, e = list[Packet](b, "send/", 32); return e }); e != nil {
		return e
	}
	for _, p := range a {
		if !expired(p, time.Now(), s.c) {
			if e := deliver(p); e != nil {
				return e
			}
		}
		if e := s.write(func(b *bucket) error { return b.Delete([]byte(seqKey("send/", p.ID))) }); e != nil {
			return e
		}
	}
	return nil
}
func (s *Store) register(n Node, now time.Time, sequence ...uint64) error {
	raw, e := hex.DecodeString(n.ID)
	if e != nil || len(raw) != 16 || !validName(n.Name) {
		return errors.New("invalid node")
	}
	return s.write(func(b *bucket) error {
		members, e := list[Member](b, "node/", 1025)
		if e != nil {
			return e
		}
		var m Member
		for _, v := range members {
			if v.Node.ID == n.ID {
				m = v
			} else if v.Node.Name == n.Name {
				return errors.New("duplicate node_id")
			}
		}
		if len(sequence) > 0 && sequence[0] < m.Seq {
			return fmt.Errorf("node %q database rolled back (sequence %d < %d)", n.Name, sequence[0], m.Seq)
		}
		if m.First == 0 {
			if len(members) >= 1024 {
				return errors.New("node limit")
			}
			m.First = now.Unix()
			if s.c.Notify.Join && n.ID != s.Me.ID {
				if e = s.note(b, Note{Text: "加入监控 · " + n.Name, At: now.Unix()}); e != nil {
					return e
				}
			}
		}
		m.Node = n
		return s.touch(b, &m, now)
	})
}
func (s *Store) touch(b *bucket, m *Member, now time.Time) error {
	if m.Down && s.c.Notify.Online {
		if e := s.note(b, Note{Text: "恢复连接 · " + m.Node.Name, At: now.Unix()}); e != nil {
			return e
		}
	}
	m.Last = now.Unix()
	m.Down = false
	return put(b, "node/"+m.Node.ID, m)
}
func (s *Store) offline(now time.Time) error {
	return s.write(func(b *bucket) error {
		ms, e := list[Member](b, "node/", 1024)
		if e != nil {
			return e
		}
		for _, m := range ms {
			if m.Down || m.Node.ID == s.Me.ID || now.Sub(time.Unix(m.Last, 0)) < s.c.Notify.Timeout {
				continue
			}
			m.Down = true
			if e = put(b, "node/"+m.Node.ID, m); e != nil {
				return e
			}
			if s.c.Notify.Offline {
				if e = s.note(b, Note{Text: fmt.Sprintf("失联 · %s，上次通信 %s", m.Node.Name, clock(m.Last)), At: now.Unix()}); e != nil {
					return e
				}
			}
		}
		return nil
	})
}
func validNum(v float64) bool { return v >= 0 && v < 1e21 && !math.IsInf(v, 0) }
func validDay(d Day, now time.Time) bool {
	_, e := time.Parse(time.DateOnly, d.Date)
	if e != nil || d.Date > date(now.Add(5*time.Minute)) || d.CPU.Max > 100 || d.CPUSec > 86500 || d.NetSec > 86500 || d.CPUAlerts < 0 || d.NetAlerts < 0 {
		return false
	}
	for _, v := range []float64{d.CPU.Max, d.RX.Max, d.TX.Max, d.Total.Max, d.CPUTime, d.CPUSec, d.NetSec, d.In, d.Out} {
		if !validNum(v) {
			return false
		}
	}
	return true
}
func clock(ts int64) string { return time.Unix(ts, 0).In(zone).Format("15:04:05") }
func eventText(n Node, v Event) string {
	state := "告警"
	if v.Recovery {
		state = "恢复"
	} else if v.Repeat {
		state = "持续告警"
	}
	unit := " Mbps"
	if v.Metric == 0 {
		unit = "%"
	} else if v.Metric >= 4 {
		unit = " GB"
	}
	return fmt.Sprintf("%s · %s · %s %s\n%s %.2f%s，阈值 %.2f%s，持续 %ds", state, n.Name, date(time.Unix(v.At, 0)), clock(v.At), metrics[v.Metric], v.Value, unit, v.Limit, unit, v.At-v.Start)
}

// Seq is a per-node high-water mark. Deliveries are serialized in ascending ID order.
func (s *Store) accept(n Node, p Packet, now time.Time) error {
	return s.write(func(b *bucket) error {
		var m Member
		if e := get(b, "node/"+n.ID, &m); e != nil {
			return e
		}
		if m.Node != n {
			return errors.New("unregistered node")
		}
		if p.Kind == ping {
			return s.touch(b, &m, now)
		}
		if p.ID == 0 {
			return errors.New("missing sequence")
		}
		if p.ID <= m.Seq {
			return nil
		}
		switch p.Kind {
		case snapshot, final:
			d := p.Day
			if !validDay(d, now) || d.Final != (p.Kind == final) {
				return errors.New("invalid snapshot")
			}
			key := "day/" + d.Date + "/" + n.ID
			var prev Day
			if e := get(b, key, &prev); e != nil {
				return e
			}
			if !prev.Final || d.Final {
				if e := put(b, key, d); e != nil {
					return e
				}
			}
		case alert, recovery:
			v := p.Event
			if v.Metric < 0 || v.Metric >= len(metrics) || !validNum(v.Value) || !validNum(v.Limit) || v.Start > v.At || v.Start < 0 || v.At > now.Unix()+300 || v.Recovery != (p.Kind == recovery) {
				return errors.New("invalid event")
			}
			if now.Unix()-v.At <= 86400 {
				note := Note{At: v.At, Text: eventText(n, v), Group: fmt.Sprintf("%s/%d/%d", n.ID, v.Metric, v.Start)}
				if e := s.note(b, note); e != nil {
					return e
				}
			}
		default:
			return errors.New("unexpected message")
		}
		m.Seq = p.ID
		return s.touch(b, &m, now)
	})
}
func expired(p Packet, now time.Time, c Config) bool {
	ttl := int64(c.Storage.Pending) * 86400
	if p.Kind == alert || p.Kind == recovery {
		ttl = 86400
	}
	return now.Unix()-p.Created > ttl
}
func (s *Store) cleanup(now time.Time) error {
	cutoff := date(now.In(zone).AddDate(0, 0, -s.c.Storage.Days))
	return s.write(func(b *bucket) error {
		var del []string
		e := b.ForEach(func(key, v []byte) error {
			k := string(key)
			prefix, id, _ := strings.Cut(k, "/")
			switch prefix {
			case "local", "latest", "day", "reported":
				if strings.Split(id, "/")[0] < cutoff {
					del = append(del, k)
				}
			case "send":
				var p Packet
				if e := json.Unmarshal(v, &p); e != nil {
					return e
				}
				if expired(p, now, s.c) {
					del = append(del, k)
				}
			case "notify":
				var n Note
				if e := json.Unmarshal(v, &n); e != nil {
					return e
				}
				ttl := int64(86400)
				if n.Report {
					ttl *= int64(s.c.Storage.Pending)
				}
				if now.Unix()-n.At > ttl {
					del = append(del, k)
				}
			}
			return nil
		})
		if e != nil {
			return e
		}
		for _, k := range del {
			if e = b.Delete([]byte(k)); e != nil {
				return e
			}
		}
		return nil
	})
}
