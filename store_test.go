package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"net"
	"path/filepath"
	"testing"
	"time"
)

func testStore(t *testing.T, c Config) *Store {
	t.Helper()
	c.Storage.Dir = filepath.Join(t.TempDir(), "data")
	s, e := openStore(c)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { s.db.Close() })
	return s
}
func TestReplay(t *testing.T) {
	c := defaults()
	c.Node = "hk"
	s := testStore(t, c)
	now := time.Now()
	if e := s.register(s.Me, now); e != nil {
		t.Fatal(e)
	}
	p := Packet{Kind: alert, ID: 2, Event: Event{Metric: 0, At: now.Unix(), Start: now.Unix(), Limit: 90, Value: 98}}
	for range 2 {
		if e := s.accept(s.Me, p, now); e != nil {
			t.Fatal(e)
		}
	}
	notes, e := s.notes(10)
	if e != nil || len(notes) != 1 {
		t.Fatal(e, notes)
	}
	if e = s.cleanup(now.Add(48 * time.Hour)); e != nil {
		t.Fatal(e)
	}
	if notes, _ = s.notes(10); len(notes) != 0 {
		t.Fatal(notes)
	}
}
func TestFrames(t *testing.T) {
	b := new(bytes.Buffer)
	p := Packet{Kind: ping, ID: 5}
	if e := sendFrame(b, p); e != nil {
		t.Fatal(e)
	}
	if q, e := readFrame(b); e != nil || q.ID != 5 {
		t.Fatal(q, e)
	}
	b.Write(make([]byte, 20))
	if _, e := readFrame(b); e == nil {
		t.Fatal("invalid header")
	}
}
func TestWire(t *testing.T) {
	c := defaults()
	c.Node = "hk"
	s := testStore(t, c)
	server, agent := identities(t)
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()
	done := make(chan error, 1)
	go func() {
		conn, e := l.Accept()
		if e == nil {
			e = s.serve(context.Background(), tls.Server(conn, server))
		}
		done <- e
	}()
	conn, e := tls.Dial("tcp", l.Addr().String(), agent)
	if e != nil {
		t.Fatal(e)
	}
	if e = exchange(conn, Packet{Kind: register, Node: s.Me}); e != nil {
		t.Fatal(e)
	}
	if e = exchange(conn, Packet{Kind: alert, ID: 1, Event: cpuEvent(time.Now().Add(time.Hour))}); e != errRejected {
		t.Fatal("expected explicit rejection", e)
	}
	if e = exchange(conn, Packet{Kind: alert, ID: 2, Event: cpuEvent(time.Now())}); e != nil {
		t.Fatal(e)
	}
	if e = exchange(conn, Packet{Kind: ping}); e != nil {
		t.Fatal(e)
	}
	conn.Close()
	<-done
}

func TestRollback(t *testing.T) {
	c := defaults()
	c.Node = "HK"
	s := testStore(t, c)
	now := time.Now()
	if e := s.register(s.Me, now); e != nil {
		t.Fatal(e)
	}
	if e := s.accept(s.Me, Packet{Kind: snapshot, ID: 5, Day: Day{Date: date(now)}}, now); e != nil {
		t.Fatal(e)
	}
	if e := s.register(s.Me, now, 4); e != nil {
		t.Fatal("restored node must be able to reconnect", e)
	}
	if e := s.register(s.Me, now, 5); e != nil {
		t.Fatal(e)
	}
}

func TestTransfer(t *testing.T) {
	c := defaults()
	c.Node = "old"
	from := testStore(t, c)
	c.Node = "new"
	to := testStore(t, c)
	now := time.Now()
	for _, n := range []Node{from.Me, to.Me} {
		if e := from.register(n, now); e != nil {
			t.Fatal(e)
		}
	}
	if e := from.write(func(b *bucket) error { return from.note(b, Note{Text: "transfer", At: now.Unix()}) }); e != nil {
		t.Fatal(e)
	}
	before := to.Me.ID
	path := from.db.Path()
	from.db.Close()
	if e := to.importCollector(path); e != nil {
		t.Fatal(e)
	}
	notes, _ := to.notes(2)
	if len(notes) != 1 || notes[0].Text != "transfer" {
		t.Fatal(notes)
	}
	if e := to.view(func(b *bucket) error {
		if string(b.Get([]byte("id"))) != before {
			t.Fatal("local identity overwritten")
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
}
func TestLostACKRestart(t *testing.T) {
	c := defaults()
	c.Node = "agent"
	ag := testStore(t, c)
	s := testStore(t, c)
	now := time.Now()
	if e := s.register(ag.Me, now); e != nil {
		t.Fatal(e)
	}
	if e := ag.record(Monitor{}, nil, []Event{{At: now.Unix(), Start: now.Unix(), Value: 96, Limit: 90}}, false, now); e != nil {
		t.Fatal(e)
	}
	send := func(p Packet) error { return s.accept(ag.Me, p, now) }
	if e := ag.drain(func(p Packet) error {
		if e := send(p); e != nil {
			t.Fatal(e)
		}
		return context.Canceled
	}); e == nil {
		t.Fatal("lost ACK")
	}
	ag.db.Close()
	again, e := openStore(ag.c)
	if e != nil {
		t.Fatal(e)
	}
	defer again.db.Close()
	if e = again.drain(send); e != nil {
		t.Fatal(e)
	}
	if notes, _ := s.notes(10); len(notes) != 1 {
		t.Fatal(notes)
	}
}

func TestFleetLifecycle(t *testing.T) {
	c := defaults()
	c.Node = "local"
	c.Notify.Join = true
	c.Notify.Offline = true
	c.Notify.Online = true
	s := testStore(t, c)
	now := time.Now().In(zone)
	n := Node{ID: "0123456789abcdef0123456789abcdef", Name: "A"}
	if e := s.register(n, now); e != nil {
		t.Fatal(e)
	}
	if e := s.offline(now.Add(6 * time.Minute)); e != nil {
		t.Fatal(e)
	}
	if e := s.offline(now.Add(7 * time.Minute)); e != nil {
		t.Fatal(e)
	}
	pending, e := s.notes(10)
	if e != nil || len(pending) != 2 {
		t.Fatal("expected join and one offline notice", pending, e)
	}
	// Simulate successful delivery before the reconnect.
	must(t, s.write(func(b *bucket) error { return deleteNote(b, pending[1].Key) }))
	if e := s.register(n, now.Add(8*time.Minute)); e != nil {
		t.Fatal(e)
	}
	if notes, e := s.notes(10); len(notes) != 2 || e != nil || notes[1].Text != "恢复连接 · A" {
		t.Fatal(notes, e)
	}
}
func TestDailyCleanup(t *testing.T) {
	c := defaults()
	c.Node = "local"
	s := testStore(t, c)
	now := time.Now()
	if e := s.register(s.Me, now); e != nil {
		t.Fatal(e)
	}
	for i, days := range []int{61, 1} {
		if e := s.accept(s.Me, Packet{Kind: final, ID: uint64(i + 1), Day: Day{Final: true, Date: date(now.AddDate(0, 0, -days))}}, now); e != nil {
			t.Fatal(e)
		}
	}
	if e := s.cleanup(now); e != nil {
		t.Fatal(e)
	}
	if e := s.view(func(b *bucket) error {
		days, e := list[Day](b, "day/", 10)
		if len(days) != 1 || days[0].Date != date(now.AddDate(0, 0, -1)) {
			t.Fatal(days)
		}
		return e
	}); e != nil {
		t.Fatal(e)
	}
}
