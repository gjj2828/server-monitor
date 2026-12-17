package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func fixture(t *testing.T) (*Store, time.Time) {
	c := defaults()
	c.Node = "collector"
	c.Server = true
	s := testStore(t, c)
	now := time.Now().Truncate(time.Second)
	must(t, s.register(s.Me, now))
	return s, now
}
func must(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}
func cpuEvent(now time.Time) Event {
	return Event{Metric: 0, At: now.Unix(), Start: now.Unix() - 10, Value: 96, Limit: 90}
}

func TestRecoverySupersedesDelayedAlert(t *testing.T) {
	s, now := fixture(t)
	ev := cpuEvent(now)
	must(t, s.accept(s.Me, Packet{Kind: alert, ID: 1, Event: ev}, now))
	other := ev
	other.Metric = 3
	must(t, s.accept(s.Me, Packet{Kind: alert, ID: 2, Event: other}, now))
	var b batch
	for _, d := range []int{5, 10, 20, 40} {
		ts := now.Add(time.Duration(d) * time.Second)
		var e error
		b, e = s.nextBatch(ts)
		must(t, e)
		if len(b.Notes) != 2 {
			t.Fatal("missing batch", b)
		}
		must(t, s.retryBatch(b, ts))
	}
	ev.At += 60
	ev.Value = 10
	ev.Recovery = true
	must(t, s.accept(s.Me, Packet{Kind: recovery, ID: 3, Event: ev}, now.Add(time.Minute)))
	// A late failure for a previous attempt must not restore the closed incident.
	must(t, s.retryBatch(b, now.Add(40*time.Second)))
	early, e := s.nextBatch(now.Add(66 * time.Second))
	must(t, e)
	if len(early.Notes) != 1 || !strings.Contains(early.Text, "恢复") {
		t.Fatal(early)
	}
	notes, e := s.notes(10)
	must(t, e)
	if len(notes) != 2 || strings.Contains(notes[0].Text, "CPU") {
		t.Fatalf("stale or unrelated notification: %v", notes)
	}
}

func TestInvalidTimeDoesNotBlockNextEvent(t *testing.T) {
	s, now := fixture(t)
	a := testStore(t, configForAgent())
	must(t, s.register(a.Me, now))
	late := now.Add(time.Hour)
	must(t, a.record(Monitor{}, nil, []Event{cpuEvent(late), cpuEvent(now)}, false, late))
	send := func(p Packet) error { return s.accept(a.Me, p, now) }
	must(t, a.drain(send))
	n, e := s.notes(3)
	must(t, e)
	if len(n) != 1 {
		t.Fatal(n)
	}
	must(t, a.view(func(b *bucket) error {
		bad, e := list[Packet](b, "rejected/", 2)
		if len(bad) != 1 || bad[0].Event.At != late.Unix() {
			t.Fatal(bad)
		}
		return e
	}))
	must(t, a.cleanup(now.Add(8*24*time.Hour)))
	must(t, a.view(func(b *bucket) error {
		bad, e := list[Packet](b, "rejected/", 2)
		if len(bad) != 0 {
			t.Fatal(bad)
		}
		return e
	}))
}
func configForAgent() Config { c := defaults(); c.Node = "agent"; return c }

func TestRollbackDoesNotLoseAlert(t *testing.T) {
	s, now := fixture(t)
	a := testStore(t, configForAgent())
	must(t, s.register(a.Me, now))
	prev := Day{Date: date(now), At: now.Unix(), CPUSec: 240}
	must(t, s.accept(a.Me, Packet{Kind: snapshot, ID: 10, Day: prev}, now))
	must(t, a.write(func(b *bucket) error { return b.SetSequence(8) }))
	must(t, a.record(Monitor{}, nil, []Event{cpuEvent(now)}, false, now))
	must(t, a.record(Monitor{Day: Day{Date: date(now), At: now.Unix() - 90}}, nil, nil, true, now))
	must(t, s.register(a.Me, now, 10))
	send := func(p Packet) error { return s.accept(a.Me, p, now) }
	if e := a.drain(func(p Packet) error { must(t, send(p)); return context.Canceled }); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	must(t, a.drain(send))
	n, e := s.notes(3)
	must(t, e)
	if len(n) != 1 {
		t.Fatal("lost or duplicated alert", n)
	}
	var got Day
	must(t, s.view(func(b *bucket) error { return get(b, "day/"+date(now)+"/"+a.Me.ID, &got) }))
	if got != prev {
		t.Fatal("late snapshot rewrote newer data")
	}
}
func BenchmarkPendingRetry(b *testing.B) {
	c := defaults()
	c.Storage.Dir = b.TempDir()
	s, e := openStore(c)
	if e != nil {
		b.Fatal(e)
	}
	defer s.db.Close()
	now := time.Now()
	e = s.write(func(k *bucket) error {
		for i := 0; i < 10000; i++ {
			if e := s.note(k, Note{At: now.Unix(), RetryAt: now.Unix() + 300, Text: "CPU 告警 95%"}); e != nil {
				return e
			}
		}
		return nil
	})
	if e != nil {
		b.Fatal(e)
	}
	b.ResetTimer()
	for range b.N {
		if n, e := s.nextBatch(now); e != nil || len(n.Notes) != 0 {
			b.Fatal(n, e)
		}
	}
}

func TestRetirement(t *testing.T) {
	s, now := fixture(t)
	old := Node{ID: strings.Repeat("1", 32), Name: "hk"}
	fresh := Node{ID: strings.Repeat("2", 32), Name: "hk"}
	y := now.In(zone).AddDate(0, 0, -1)
	must(t, s.register(old, y))
	must(t, s.accept(old, Packet{Kind: final, ID: 1, Day: Day{Date: date(y), Final: true, CPUSec: 100, CPU: Peak{99, y.Unix()}}}, now))
	if e := s.register(fresh, now); e == nil {
		t.Fatal("name collision not rejected")
	}
	if e := s.retire(s.Me.ID, now); e == nil {
		t.Fatal("retired collector")
	}
	must(t, s.retire(old.ID, now))
	if e := s.register(old, now); e == nil {
		t.Fatal("retired identity rejoined")
	}
	must(t, s.register(fresh, now))
	must(t, s.view(func(b *bucket) error {
		past, e := reportText(b, date(y))
		if e != nil {
			return e
		}
		if !strings.Contains(past, "99.0%") {
			t.Fatal(past)
		}
		today, e := reportText(b, date(now))
		if e != nil {
			return e
		}
		if strings.Count(today, "hk") != 1 {
			t.Fatal(today)
		}
		return nil
	}))
}

func TestIndexReopenAndExpiry(t *testing.T) {
	s, now := fixture(t)
	s.c.Storage.Limit = 2
	for _, text := range []string{"old", "retained", "last"} {
		must(t, s.write(func(b *bucket) error { return s.note(b, Note{Text: text, At: now.Unix()}) }))
	}
	must(t, s.db.Close())
	again, e := openStore(s.c)
	must(t, e)
	defer again.db.Close()
	b, e := again.nextBatch(now.Add(8 * time.Second))
	must(t, e)
	if b.Text != "retained\n\nlast" {
		t.Fatal(b)
	}
	must(t, again.cleanup(now.Add(25*time.Hour)))
	empty, e := again.nextBatch(now.Add(26 * time.Hour))
	must(t, e)
	if len(empty.Notes) > 0 {
		t.Fatal(empty)
	}
}

func TestDelayedMessageSurvivesCollectorMigration(t *testing.T) {
	from, now := fixture(t)
	must(t, from.write(func(b *bucket) error { return from.note(b, Note{At: now.Unix(), Text: "failed alert"}) }))
	first, e := from.nextBatch(now.Add(6 * time.Second))
	must(t, e)
	must(t, from.retryBatch(first, now.Add(6*time.Second)))
	path := from.db.Path()
	must(t, from.db.Close())
	to, _ := fixture(t)
	must(t, to.importCollector(path))
	before, e := to.nextBatch(now.Add(8 * time.Second))
	must(t, e)
	if len(before.Notes) != 0 {
		t.Fatal("retry too soon")
	}
	after, e := to.nextBatch(now.Add(12 * time.Second))
	must(t, e)
	if after.Text != "failed alert" || after.ID != first.ID {
		t.Fatal(after)
	}
}

func TestExpiredIndexIsPruned(t *testing.T) {
	s, now := fixture(t)
	must(t, s.write(func(b *bucket) error { return s.note(b, Note{At: now.Add(-25 * time.Hour).Unix(), Text: "expired"}) }))
	n, e := s.nextBatch(now)
	must(t, e)
	if len(n.Notes) != 0 {
		t.Fatal(n)
	}
	notes, e := s.notes(1)
	must(t, e)
	if len(notes) > 0 {
		t.Fatal("will rescan stale notes every tick")
	}
}
func TestDiscardFutureSnapshot(t *testing.T) {
	s, now := fixture(t)
	p := Packet{Kind: snapshot, ID: 9, Day: Day{Date: date(now), At: now.Add(time.Hour).Unix()}}
	if !errors.Is(s.accept(s.Me, p, now), errRejected) {
		t.Fatal("bad timestamp can block future snapshots")
	}
}
