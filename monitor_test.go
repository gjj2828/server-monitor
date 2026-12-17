package main

import (
	"strings"
	"testing"
	"time"
)

func TestIntervals(t *testing.T) {
	c := defaults()
	c.Alert.DailyIn = .01
	b := time.Date(2026, 1, 1, 23, 59, 55, 0, zone)
	p := Reading{At: b, CPU: 100, Idle: 10, Links: map[string]Bytes{"eth0": {}}}
	q := Reading{At: b.Add(10 * time.Second), CPU: 200, Idle: 15, Links: map[string]Bytes{"eth0": {30000000, 20000000}}}
	m := Monitor{}
	done, events := m.step(p, q, c)
	if done == nil || done.In != 15e6 || m.Day.Out != 10e6 || m.Day.CPU.Max != 95 || done.Total.Max != 40 || m.Day.NetSec != 5 || len(events) != 4 {
		t.Fatal(done, m.Day, events)
	}
	r := q
	r.At = r.At.Add(time.Minute)
	r.CPU += 100
	r.Idle += 99
	r.Links = p.Links
	_, events = m.step(q, r, c)
	if len(events) != 0 || m.Day.NetSec != 5 {
		t.Fatal("gap", events)
	}
}
func TestAlertState(t *testing.T) {
	c := defaults()
	c.Alert.RecoverFor = 10 * time.Second
	m := Monitor{}
	p := Reading{At: time.Now().Truncate(time.Hour), CPU: 1, Links: map[string]Bytes{"x": {1000, 0}}}
	for i := 0; i < 4; i++ {
		q := p
		q.At = p.At.Add(time.Second * 10)
		q.CPU += 100
		if i >= 2 {
			q.Idle += 95
		}
		if i == 1 {
			q.Links = map[string]Bytes{"x": {1, 0}}
		}
		_, e := m.step(p, q, c)
		if (len(e) == 1) != (i == 0 || i == 2) {
			t.Fatal(i, e)
		}
		p = q
	}
	if m.Day.NetSec != 30 || m.Day.CPUAlerts != 1 {
		t.Fatal(m)
	}
}
func TestProc(t *testing.T) {
	total, idle, err := cpuCounters(strings.NewReader("cpu  30 0 20 40 10 0 0 0 3 0\n"))
	if total != 100 || idle != 50 || err != nil {
		t.Fatal(total, idle, err)
	}
	if r, e := sample([]string{"lo"}); e != nil || len(r.Links) != 1 {
		t.Fatal(e, r)
	}
}
