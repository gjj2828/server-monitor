package main

import (
	"bufio"
	"errors"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

type Bytes struct{ In, Out uint64 }
type Reading struct {
	At        time.Time
	CPU, Idle uint64
	Links     map[string]Bytes
}

func cpuCounters(r io.Reader) (uint64, uint64, error) {
	sc := bufio.NewScanner(r)
	sc.Scan()
	f := strings.Fields(sc.Text())
	if len(f) < 6 || f[0] != "cpu" {
		return 0, 0, errors.New("missing aggregate CPU")
	}
	var total, idle uint64
	// guest and guest_nice are already included in user and nice.
	for i, s := range f[1:min(9, len(f))] {
		v, e := strconv.ParseUint(s, 10, 64)
		if e != nil {
			return 0, 0, e
		}
		total += v
		if i == 3 || i == 4 {
			idle += v
		}
	}
	return total, idle, nil
}
func route() string {
	for _, v6 := range []bool{false, true} {
		path := "/proc/net/route"
		if v6 {
			path = "/proc/net/ipv6_route"
		}
		b, _ := os.ReadFile(path)
		best := int64(math.MaxInt64)
		name := ""
		for _, line := range strings.Split(string(b), "\n") {
			f := strings.Fields(line)
			if len(f) < 10 {
				continue
			}
			var iface string
			var metric int64
			var e error
			if v6 {
				if f[1] != "00" || f[9] == "lo" {
					continue
				}
				iface = f[9]
				metric, e = strconv.ParseInt(f[5], 16, 64)
			} else {
				if f[1] != "00000000" || f[7] != "00000000" {
					continue
				}
				iface = f[0]
				metric, e = strconv.ParseInt(f[6], 10, 64)
			}
			if e == nil && metric < best {
				best = metric
				name = iface
			}
		}
		if name != "" {
			return name
		}
	}
	return ""
}
func sample(names []string) (Reading, error) {
	r := Reading{At: time.Now()}
	f, e := os.Open("/proc/stat")
	if e != nil {
		return r, e
	}
	r.CPU, r.Idle, e = cpuCounters(f)
	f.Close()
	if e != nil {
		return r, e
	}
	if len(names) == 0 {
		names = []string{route()}
	}
	b, e := os.ReadFile("/proc/net/dev")
	if e != nil {
		return r, e
	}
	all := map[string]Bytes{}
	for _, line := range strings.Split(string(b), "\n") {
		name, s, ok := strings.Cut(line, ":")
		fields := strings.Fields(s)
		if !ok || len(fields) < 9 {
			continue
		}
		a, e1 := strconv.ParseUint(fields[0], 10, 64)
		o, e2 := strconv.ParseUint(fields[8], 10, 64)
		if e1 == nil && e2 == nil {
			all[strings.TrimSpace(name)] = Bytes{a, o}
		}
	}
	links := map[string]Bytes{}
	for _, n := range names {
		v, ok := all[n]
		if !ok {
			return r, errors.New("missing network interface or default route: " + n)
		}
		links[n] = v
	}
	r.Links = links
	return r, nil
}
func delta(p, q Reading) (float64, float64, bool) {
	if len(p.Links) == 0 || len(p.Links) != len(q.Links) {
		return 0, 0, false
	}
	var rx, tx float64
	for n, a := range p.Links {
		b, ok := q.Links[n]
		if !ok || b.In < a.In || b.Out < a.Out {
			return 0, 0, false
		}
		rx += float64(b.In - a.In)
		tx += float64(b.Out - a.Out)
	}
	return rx, tx, true
}
func date(t time.Time) string { return t.In(zone).Format(time.DateOnly) }

type Peak struct {
	Max float64
	At  int64
}

func (p *Peak) add(v float64, t time.Time) {
	if p.At == 0 || v > p.Max {
		p.Max = v
		p.At = t.Unix()
	}
}

type Day struct {
	Date                             string
	CPU, RX, TX, Total               Peak
	CPUTime, CPUSec, NetSec, In, Out float64
	CPUAlerts, NetAlerts             int
	At                               int64
	Final                            bool
	Fired                            [3]bool
}
type Event struct {
	ID               string // Stable across retries, independent of the database sequence.
	Metric           int
	Value, Limit     float64
	At, Start        int64
	Recovery, Repeat bool
}

var metrics = []string{"CPU", "入站速率", "出站速率", "总速率", "每日入站", "每日出站", "每日总量"}

type alarm struct {
	Above, Below float64
	Start, Last  int64
}
type Monitor struct {
	Day    Day
	Alarms [4]alarm
}

func (m *Monitor) roll(at time.Time) *Day {
	d := date(at)
	if m.Day.Date == d {
		return nil
	}
	prev := m.Day
	m.Day = Day{Date: d}
	if prev.Date == "" {
		return nil
	}
	prev.Final = true
	return &prev
}
func (m *Monitor) step(p, q Reading, c Config) (*Day, []Event) {
	var events []Event
	a := c.Alert
	dt := q.At.Sub(p.At)
	good := dt > 0 && dt <= 2*c.Monitor.Interval && q.At.After(p.At)
	cpuOK := good && p.CPU > 0 && q.CPU > p.CPU && q.Idle >= p.Idle && q.Idle-p.Idle <= q.CPU-p.CPU
	rx, tx, ok := delta(p, q)
	netOK := ok && good
	var cpu float64
	if cpuOK {
		cpu = 100 * float64(q.CPU-p.CPU-(q.Idle-p.Idle)) / float64(q.CPU-p.CPU)
	}
	// Attribute an ordinary interval straddling midnight proportionally.
	add := func(start, end time.Time) {
		sec := end.Sub(start).Seconds()
		if sec <= 0 {
			return
		}
		stamp := end.Add(-time.Nanosecond)
		d := &m.Day
		d.At = end.Unix()
		if cpuOK {
			d.CPU.add(cpu, stamp)
			d.CPUTime += cpu * sec
			d.CPUSec += sec
		}
		if !netOK {
			return
		}
		f := sec / dt.Seconds()
		scale := 8 / 1e6 / dt.Seconds()
		d.NetSec += sec
		d.In += rx * f
		d.Out += tx * f
		d.RX.add(rx*scale, stamp)
		d.TX.add(tx*scale, stamp)
		d.Total.add((rx+tx)*scale, stamp)
		for i, v := range []float64{d.In, d.Out, d.In + d.Out} {
			lim := []float64{a.DailyIn, a.DailyOut, a.Daily}[i]
			if lim > 0 && v/1e9 >= lim && !d.Fired[i] {
				d.Fired[i] = true
				d.NetAlerts++
				events = append(events, Event{Metric: i + 4, Value: v / 1e9, Limit: lim, At: stamp.Unix(), Start: stamp.Unix()})
			}
		}
	}
	var done *Day
	if good {
		if m.Day.Date == "" {
			m.roll(p.At)
		}
		start := p.At
		if date(start) != date(q.At) {
			t := q.At.In(zone)
			mid := time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, zone)
			add(start, mid)
			start = mid
		}
		done = m.roll(q.At)
		add(start, q.At)
	} else {
		done = m.roll(q.At)
	}
	for i, limit := range []float64{a.CPU, a.In, a.Out, a.Total} {
		s := &m.Alarms[i]
		if limit == 0 {
			*s = alarm{}
			continue
		}
		if (i == 0 && !cpuOK) || (i > 0 && !netOK) {
			s.Above = 0
			s.Below = 0
			continue
		}
		duration := a.NetFor
		if i == 0 {
			duration = a.CPUFor
		}
		v := []float64{cpu, rx * 8 / 1e6 / dt.Seconds(), tx * 8 / 1e6 / dt.Seconds(), (rx + tx) * 8 / 1e6 / dt.Seconds()}[i]
		now := q.At.Unix()
		ev := Event{Metric: i, Value: v, Limit: limit, At: now, Start: s.Start}
		if v >= limit {
			s.Above += dt.Seconds()
			s.Below = 0
			if s.Start == 0 && s.Above+0.001 >= duration.Seconds() {
				s.Start = q.At.Add(-time.Duration(s.Above * 1e9)).Unix()
				ev.Start = s.Start
				if i == 0 {
					m.Day.CPUAlerts++
				} else {
					m.Day.NetAlerts++
				}
			} else if s.Start != 0 && a.Cooldown > 0 && float64(now-s.Last) >= a.Cooldown.Seconds() {
				ev.Repeat = true
			} else {
				continue
			}
			s.Last = now
			events = append(events, ev)
		} else {
			s.Above = 0
			if v >= limit*a.Ratio || s.Start == 0 {
				s.Below = 0
				continue
			}
			s.Below += dt.Seconds()
			if s.Below+.001 >= a.RecoverFor.Seconds() {
				*s = alarm{}
				if a.Recovery {
					ev.Recovery = true
					events = append(events, ev)
				}
			}
		}
	}
	return done, events
}
