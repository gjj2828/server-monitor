package main

import (
	"context"
	"crypto/tls"
	"log"
	"net"
	"sync"
	"time"
)

func (s *Store) run(parent context.Context, cfg *tls.Config, l net.Listener, f Sender) error {
	ctx, cancel := context.WithCancel(parent)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	var m Monitor
	if e := s.view(func(b *bucket) error { return get(b, "monitor", &m) }); e != nil {
		return e
	}
	c := s.c
	started := time.Now()
	if e := s.cleanup(started); e != nil {
		return e
	}
	prev, e := sample(c.Monitor.Interfaces)
	if e != nil {
		log.Print(e)
	}
	done := m.roll(prev.At)
	for i := range m.Alarms {
		m.Alarms[i].Above = 0
		m.Alarms[i].Below = 0
	}
	if e = s.record(m, done, nil, true, started); e != nil {
		return e
	}
	lastReport := started
	fatal := make(chan error, 1)
	if c.Server {
		if e = s.register(s.Me, started); e != nil {
			return e
		}
		wg.Go(func() { fatal <- s.listen(ctx, l, cfg) })
		if f != nil {
			wg.Go(func() { s.deliver(ctx, f) })
		}
	} else {
		wg.Go(func() { s.connect(ctx, cfg) })
	}
	ticks := time.NewTicker(c.Monitor.Interval)
	defer ticks.Stop()
	seconds := time.NewTicker(time.Second)
	defer seconds.Stop()
	cleanup := time.NewTicker(c.Storage.Cleanup)
	defer cleanup.Stop()
	var scheduled string
	missed := started.In(zone).Format("15:04") >= c.Report.Time
	for {
		select {
		case <-ctx.Done():
			return nil
		case e := <-fatal:
			if ctx.Err() != nil {
				return nil
			}
			return e
		case <-ticks.C:
			next, err := sample(c.Monitor.Interfaces)
			if err != nil {
				log.Print(err)
			}
			finished, events := m.step(prev, next, c)
			flush := finished != nil || next.At.Sub(lastReport) >= c.Network.Report
			if e = s.record(m, finished, events, flush, next.At); e != nil {
				return e
			}
			if flush {
				lastReport = next.At
			}
			prev = next
		case now := <-cleanup.C:
			if e = s.cleanup(now); e != nil {
				return e
			}
		case now := <-seconds.C:
			if !c.Server {
				continue
			}
			if e = s.drain(func(p Packet) error { return s.accept(s.Me, p, now) }); e != nil {
				return e
			}
			if now.Unix()%10 == 0 && now.Sub(started) >= c.Notify.Timeout {
				if e = s.offline(now); e != nil {
					return e
				}
			}
			if scheduled != date(now) && now.In(zone).Format("15:04") >= c.Report.Time && (!missed || now.Sub(started) >= 5*time.Minute) {
				if e = s.schedule(now); e != nil {
					return e
				}
				scheduled = date(now)
			}
		}
	}
}
