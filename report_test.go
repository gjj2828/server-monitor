package main

import (
	"fmt"
	"testing"
	"time"
)

func TestCompactReport(t *testing.T) {
	now := time.Date(2026, 2, 2, 6, 0, 0, 0, zone)
	day := "2026-02-01"
	at := now.Add(-12 * time.Hour).Unix()
	for _, format := range []string{"card", "text"} {
		t.Run(format, func(t *testing.T) {
			c := defaults()
			c.Report.Format = format
			s := testStore(t, c)
			days := []Day{
				{Date: day, Final: true, CPUAlerts: 2, NetAlerts: 1, CPU: Peak{96.8, at}, RX: Peak{30, at}, TX: Peak{40, at + 10}, Total: Peak{51.07, at + 20}, CPUSec: 86400, NetSec: 82800, In: 1e9, Out: 2e9},
				{Date: day, Final: true, CPU: Peak{0, at}, CPUSec: 43200},
				{Date: day, Final: true},
				{Date: day, Final: true, CPU: Peak{32.1, at}, Total: Peak{8.2, at}, CPUSec: 86400, NetSec: 86400},
				{Date: day, Final: true, CPUAlerts: 1, CPU: Peak{91.2, at}, Total: Peak{8.2, at}, CPUSec: 86400, NetSec: 86400},
				{Date: day, Final: true, CPU: Peak{32.1, at}, NetAlerts: 3, Total: Peak{28.6, at}, CPUSec: 86400, NetSec: 86400},
			}
			for i, d := range days {
				n := Node{ID: fmt.Sprintf("%032x", i+1), Name: fmt.Sprintf("香港-%02d", i+1)}
				if e := s.register(n, now.Add(-24*time.Hour)); e != nil {
					t.Fatal(e)
				}
				if e := s.accept(n, Packet{Kind: final, ID: 1, Day: d}, now); e != nil {
					t.Fatal(e)
				}
			}
			if e := s.schedule(now); e != nil {
				t.Fatal(e)
			}
			b, e := s.nextBatch(now)
			if e != nil {
				t.Fatal(e)
			}
			want := `监控日报 2026-02-01

香港-01
覆盖 CPU 100% · 网络 95.83%
CPU 告警 2 次 · 网络告警 1 次
峰值 CPU 96.8% · 峰值网络 51.07 Mbps

香港-02
覆盖 CPU 50% · 网络 0%
网络告警 —
峰值 CPU 0.0% · 峰值网络 —

香港-03 · 无数据

香港-04 · 覆盖 100%
峰值 CPU 32.1% · 峰值网络 8.20 Mbps

香港-05 · 覆盖 100%
CPU 告警 1 次
峰值 CPU 91.2% · 峰值网络 8.20 Mbps

香港-06 · 覆盖 100%
网络告警 3 次
峰值 CPU 32.1% · 峰值网络 28.60 Mbps`
			if b.Text != want || b.Card != (format == "card") {
				t.Errorf("unexpected %s report:\n%s", format, b.Text)
			}
		})
	}
}
