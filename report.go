package main

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

func coverage(seconds float64) string {
	pct := fmt.Sprintf("%.2f", min(seconds/864, 100))
	return strings.TrimSuffix(strings.TrimRight(pct, "0"), ".") + "%"
}

func reportText(b *bucket, day string) (string, error) {
	nodes, e := list[Member](b, "node/", math.MaxInt)
	if e != nil {
		return "", e
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].Node.Name < nodes[j].Node.Name })
	var body strings.Builder
	for _, m := range nodes {
		var d Day
		if e := get(b, "day/"+day+"/"+m.Node.ID, &d); e != nil {
			return "", e
		}
		if d.Date == "" && (date(time.Unix(m.First, 0)) > day || m.Retired != 0 && date(time.Unix(m.Retired, 0)) <= day) {
			continue
		}
		if body.Len() == 0 {
			fmt.Fprintf(&body, "监控日报 %s", day)
		}
		fmt.Fprintf(&body, "\n\n%s", m.Node.Name)
		if m.Retired != 0 && date(time.Unix(m.Retired, 0)) == day {
			body.WriteString("（已退役）")
		}
		if d.Date == "" {
			body.WriteString(" · 缺报")
			continue
		}
		if d.CPUSec == 0 && d.NetSec == 0 {
			body.WriteString(" · 无数据")
			continue
		}
		cpu, network := coverage(d.CPUSec), coverage(d.NetSec)
		if cpu == network {
			fmt.Fprintf(&body, " · 覆盖 %s", cpu)
		} else {
			fmt.Fprintf(&body, "\n覆盖 CPU %s · 网络 %s", cpu, network)
		}
		var alerts []string
		if d.CPUSec == 0 {
			alerts = append(alerts, "CPU 告警 —")
		} else if d.CPUAlerts > 0 {
			alerts = append(alerts, fmt.Sprintf("CPU 告警 %d 次", d.CPUAlerts))
		}
		if d.NetSec == 0 {
			alerts = append(alerts, "网络告警 —")
		} else if d.NetAlerts > 0 {
			alerts = append(alerts, fmt.Sprintf("网络告警 %d 次", d.NetAlerts))
		}
		if len(alerts) > 0 {
			fmt.Fprintf(&body, "\n%s", strings.Join(alerts, " · "))
		}

		cpuPeak, netPeak := "—", "—"
		if d.CPUSec > 0 && d.CPU.At != 0 {
			cpuPeak = fmt.Sprintf("%.1f%%", d.CPU.Max)
		}
		if d.NetSec > 0 && d.Total.At != 0 {
			netPeak = fmt.Sprintf("%.2f Mbps", d.Total.Max)
		}
		fmt.Fprintf(&body, "\n峰值 CPU %s · 峰值网络 %s", cpuPeak, netPeak)
	}
	return body.String(), nil
}

func (s *Store) schedule(now time.Time) error {
	if !s.c.Report.Enabled {
		return nil
	}
	return s.enqueueReport(s.due(now), now, false)
}
func (s *Store) due(now time.Time) string {
	local := now.In(zone)
	if local.Format("15:04") < s.c.Report.Time {
		return date(local.AddDate(0, 0, -2))
	}
	return date(local.AddDate(0, 0, -1))
}
func (s *Store) enqueueReport(day string, now time.Time, force bool) error {
	return s.write(func(b *bucket) error {
		key := "reported/" + day
		if !force && b.Get([]byte(key)) != nil {
			return nil
		}
		text, e := reportText(b, day)
		if e != nil || text == "" {
			return e
		}
		for _, part := range pages(text) {
			if e = s.note(b, Note{Text: part, Report: true, At: now.Unix()}); e != nil {
				return e
			}
		}
		return put(b, key, now.Unix())
	})
}
func pages(s string) []string {
	var out []string
	const limit = 6000
	for len(s) > limit {
		cut := strings.LastIndexByte(s[:limit], '\n')
		if cut < 1 {
			cut = limit
			for s[cut]&0xc0 == 0x80 {
				cut--
			}
		}
		out = append(out, s[:cut])
		s = strings.TrimPrefix(s[cut:], "\n")
	}
	return append(out, s)
}
