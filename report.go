package main

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

func peak(p Peak) string {
	if p.At == 0 {
		return "—"
	}
	return fmt.Sprintf("%.1f (%s)", p.Max, clock(p.At))
}
func reportText(b *bucket, day string) (string, error) {
	nodes, e := list[Member](b, "node/", 1024)
	if e != nil {
		return "", e
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].Node.Name < nodes[j].Node.Name })
	var body strings.Builder
	var rx, tx float64
	var count, complete, cpuAlerts, netAlerts int
	var peaks [4]Peak
	var owners [4]string
	for _, m := range nodes {
		var d Day
		if e := get(b, "day/"+day+"/"+m.Node.ID, &d); e != nil {
			return "", e
		}
		if d.Date == "" && date(time.Unix(m.First, 0)) > day {
			continue
		}
		count++
		fmt.Fprintf(&body, "\n\n%s · ", m.Node.Name)
		if d.Date == "" {
			body.WriteString("缺报")
			continue
		}
		if d.CPUSec == 0 && d.NetSec == 0 {
			body.WriteString("无数据")
			continue
		}
		if !d.Final {
			fmt.Fprintf(&body, "未结算，截至 %s", clock(d.At))
		} else if d.CPUSec < 86399 || d.NetSec < 86399 {
			body.WriteString("采样不完整")
		} else {
			complete++
			body.WriteString("已结算")
		}
		fmt.Fprintf(&body, " · 覆盖 CPU %.2f%% / 网络 %.2f%%", d.CPUSec/864, d.NetSec/864)
		if d.CPUSec > 0 {
			fmt.Fprintf(&body, "\nCPU 平均 %.1f%%，峰值 %s", d.CPUTime/d.CPUSec, peak(d.CPU))
		} else {
			body.WriteString("\nCPU 无数据")
		}
		if d.NetSec > 0 {
			fmt.Fprintf(&body, "\n峰值 Mbps 入 %s / 出 %s / 总 %s\n流量 GB 入 %.2f / 出 %.2f / 总 %.2f", peak(d.RX), peak(d.TX), peak(d.Total), d.In/1e9, d.Out/1e9, (d.In+d.Out)/1e9)
		} else {
			body.WriteString("\n网络无数据")
		}
		fmt.Fprintf(&body, "\n告警 CPU %d / 网络 %d", d.CPUAlerts, d.NetAlerts)
		rx += d.In
		tx += d.Out
		cpuAlerts += d.CPUAlerts
		netAlerts += d.NetAlerts
		for i, p := range []Peak{d.CPU, d.RX, d.TX, d.Total} {
			if p.At != 0 && (peaks[i].At == 0 || p.Max > peaks[i].Max) {
				peaks[i] = p
				owners[i] = m.Node.Name
			}
		}
	}
	if count == 0 {
		return "", nil
	}
	head := fmt.Sprintf("监控日报 %s · 北京时间\n完整 %d/%d 台，告警 CPU %d / 网络 %d", day, complete, count, cpuAlerts, netAlerts)
	if peaks[3].At != 0 {
		head += fmt.Sprintf("\n已采集流量 GB 入 %.2f / 出 %.2f / 总 %.2f", rx/1e9, tx/1e9, (rx+tx)/1e9)
	}
	for i, p := range peaks {
		if p.At != 0 {
			unit := " Mbps"
			if i == 0 {
				unit = "%"
			}
			head += fmt.Sprintf("\n%s最高 %.1f%s · %s", metrics[i], p.Max, unit, owners[i])
		}
	}
	return head + body.String(), nil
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
