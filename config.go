package main

import (
	"errors"
	"fmt"
	"github.com/BurntSushi/toml"
	"math"
	"os"
	"strings"
	"time"
	_ "time/tzdata"
	"unicode"
)

var zone = func() *time.Location {
	z, e := time.LoadLocation("Asia/Shanghai")
	if e != nil {
		panic(e)
	}
	return z
}()

type Config struct {
	Node    string `toml:"node_id"`
	Host    string `toml:"collector"`
	Server  bool   `toml:"is_collector"`
	Monitor struct {
		Interval   time.Duration
		Interfaces []string
	}
	Alert struct {
		CPU        float64       `toml:"cpu_percent"`
		In         float64       `toml:"inbound_mbps"`
		Out        float64       `toml:"outbound_mbps"`
		Total      float64       `toml:"total_mbps"`
		DailyIn    float64       `toml:"daily_inbound_gb"`
		DailyOut   float64       `toml:"daily_outbound_gb"`
		Daily      float64       `toml:"daily_total_gb"`
		CPUFor     time.Duration `toml:"cpu_duration"`
		NetFor     time.Duration `toml:"network_duration"`
		Cooldown   time.Duration
		Recovery   bool
		Ratio      float64       `toml:"recovery_ratio"`
		RecoverFor time.Duration `toml:"recovery_duration"`
	}
	Network struct {
		Port      int
		Heartbeat time.Duration
		Report    time.Duration `toml:"report_interval"`
		DNS       time.Duration `toml:"discovery_interval"`
		Min       time.Duration `toml:"reconnect_min"`
		Max       time.Duration `toml:"reconnect_max"`
	}
	Notify struct {
		Join    bool          `toml:"node_join"`
		Offline bool          `toml:"node_offline"`
		Online  bool          `toml:"node_online"`
		Timeout time.Duration `toml:"offline_timeout"`
		Merge   time.Duration `toml:"merge_window"`
		Second  int           `toml:"max_per_second"`
		Minute  int           `toml:"max_per_minute"`
	}
	Report struct {
		Enabled      bool
		Time, Format string
	}
	Feishu struct {
		App    string `toml:"app_id"`
		Secret string `toml:"app_secret"`
		Open   string `toml:"open_id"`
	}
	Storage struct {
		Dir     string
		Days    int           `toml:"daily_retention_days"`
		Pending int           `toml:"pending_retention_days"`
		Limit   int           `toml:"max_pending_messages"`
		Cleanup time.Duration `toml:"cleanup_interval"`
		Compact bool          `toml:"auto_compact"`
	}
}

func defaults() Config {
	var c Config
	c.Monitor.Interval = 10 * time.Second
	a := &c.Alert
	a.CPU = 90
	a.Total = 20
	a.CPUFor = 10 * time.Second
	a.NetFor = a.CPUFor
	a.Cooldown = 30 * time.Minute
	a.Recovery = true
	a.Ratio = .9
	a.RecoverFor = time.Minute
	n := &c.Network
	n.Port = 29443
	n.Heartbeat = time.Minute
	n.Report = 5 * time.Minute
	n.DNS = time.Minute
	n.Min = 3 * time.Second
	n.Max = time.Minute
	c.Notify.Timeout = 5 * time.Minute
	c.Notify.Merge = 5 * time.Second
	c.Notify.Second = 1
	c.Notify.Minute = 20
	c.Report.Enabled = true
	c.Report.Time = "06:00"
	c.Report.Format = "card"
	c.Storage.Dir = os.Getenv("STATE_DIRECTORY")
	if c.Storage.Dir == "" {
		c.Storage.Dir = "data"
	}
	c.Storage.Days = 60
	c.Storage.Pending = 7
	c.Storage.Limit = 10000
	c.Storage.Cleanup = 24 * time.Hour
	c.Storage.Compact = true
	return c
}
func validName(s string) bool {
	return strings.TrimSpace(s) != "" && len(s) <= 80 && strings.IndexFunc(s, unicode.IsControl) < 0 && !strings.ContainsAny(s, "<>")
}
func readConfig(path string) (Config, error) {
	c := defaults()
	m, e := toml.DecodeFile(path, &c)
	if e != nil {
		return c, e
	}
	if keys := m.Undecoded(); len(keys) > 0 {
		return c, fmt.Errorf("unknown setting %v", keys[0])
	}
	if c.Node == "" {
		c.Node, _ = os.Hostname()
	}
	if !validName(c.Node) || c.Server == (c.Host != "") {
		return c, errors.New("set exactly one of collector and is_collector=true, and a valid node_id")
	}
	if c.Server && (c.Feishu.App == "" || c.Feishu.Secret == "" || c.Feishu.Open == "") {
		return c, errors.New("missing [feishu] credentials")
	}
	if _, e = time.Parse("15:04", c.Report.Time); e != nil || len(c.Report.Time) != 5 || (c.Report.Format != "text" && c.Report.Format != "card") {
		return c, errors.New("invalid report time or format")
	}
	a, n, s := c.Alert, c.Network, c.Storage
	for _, v := range []float64{a.CPU, a.In, a.Out, a.Total, a.DailyIn, a.DailyOut, a.Daily, a.Ratio} {
		if v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
			return c, errors.New("invalid threshold")
		}
	}
	if a.CPU > 100 || a.Ratio <= 0 || a.Ratio > 1 || a.CPUFor < 0 || a.NetFor < 0 || a.RecoverFor < 0 || a.Cooldown < 0 {
		return c, errors.New("invalid alert policy")
	}
	if n.Port < 1 || n.Port > 65535 || n.Max < n.Min || n.Heartbeat >= c.Notify.Timeout || c.Notify.Second < 1 || c.Notify.Minute < 1 || c.Notify.Merge < 0 {
		return c, errors.New("invalid network or notification settings")
	}
	if s.Dir == "" || s.Days < 2 || s.Pending < 1 || s.Limit < 1 || s.Days > 3650 || s.Pending > 3650 {
		return c, errors.New("invalid storage settings")
	}
	for _, d := range []time.Duration{n.Heartbeat, n.DNS, n.Report, n.Min, c.Monitor.Interval, s.Cleanup} {
		if d < time.Second || d > 7*24*time.Hour {
			return c, errors.New("interval must be 1s to 168h")
		}
	}
	seen := map[string]bool{}
	for _, v := range c.Monitor.Interfaces {
		if v == "" || seen[v] {
			return c, errors.New("invalid network interfaces")
		}
		seen[v] = true
	}
	return c, nil
}
