package main

import (
	"context"
	"crypto/tls"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRuntime(t *testing.T) {
	c := defaults()
	c.Node = "collector"
	c.Server = true
	c.Report.Enabled = false
	c.Monitor.Interval = time.Second
	c.Network.Report = time.Second
	c.Network.Heartbeat = time.Second
	s := testStore(t, c)
	cfg, a := identities(t)
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	c.Network.Port = l.Addr().(*net.TCPAddr).Port
	c.Host = "localhost"
	c.Server = false
	c.Node = "agent"
	ag := testStore(t, c)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 2)
	go func() { done <- s.run(ctx, cfg, l, nil) }()
	go func() { done <- ag.run(ctx, a, nil, nil) }()
	var ms []Member
	var d Day
	for ctx.Err() == nil {
		time.Sleep(100 * time.Millisecond)
		s.view(func(b *bucket) error {
			ms, _ = list[Member](b, "node/", 10)
			return get(b, "day/"+date(time.Now())+"/"+ag.Me.ID, &d)
		})
		if len(ms) == 2 && d.CPUSec > 0 {
			break
		}
	}
	cancel()
	for range 2 {
		if e := <-done; e != nil {
			t.Error(e)
		}
	}
	if len(ms) != 2 || d.CPUSec == 0 {
		t.Fatal(ms, d)
	}
}
func TestCommands(t *testing.T) {
	t.Chdir(t.TempDir())
	if e := cli([]string{"cert", "init", "--domain", "localhost"}); e != nil {
		t.Fatal(e)
	}
	os.WriteFile(filepath.Join(".", "config.toml"), []byte("node_id='test'\ncollector='localhost'\n"), 0600)
	for _, args := range [][]string{{"check"}, {"cert", "info"}, {"cert", "renew", "--domain", "localhost"}} {
		if e := cli(args); e != nil {
			t.Fatal(e)
		}
	}
	if _, e := tls.LoadX509KeyPair("renewed/server.pem", "renewed/server.pem"); e != nil {
		t.Fatal(e)
	}
}
