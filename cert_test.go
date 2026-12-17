package main

import (
	"crypto/tls"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDefaults(t *testing.T) {
	f := filepath.Join(t.TempDir(), "config.toml")
	os.WriteFile(f, []byte("node_id='香港'\ncollector='mon.example.org'\n"), 0600)
	c, e := readConfig(f)
	if e != nil || c.Alert.Total != 20 || c.Alert.CPU != 90 || c.Notify.Offline || c.Monitor.Interval != 10*time.Second {
		t.Fatal(c, e)
	}
	os.WriteFile(f, []byte("node_id='a'\ncollector='host'\n[alert]\ntotal_mbps=0\n"), 0600)
	c, e = readConfig(f)
	if e != nil || c.Alert.Total != 0 {
		t.Fatal(e, c)
	}
}
func identities(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	dir := t.TempDir()
	if e := generate(dir, "localhost", false); e != nil {
		t.Fatal(e)
	}
	if e := generate(dir, "localhost", false); e == nil {
		t.Fatal("overwrote identity")
	}
	s, e := loadTLS(dir, true, "")
	if e != nil {
		t.Fatal(e)
	}
	a, e := loadTLS(dir, false, "localhost")
	if e != nil {
		t.Fatal(e)
	}
	return s, a
}
func handshake(s, a *tls.Config) bool {
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		panic(e)
	}
	defer l.Close()
	ch := make(chan error, 1)
	go func() {
		c, e := l.Accept()
		if e == nil {
			defer c.Close()
			c.SetDeadline(time.Now().Add(time.Second))
			e = tls.Server(c, s).Handshake()
		}
		ch <- e
	}()
	c, e := tls.Dial("tcp", l.Addr().String(), a)
	if c != nil {
		defer c.Close()
	}
	return <-ch == nil && e == nil
}
func TestRoles(t *testing.T) {
	s, a := identities(t)
	_, other := identities(t)
	if !handshake(s, a) || handshake(s, other) {
		t.Fatal("CA verification")
	}
	wrong := a.Clone()
	wrong.ServerName = "bad.example"
	if handshake(s, wrong) {
		t.Fatal("wrong name")
	}
	wrong = a.Clone()
	wrong.Certificates = s.Certificates
	if handshake(s, wrong) {
		t.Fatal("server as client")
	}
	fake := s.Clone()
	fake.Certificates = a.Certificates
	if handshake(fake, a) {
		t.Fatal("agent as server")
	}
}
