package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestSchedule(t *testing.T) {
	c := defaults()
	c.Node = "hk"
	s := testStore(t, c)
	now := time.Date(2026, 2, 2, 6, 0, 0, 0, zone)
	if e := s.register(s.Me, now.Add(-12*time.Hour)); e != nil {
		t.Fatal(e)
	}
	for _, d := range []time.Duration{-time.Second, 0, time.Minute} {
		if e := s.schedule(now.Add(d)); e != nil {
			t.Fatal(e)
		}
	}
	notes, e := s.notes(10)
	if e != nil || len(notes) != 1 || !strings.Contains(notes[0].Text, "缺报") || !strings.Contains(notes[0].Text, "2026-02-01") {
		t.Fatal(notes, e)
	}
}
func TestFeishu(t *testing.T) {
	var auth, send int
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "tenant_access_token") {
			auth++
			fmt.Fprint(w, `{"code":0,"tenant_access_token":"test","expire":7200}`)
			return
		}
		var req map[string]string
		json.NewDecoder(r.Body).Decode(&req)
		if r.Header.Get("Authorization") != "Bearer test" || !strings.Contains(req["content"], "监控") || req["receive_id"] != "ou_x" || r.URL.Query().Get("receive_id_type") != "open_id" {
			t.Error(req)
		}
		send++
		if send == 1 {
			fmt.Fprint(w, `{"code":9999}`)
		} else {
			fmt.Fprint(w, `{"code":0}`)
		}
	}))
	defer h.Close()
	f := &Feishu{Base: h.URL, Open: "ou_x"}
	for i := 0; i < 2; i++ {
		e := f.Send(context.Background(), "监控", "123", true)
		if (e != nil) != (i == 0) {
			t.Fatal(e)
		}
	}
	if auth != 1 || send != 2 {
		t.Fatal(auth, send)
	}
}
func TestLimit(t *testing.T) {
	now := time.Now()
	c := defaults()
	c.Notify.Minute = 1
	var l limiter
	if !l.allow(c, now) || l.allow(c, now.Add(2*time.Second)) || !l.allow(c, now.Add(time.Minute)) {
		t.Fatal(l)
	}
}

func TestRetryDoesNotBlockAlerts(t *testing.T) {
	c := defaults()
	c.Notify.Merge = 0
	s := testStore(t, c)
	now := time.Now()
	add := func(text string, report bool) {
		if e := s.write(func(b *bucket) error { return s.note(b, Note{Text: text, Report: report, At: now.Unix()}) }); e != nil {
			t.Fatal(e)
		}
	}
	add("broken", true)
	first, _ := s.nextBatch(now)
	if e := s.retryBatch(first, now); e != nil {
		t.Fatal(e)
	}
	add("fresh", false)
	next, e := s.nextBatch(now.Add(time.Second))
	if e != nil || next.Text != "fresh" {
		t.Fatal(next, e)
	}
	if next, _ = s.nextBatch(now.Add(6 * time.Second)); next.Text != "broken" || next.ID != first.ID {
		t.Fatal(next)
	}
	if next, _ = s.nextBatch(now.Add(8 * 24 * time.Hour)); len(next.Notes) != 0 {
		t.Fatal("expired notes sent")
	}
}
func TestSystemd(t *testing.T) {
	t.Setenv("STATE_DIRECTORY", "/var/lib/server-monitor")
	if defaults().Storage.Dir != "/var/lib/server-monitor" {
		t.Fatal("default directory not writable in service")
	}
}

func TestCatchupBeforeSix(t *testing.T) {
	c := defaults()
	c.Node = "hk"
	s := testStore(t, c)
	today := time.Date(2026, 1, 2, 1, 0, 0, 0, zone)
	if e := s.register(s.Me, today.Add(-48*time.Hour)); e != nil {
		t.Fatal(e)
	}
	for _, now := range []time.Time{today, today.Add(time.Minute), today.Add(5 * time.Hour)} {
		if e := s.schedule(now); e != nil {
			t.Fatal(e)
		}
	}
	notes, e := s.notes(10)
	if e != nil || len(notes) != 2 || !strings.Contains(notes[0].Text, "2025-12-31") || !strings.Contains(notes[1].Text, "2026-01-01") {
		t.Fatal(notes, e)
	}
}
