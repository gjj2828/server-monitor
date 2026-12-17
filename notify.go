package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"sort"
	"strings"
	"time"
)

type Sender interface {
	Send(context.Context, string, string, bool) error
}
type Feishu struct {
	Base, App, Secret, Open string
	token                   string
	expires                 time.Time
}

func sender(c Config) *Feishu {
	return &Feishu{Base: "https://open.feishu.cn/open-apis", App: c.Feishu.App, Secret: c.Feishu.Secret, Open: c.Feishu.Open}
}

type response struct {
	Code   *int
	Token  string `json:"tenant_access_token"`
	Expire int
}

func (f *Feishu) post(ctx context.Context, path string, body any, auth bool) (response, error) {
	var v response
	data, e := json.Marshal(body)
	if e != nil {
		return v, e
	}
	req, e := http.NewRequestWithContext(ctx, "POST", f.Base+path, bytes.NewReader(data))
	if e != nil {
		return v, e
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	if auth {
		req.Header.Set("Authorization", "Bearer "+f.token)
	}
	client := http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, e := client.Do(req)
	if e != nil {
		return v, e
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		if res.StatusCode == 401 {
			f.token = ""
		}
		return v, fmt.Errorf("Feishu HTTP %d", res.StatusCode)
	}
	if e = json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&v); e != nil {
		return v, e
	}
	if v.Code == nil {
		return v, errors.New("missing Feishu result code")
	}
	if *v.Code != 0 {
		if *v.Code == 99991663 || *v.Code == 99991664 || *v.Code == 99991668 {
			f.token = ""
		}
		return v, fmt.Errorf("Feishu code %d", *v.Code)
	}
	return v, nil
}
func (f *Feishu) Send(ctx context.Context, text, id string, card bool) error {
	if f.token == "" || time.Now().After(f.expires) {
		r, e := f.post(ctx, "/auth/v3/tenant_access_token/internal", map[string]string{"app_id": f.App, "app_secret": f.Secret}, false)
		if e != nil {
			return e
		}
		if r.Token == "" {
			return errors.New("empty tenant token")
		}
		f.token = r.Token
		f.expires = time.Now().Add(time.Duration(r.Expire-60) * time.Second)
	}
	typ := "text"
	var content any = map[string]string{"text": text}
	if card {
		typ = "interactive"
		content = map[string]any{"header": map[string]any{"template": "blue", "title": map[string]string{"tag": "plain_text", "content": "ServerMonitor · 每日汇总"}}, "elements": []any{map[string]any{"tag": "div", "text": map[string]string{"tag": "plain_text", "content": text}}}}
	}
	raw, e := json.Marshal(content)
	if e != nil {
		return e
	}
	_, e = f.post(ctx, "/im/v1/messages?receive_id_type=open_id", map[string]string{"receive_id": f.Open, "msg_type": typ, "content": string(raw), "uuid": id}, true)
	return e
}

type limiter []time.Time

func (l *limiter) allow(c Config, now time.Time) bool {
	var recent int
	for len(*l) > 0 && now.Sub((*l)[0]) >= time.Minute {
		*l = (*l)[1:]
	}
	for _, t := range *l {
		if now.Sub(t) < time.Second {
			recent++
		}
	}
	if recent >= c.Notify.Second || len(*l) >= c.Notify.Minute {
		return false
	}
	*l = append(*l, now)
	return true
}

type batch struct {
	Notes    []Note
	Text, ID string
	Card     bool
}

func (s *Store) nextBatch(now time.Time) (batch, error) {
	var notes []Note
	var expiredKeys []string
	e := s.view(func(b *bucket) error {
		cur := b.Cursor()
		prefix := []byte(duePrefix)
		end := []byte(fmt.Sprintf("%s%020d/", duePrefix, now.Unix()+1))
		for k, v := cur.Seek(prefix); bytes.HasPrefix(k, prefix) && bytes.Compare(k, end) < 0 && len(notes)+len(expiredKeys) < 100; k, v = cur.Next() {
			var n Note
			if err := json.Unmarshal(b.Get(v), &n); err != nil {
				return err
			}
			ttl := int64(86400)
			if n.Report {
				ttl *= int64(s.c.Storage.Pending)
			}
			if now.Unix()-n.At > ttl {
				expiredKeys = append(expiredKeys, n.Key)
				continue
			}
			notes = append(notes, n)
		}
		return nil
	})
	// Avoid repeatedly decoding expired queue entries until the daily sweep.
	if e == nil && len(expiredKeys) > 0 {
		e = s.write(func(b *bucket) error {
			for _, key := range expiredKeys {
				if err := deleteNote(b, key); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if e != nil || len(notes) == 0 {
		return batch{}, e
	}
	// Preserve FIFO among ready items, including retries that are now due.
	sort.Slice(notes, func(i, j int) bool { return notes[i].Key < notes[j].Key })
	report := notes[0].Report
	if !report && now.Sub(time.Unix(notes[0].At, 0)) < s.c.Notify.Merge {
		return batch{}, nil
	}
	var a batch
	var lines []string

	size := 0
	for _, n := range notes {
		if n.BatchID != notes[0].BatchID || n.Report != report || size+len(n.Text)+2 > 6400 {
			break
		}
		a.Notes = append(a.Notes, n)
		size += len(n.Text) + 2
		lines = append(lines, n.Text)
		if report || s.c.Notify.Merge == 0 {
			break
		}
	}
	a.Text = strings.Join(lines, "\n\n")
	a.Card = report && s.c.Report.Format == "card"
	hash := sha256.Sum256([]byte(s.Me.ID + notes[0].Key + a.Text))
	a.ID = fmt.Sprintf("%x", hash[:16])
	if notes[0].BatchID != "" {
		a.ID = notes[0].BatchID
	}
	return a, nil
}
func (s *Store) retryBatch(a batch, now time.Time) error {
	return s.write(func(b *bucket) error {
		for _, n := range a.Notes {
			var pending Note
			if e := get(b, n.Key, &pending); e != nil {
				return e
			}
			if pending.Key == "" || pending.Attempts != n.Attempts {
				continue
			}
			if e := b.Delete(dueKey(n)); e != nil {
				return e
			}
			n.BatchID = a.ID
			n.RetryAt = now.Unix() + int64(min(300, 5<<min(n.Attempts, 6)))
			n.Attempts++
			if e := b.Put(dueKey(n), []byte(n.Key)); e != nil {
				return e
			}
			if e := put(b, n.Key, n); e != nil {
				return e
			}
		}
		return nil
	})
}
func (s *Store) deliver(ctx context.Context, f Sender) {
	var l limiter
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-tick.C:
			current, e := s.nextBatch(now)
			if e != nil {
				log.Print(e)
				continue
			}
			if len(current.Notes) == 0 || !l.allow(s.c, now) {
				continue
			}
			e = f.Send(ctx, current.Text, current.ID, current.Card)
			if e != nil {
				log.Printf("notification failed, scheduled retry: %v", e)
				e = s.retryBatch(current, time.Now())
			} else {
				e = s.write(func(b *bucket) error {
					for _, n := range current.Notes {
						if e := deleteNote(b, n.Key); e != nil {
							return e
						}
					}
					return nil
				})
			}
			if e != nil {
				log.Print(e)
			}
		}
	}
}
